"""What the reply to a non-stock order means, and what the operator is told.

A position-crossing order is placed as two halves: the reduction always goes
out, the opening remainder faces the gates. When the remainder is refused -
or its fate is unknown - the server says so in a reply that is still a
SUCCESS object (the reduction WAS placed): ``execution_outcome`` carries both
halves and ``error`` starts with ``PARTIAL:``.

``MMR.buy`` / ``MMR.sell`` turn that reply into a failure, and answer a lost
reply with ``UNKNOWN: ... reconcile before retrying`` under a client intent
id. ``MMR.buy_option`` / ``sell_option`` did neither (BUG-73): the operator who
asked to sell 5 contracts against 3 held was told `success`, and a timed-out
option order surfaced as a raw exception. They now read the reply the same
way and answer a lost one with ``UNKNOWN: option order ...`` - naming no
intent id: the client sends none with an option order. Closing a position
(``MMR.close_position``) still raises on a lost reply; its strict xfail stays.

Replies here come from the real ``TraderServiceApi`` over the review
harness's real ``Trader`` and cross the real msgpack / restricted-unpickler
round trip before the SDK sees them.

Because the server is the real one, this is also where an option order is
followed all the way to the broker: a reply that says `success` is only as
good as the order behind it, and the server can be told to move a limit
price (its ``debug`` flag) without the reply saying so. The first section
reads the price the fake broker received.
"""
import contextlib
import io
import json
import logging

import pytest

from non_stock_harness import (
    coordinated_trader, definition, limits_at_the_broker, option, pair, placed_orders, run, sdk_over,
)
from non_stock_harness import GATE_STATES, floor_value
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
    # What is printed without --json is compared on one line. The console cuts a word longer than
    # itself in two (a line of the server's call stack is 58 characters): the width of the caller's
    # terminal is not what is tested, and is fixed wider than any word printed here - on the console
    # itself, which reads COLUMNS once, at import.
    monkeypatch.setattr(mmr_cli.console, '_width', 200)
    monkeypatch.setattr(mmr_cli.console, '_height', 50)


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
# An order placed in full (true today)
# --------------------------------------------------------------------------

@pytest.mark.parametrize('held, method, action', [
    (0, 'buy_option', 'BUY'), (0, 'sell_option', 'SELL'),          # opens: a purchase, and a call written
    (3, 'sell_option', 'SELL'), (-3, 'buy_option', 'BUY'),         # reductions of a long and of a short
], ids=['buy to open', 'sell to open', 'sell to reduce', 'buy to reduce'])
def test_an_option_order_placed_in_full_is_at_the_broker_at_the_price_that_was_given(held, method, action, tmp_path):
    """The server builds the broker's order, and it has a flag (`debug`) under
    which it moves the limit: 1.00 becomes 1.10 for a sale and 0.81 for a
    purchase, and the reply is still a success. Nothing in `options buy|sell`
    asks for that."""
    trader = coordinated_trader(tmp_path, option(), held=held, gate_enabled=True)
    service = _Service(trader, rows=[definition(**OPTION_ROW)])

    told = getattr(sdk_over(service), method)('AUDIT', '2026-12-18', 200.0, 'C', 2, limit_price=1.0)

    assert told.is_success(), told.error
    assert placed_orders(trader) == [(action, 2.0, 'LMT')]
    assert limits_at_the_broker(trader) == [1.0]


# --------------------------------------------------------------------------
# An order the server refuses outright: its words, and no others (true today)
# --------------------------------------------------------------------------
#
# The spec (tests/invariants/test_option_order_arguments.py, statement 2c) and
# tests/test_cli_options_dispatch.py state this over a stand-in server and
# words that were written down. Here the words are the real server's, as it
# gives them on this path - `REJECTED: intent <id>: <reason>` and, under most
# of them, the block `trader_exception()` appends (start-up time, connection
# state, call stack): long, on several lines, different for every order.

class _Transcribed(_Service):
    """``_Service``, and a transcript: what each reply said as it came off the
    wire, written down BEFORE the SDK is handed the reply. An SDK that
    rewords the reply it was given returns that very object; the transcript
    is what it is compared with."""

    def __init__(self, trader, rows=()):
        super().__init__(trader, rows)
        self.said: list = []

    def place_order_simple(self, **kwargs):
        reply = super().place_order_simple(**kwargs)
        self.said.append(dict(success=reply.is_success(), words=reply.error, nothing_sent=bool(reply.not_submitted)))
        return reply


# Every gate state of the harness in which the server refuses an option order
# that opens, at a limit. ('no quote' is not one of them: at a limit the order
# is placed - what a limit order is valued at when there is no quote is the
# subject of tests/test_tier_wiring.py, not of this file.)
REFUSED_OUTRIGHT = sorted(set(GATE_STATES) - {'no quote'})
# Three puts at 0.40, struck at 210: not the call the rest of this file orders.
PUT_ROW = dict(OPTION_ROW, conId=201)


def _refusing(tmp_path, state):
    contract = option(right='P', con_id=201, strike=210.0)
    trader = coordinated_trader(tmp_path, contract, held=0, gate_enabled=True)
    GATE_STATES[state](trader, contract, floor_value(contract, 3, 0.4))
    return _Transcribed(trader, rows=[definition(**PUT_ROW)])


@pytest.mark.parametrize('state', REFUSED_OUTRIGHT)
@pytest.mark.parametrize('method', ['buy_option', 'sell_option'])
def test_an_option_order_the_server_refuses_is_told_in_the_server_s_words_and_no_others(state, method, tmp_path):
    """HARM. A refusal told as "UNKNOWN: ...; reconcile before retrying" sends
    the operator after an order that does not exist; one told with "Nothing
    was sent to the broker." after it says more than the server did (on this
    path the server marks no refusal as unsent). Either was possible while
    the server's words only had to be somewhere IN what the caller is told."""
    service = _refusing(tmp_path, state)

    told = getattr(sdk_over(service), method)('AUDIT', '2026-12-18', 210.0, 'P', 3, limit_price=0.4)

    said, = service.said
    assert not said['success'] and said['words'] and placed_orders(service.trader) == []      # the case: refused
    assert not told.is_success()
    assert told.error == said['words'], (
        f'{state}: the server said {said["words"]!r} and the caller was told {told.error!r}')
    assert bool(told.not_submitted) is said['nothing_sent']


@pytest.mark.parametrize('state', REFUSED_OUTRIGHT)
@pytest.mark.parametrize('side, action', [('buy', 'BUY'), ('sell', 'SELL')])
def test_an_option_order_the_server_refuses_is_printed_in_the_server_s_words_and_no_others(
        state, side, action, capsys, tmp_path):
    """The same through `mmr options buy|sell --json`: the document the
    operator reads carries the server's words under `error` and `message`,
    whole and alone - and it is the one document printed. (The server runs
    in this process, so its log lines are on stdout too, each under a
    timestamp or indented: the documents are the lines that open a JSON
    object, wherever a log line falls.)"""
    service = _refusing(tmp_path, state)
    args = mmr_cli.build_parser().parse_args(
        ['--json', 'options', side, 'AUDIT', '-e', '2026-12-18', '-s', '210', '-r', 'P', '-q', '3', '--limit', '0.4'])

    mmr_cli.dispatch(sdk_over(service), args)

    printed = [json.loads(line) for line in capsys.readouterr().out.splitlines() if line.startswith('{')]
    said, = service.said
    assert not said['success'] and said['words'] and placed_orders(service.trader) == []      # the case: refused
    assert printed == [{'success': False, 'action': action, 'symbol': 'AUDIT 2026-12-18 210.0P',
                        'error': said['words'], 'message': said['words']}], (
        f'{state}: the server said {said["words"]!r} and the command printed {printed!r}')


@pytest.fixture
def server_logs_nothing():
    """The server of these tests runs in the test's own process, and its log lines land on the stream
    the command prints to. In production it is another process: the operator's terminal shows the
    command's lines and no others. Logging is switched off for the test - and put back as it was -
    so that what is read is what the COMMAND printed."""
    switched_off_below = logging.root.manager.disable
    logging.disable(logging.CRITICAL)
    yield
    logging.disable(switched_off_below)


@pytest.mark.parametrize('state', REFUSED_OUTRIGHT)
@pytest.mark.parametrize('side, action', [('buy', 'BUY'), ('sell', 'SELL')])
def test_an_option_order_the_server_refuses_reads_in_the_server_s_words_and_no_others_without_json(
        state, side, action, tmp_path, server_logs_nothing):
    """The same for the text an operator at the prompt reads. The real server words most of these
    refusals on several lines - the reason, then the block `trader_exception()` appends (the test
    below holds that); the text views of tests/test_cli_options_dispatch.py were given words on one
    line, and a command that adds a line of its own under such a block - "Nothing was sent to the
    broker." - passed them. The text is the line that says which order failed and then the server's
    words, every line of them: once, or twice when the answer carries them as its exception too (on
    this path a gate's refusal does). Compared on one line - the console wraps. Since 2026-12-23
    without the state of the service (`startup_time:` to the end of the call stack), which stands
    under the reason in the `--json` document and no longer on the screen."""
    service = _refusing(tmp_path, state)
    args = mmr_cli.build_parser().parse_args(
        ['options', side, 'AUDIT', '-e', '2026-12-18', '-s', '210', '-r', 'P', '-q', '3', '--limit', '0.4'])
    out, err = io.StringIO(), io.StringIO()

    with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
        mmr_cli.dispatch(sdk_over(service), args)

    said, = service.said
    assert not said['success'] and said['words'] and placed_orders(service.trader) == []      # the case: refused
    failed = f'{action} AUDIT 2026-12-18 210.0P: failed'
    text = ' '.join(out.getvalue().split())
    reason = said['words'].partition('\nstartup_time: ')[0]
    assert text in (' '.join(f'{failed} {reason}'.split()), ' '.join(f'{failed} {reason} {reason}'.split())), (
        f'{state}: the server said {said["words"]!r} and the operator reads {text!r}')
    assert err.getvalue() == '', f'{state}: the command adds, on the other stream: {err.getvalue()!r}'


@pytest.mark.parametrize('method', ['buy_option', 'sell_option'])
def test_the_server_words_most_of_these_refusals_on_several_lines(method, tmp_path):
    """The premise of the test above, held: for most of these gate states the words the real server
    refuses the order in are on several lines (sixteen, when this was written). Were each of them on
    one line, the test above would read one line twenty-eight times and say nothing of a block."""
    on_several_lines = []
    for n, state in enumerate(REFUSED_OUTRIGHT):
        scratch = tmp_path / f'state-{n}'
        scratch.mkdir()
        service = _refusing(scratch, state)
        getattr(sdk_over(service), method)('AUDIT', '2026-12-18', 210.0, 'P', 3, limit_price=0.4)
        said, = service.said
        assert not said['success'] and said['words']
        if '\n' in said['words'].strip():
            on_several_lines.append(state)
    assert 2 * len(on_several_lines) >= len(REFUSED_OUTRIGHT), (
        f'of {len(REFUSED_OUTRIGHT)} refusals, worded on several lines: {on_several_lines}')


# --------------------------------------------------------------------------
# A limit together with market=True (owner decision 22; the option twin of BUG-77)
# --------------------------------------------------------------------------

@pytest.mark.parametrize('held, method, action', [
    (0, 'buy_option', 'BUY'), (0, 'sell_option', 'SELL'),
    (3, 'sell_option', 'SELL'), (-3, 'buy_option', 'BUY'),
], ids=['buy to open', 'sell to open', 'sell to reduce', 'buy to reduce'])
def test_an_option_order_that_states_a_limit_and_market_opens_nothing_and_reduces_at_market(
        held, method, action, tmp_path):
    """The owner's decision 6 of 2026-12-13 (question 22c; fix unit D79),
    restated from the pin of the behaviour before it ("... is at the broker at
    market", all four ids placed).

    The caller stated a limit of 1.00 AND market. Both reach the server, as
    they always did. An order that OPENS is not sent - the server says that
    it says both - and one that only REDUCES is placed as it always was: a
    MARKET order, the limit not used, and the reply's notes say which reading
    it got."""
    trader = coordinated_trader(tmp_path, option(), held=held, gate_enabled=True)
    # This connection has completed its positions sync (what setup_subscriptions
    # records): the position the server reads is the broker's answer. Before
    # that the contradiction is not judged (see _synced below).
    _synced(trader)
    service = _Service(trader, rows=[definition(**OPTION_ROW)])

    told = getattr(sdk_over(service), method)('AUDIT', '2026-12-18', 200.0, 'C', 2, limit_price=1.0, market=True)

    sent, = service.sent
    assert (sent['limit_price'], sent['market_order']) == (1.0, True)
    if not held:
        assert not told.is_success()
        assert 'this order says market and states a limit price of 1.0' in told.error
        assert placed_orders(trader) == []
        return
    assert told.is_success(), told.error
    assert placed_orders(trader) == [(action, 2.0, 'MKT')]
    assert limits_at_the_broker(trader) == []
    assert told.notes == ['placed as a MARKET order; the limit price 1.0 was not used']


def _synced(trader) -> None:
    """State that this Trader's connection has completed its positions sync,
    as ``Trader.setup_subscriptions`` records it. The harness's Trader is
    built without that record; the refusal of an opening that contradicts
    itself (D79) is made only where it stands - while a connection is still
    receiving its positions a holding that is not listed yet reads as flat,
    and a close of it is an order that only reduces."""
    trader._positions_synced_ib = trader.client.ib


@pytest.mark.parametrize('method', ['buy_option', 'sell_option'])
def test_an_opening_option_order_that_states_a_limit_and_market_is_not_placed(method, tmp_path):
    """Whichever layer refuses it - the command, the SDK, the server - an
    order whose price instruction contradicts itself opens nothing, and the
    caller is not told it succeeded."""
    trader = coordinated_trader(tmp_path, option(), held=0, gate_enabled=True)
    _synced(trader)
    service = _Service(trader, rows=[definition(**OPTION_ROW)])
    try:
        told = getattr(sdk_over(service), method)('AUDIT', '2026-12-18', 200.0, 'C', 2, limit_price=1.0, market=True)
    except ValueError:
        told = None
    assert placed_orders(trader) == []
    assert told is None or not told.is_success()


# --------------------------------------------------------------------------
# The server's reply to an order that crosses the position (true today)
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

    # one order at the broker: the reduction, for what is held and no more, at the limit that was given
    assert placed_orders(service.trader) == [(action, reduction, 'LMT')]
    assert limits_at_the_broker(service.trader) == [1.0]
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
    assert placed_orders(service.trader) == [('SELL', 3.0, 'LMT')] and limits_at_the_broker(service.trader) == [1.0]
    assert not told.is_success()
    assert 'PARTIAL' in str(told.error) and HALF_REFUSED[state][1] in str(told.error)
    assert told.obj['reduction']['order_ids'] == [service.trader.placed[0].order.orderId]
    assert told.obj['opening']['status'] == HALF_REFUSED[state][1]
    assert told.client_intent_id == service.sent[0]['client_intent_id']


# --------------------------------------------------------------------------
# What the option commands make of it (BUG-73)
# --------------------------------------------------------------------------

@pytest.mark.parametrize('state', sorted(HALF_REFUSED))
@pytest.mark.parametrize('crossing', sorted(CROSSINGS))
def test_an_option_order_whose_opening_half_was_not_placed_is_not_a_success(state, crossing, tmp_path):
    """Not "the order failed": the reduction IS at the broker and only the
    opening half is not - a failure for any other reason does not satisfy
    this (an order refused outright places nothing and says nothing of
    halves)."""
    held, method, action, quantity, reduction = CROSSINGS[crossing]
    service = _service(tmp_path, state, held)
    told = getattr(sdk_over(service), method)('AUDIT', '2026-12-18', 200.0, 'C', quantity, limit_price=1.0)
    assert placed_orders(service.trader) == [(action, reduction, 'LMT')]
    assert not told.is_success()
    assert 'PARTIAL' in str(told.error) and HALF_REFUSED[state][1] in str(told.error)


@pytest.mark.parametrize('state', sorted(HALF_REFUSED))
def test_the_operator_is_not_told_success_for_a_half_refused_option_sale(state, capsys, tmp_path):
    service = _service(tmp_path, state, 3)
    args = mmr_cli.build_parser().parse_args(
        ['--json', 'options', 'sell', 'AUDIT', '-e', '2026-12-18', '-s', '200', '-r', 'C', '-q', '5', '--limit', '1.0'])
    mmr_cli.dispatch(sdk_over(service), args)
    said = json.loads(capsys.readouterr().out.strip().splitlines()[-1])
    assert placed_orders(service.trader) == [('SELL', 3.0, 'LMT')]         # the case: the reduction is at the broker
    assert said['success'] is False
    assert 'PARTIAL' in said['error'] and HALF_REFUSED[state][1] in said['error']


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


@pytest.mark.parametrize('method', ['buy_option', 'sell_option'])
@pytest.mark.parametrize('error', LOST, ids=['timeout', 'connection'])
def test_a_lost_reply_to_an_option_order_is_answered_unknown(method, error):
    link = _DeadLink(error, rows=[definition(**OPTION_ROW)])
    told = getattr(sdk_over(link), method)('AUDIT', '2026-12-18', 200.0, 'C', 1, market=True)
    assert not told.is_success()
    assert str(told.error).startswith('UNKNOWN')


# BUG-73's close half: a lost reply to `close` of an option position was a raw exception. It is answered
# UNKNOWN since BUG-76's repair (MMR.close_position answers a call that raised; U28), and this ran as
# xfail(strict) until then. What is still so: a close carries no intent id to reconcile by - the close
# call sends the same arguments as before, and none was added.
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
