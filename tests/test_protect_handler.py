"""`mmr protect`, from the command line to the broker.

`mmr protect IOVA --stop 50` on a stock trading at 7.72 was accepted on
2026-11-14: a SELL stop above the market is marketable the instant it is live,
so the "protection" sold the position at the next print. The refusal that was
added lives in one place - the CLI handler, ``_handle_protect`` - together
with the default quantity (the whole position), the refusal of more than the
position, and the choice of price field per protection type.

No test ran that handler. The one test that named it asserted that a substring
occurs in its SOURCE. So the wrong-side check could never run, the quantity
check could be removed, the default could be twice the position and `--stop`
could be sent as a limit price, with 1,465 tests green (register gap G45,
S05-D75; mutants M35, M36, 'default 2x', 'stop sent as limit').

These tests run the real parser, the real handler and the real SDK method, and
the SDK's RPC is the real ``TraderServiceApi`` over the real server stack
(tests/staged_broker.py), so what is asserted is the order the BROKER holds
after the command. Two listings are held: AUDIT long 100 (marked 10.00) and
OTHER short 40 (marked 20.00).
"""
import json

import pytest

import trader.mmr_cli as cli
from staged_broker import ACCOUNT, audit, other, staged_stack
from test_sdk import _make_mmr_with_mock, _make_mock_rpc
from trader.common.reactivex import SuccessFail
from trader.data.data_access import PortfolioSummary
from ib_async import Contract, Stock


AVERAGE_COST = {'AUDIT': 7.5, 'OTHER': 26.0}      # what was paid; never what a trigger is judged against


class Command:
    """The stack, an SDK wired to it, and what the last command printed."""

    def __init__(self, stack, capsys, marks):
        self.stack, self.broker, self.capsys = stack, stack.broker, capsys
        self.rpc_calls = []
        self.sdk_calls = []
        client = _make_mock_rpc()
        rpc = client.rpc.return_value
        # The portfolio as IB reports it: a US stock carries its LISTING exchange as the
        # route and no primaryExchange (ib_async 3). Marks are what the handler judges against;
        # the average costs are deliberately somewhere else (the long was bought at 7.50 and
        # is marked 10.00, the short was sold at 26.00 and is marked 20.00), so that a trigger
        # judged against what was PAID gets another answer than one judged against the market.
        rpc.get_portfolio_summary.side_effect = lambda: [
            PortfolioSummary(Stock('AUDIT', 'NYSE', 'USD', conId=audit().conId), self.broker.held(audit()),
                             marks.get('AUDIT'), 0.0, AVERAGE_COST['AUDIT'], 0.0, 0.0, ACCOUNT, 0.0),
            PortfolioSummary(Stock('OTHER', 'NASDAQ', 'USD', conId=other().conId), self.broker.held(other()),
                             marks.get('OTHER'), 0.0, AVERAGE_COST['OTHER'], 0.0, 0.0, ACCOUNT, 0.0)]

        def place_standalone_order(**kwargs):
            self.rpc_calls.append(kwargs)
            return stack.api.place_standalone_order(**kwargs)      # the SDK runs the coroutine

        rpc.place_standalone_order.side_effect = place_standalone_order
        self.sdk = _make_mmr_with_mock(client)
        place_protective_order = self.sdk.place_protective_order

        def handed_to_the_sdk(**kwargs):                            # the real method, with a record of the call
            self.sdk_calls.append(kwargs)
            return place_protective_order(**kwargs)

        self.sdk.place_protective_order = handed_to_the_sdk

    def protect(self, *argv):
        """Run `mmr --json protect <argv>`; return the JSON document it printed."""
        arguments = cli.build_parser().parse_args(['protect', *argv])
        self.capsys.readouterr()
        cli._handle_protect(self.sdk, arguments)
        printed = self.capsys.readouterr().out.strip()
        return json.loads(printed.splitlines()[-1])

    def protect_as_text(self, *argv):
        """Run `mmr protect <argv>` as an operator at a terminal does; return what was printed,
        on one line (the console wraps)."""
        arguments = cli.build_parser().parse_args(['protect', *argv])
        self.capsys.readouterr()
        cli._handle_protect(self.sdk, arguments)
        return ' '.join(self.capsys.readouterr().out.split())

    def at_the_broker(self):
        return [(s.symbol, s.order_type, s.action, s.quantity, s.limit_price, s.aux_price, s.trailing_percent,
                 s.tif, s.con_id) for s in self.broker.working()]


@pytest.fixture
def command(tmp_path, capsys, monkeypatch):
    monkeypatch.setattr(cli, '_json_mode', True)
    monkeypatch.setattr(cli, '_exit_code', 0)
    stack = staged_stack(tmp_path, held=100, other_held=-40)
    yield Command(stack, capsys, {'AUDIT': 10.0, 'OTHER': 20.0})
    stack.close()


# ---------------------------------------------------------------------------
# the wrong side of the market
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('argv, why', [
    (['AUDIT', '--stop', '50'], 'a SELL stop above the market sells at the next print'),
    (['AUDIT', '--stop', '10'], 'a stop exactly AT the market triggers too'),
    (['AUDIT', '--take-profit', '9.5'], 'a SELL limit below the market fills at once'),
    (['AUDIT', '--take-profit', '10'], 'at the market'),
    (['AUDIT', '--trail', '100'], 'a trail that wide can never trigger'),
    (['OTHER', '--action', 'BUY', '--stop', '15'], 'a BUY stop below the market buys at the next print'),
    (['OTHER', '--action', 'BUY', '--take-profit', '25'], 'a BUY limit above the market fills at once'),
])
def test_a_trigger_on_the_wrong_side_of_the_market_is_refused_and_nothing_is_touched(command, argv, why):
    reply = command.protect(*argv)
    assert reply['success'] is False and 'refused' in reply['message'], why
    # A value that can never be a trail is refused whatever --force says, so --force is not offered for it.
    assert 'Nothing was placed or cancelled' in reply['message']
    assert ('--force' in reply['message']) == (argv[1:] != ['--trail', '100'])
    assert command.rpc_calls == [] and command.broker.sent == [] and command.broker.cancels == []
    assert cli._exit_code == 1


@pytest.mark.parametrize('argv, nearest', [(['AUDIT', '--stop', '8.013'], '8 and 8.02'), (['AUDIT', '--take-profit', '12.019'], '12 and 12.02')])
def test_a_price_that_ib_refused_is_told_the_nearest_ones_and_nothing_is_asked_before_the_order(command, argv, nearest):
    """DTE on 2026-12-28, 28.003: "does not conform to the minimum price variation", and not what would. A protective order waits for no question."""
    asked, rpc = [], command.sdk._client.rpc.return_value

    def get_price_steps(contract):
        asked.append(len(command.broker.sent))
        return {'steps': [[0.0, 0.01], [5.0, 0.02]], 'magnifier': 1} if contract.conId == audit().conId else {}
    rpc.get_price_steps.side_effect = get_price_steps
    assert command.protect(*argv)['success'] is True and asked == [] and len(command.broker.sent) == 1
    refused = SuccessFail.fail(error='UNKNOWN: ... Error 110: The price does not conform to the minimum price variation for this contract.')
    command.sdk.place_protective_order = lambda **_: refused
    reply = command.protect(*argv)
    assert reply['success'] is False and 'minimum price variation' in reply['message'] and len(asked) == 1
    note, = reply['notes']
    assert f'the nearest are {nearest}' in note
    command.sdk.place_protective_order = lambda **_: SuccessFail.fail(error='DEFERRED: another order')
    assert 'notes' not in command.protect(*argv) and 'notes' not in command.protect('AUDIT', '--trail', '8.013') and len(asked) == 1


def test_the_nearest_prices_of_a_future_are_those_of_its_exchange(command):
    """Its row names none, and a schedule of steps is one of an exchange: 1480.3 for the ether future was refused and nothing said why (2026-12-28)."""
    listing, asked, rpc = Contract(conId=audit().conId, symbol='AUDIT', secType='FUT', exchange='CME', currency='USD'), [], command.sdk._client.rpc.return_value
    rpc.get_price_steps.side_effect = lambda contract: asked.append(contract.exchange) or {'steps': [[0.0, 0.5]], 'magnifier': 1}
    frame = command.sdk.portfolio
    command.sdk.portfolio = lambda *a, **k: frame(*a, **k).assign(secType='FUT')
    command.sdk._resolve_contract = lambda con_id, sec_type='STK', **_: listing if (con_id, sec_type) == (listing.conId, 'FUT') else None
    command.sdk.place_protective_order = lambda **_: SuccessFail.fail(error='Error 110: The price does not conform to the minimum price variation for this contract.')
    note, = command.protect('--conid', str(listing.conId), '--stop', '8.3')['notes']
    assert asked == ['CME'] and 'the nearest are 8 and 8.5' in note


def test_force_places_the_order_as_given(command):
    reply = command.protect('AUDIT', '--stop', '50', '--force')
    assert reply['success'] is True, reply
    assert command.at_the_broker() == [('AUDIT', 'STP', 'SELL', 100.0, None, 50.0, None, 'GTC', audit().conId)]


def test_a_market_that_cannot_be_read_is_a_refusal_not_a_guess(tmp_path, capsys, monkeypatch):
    monkeypatch.setattr(cli, '_json_mode', True)
    monkeypatch.setattr(cli, '_exit_code', 0)
    stack = staged_stack(tmp_path, held=100, other_held=-40)
    try:
        command = Command(stack, capsys, {'AUDIT': float('nan'), 'OTHER': None})
        for argv in (['AUDIT', '--stop', '8.25'], ['OTHER', '--action', 'BUY', '--stop', '25']):
            reply = command.protect(*argv)
            assert reply['success'] is False and 'no current market price' in reply['message']
        assert command.broker.sent == []
        # a trailing stop needs no market price: its distance is a percentage
        assert command.protect('AUDIT', '--trail', '5.5')['success'] is True
        # and --force is the stated way through for the others
        assert command.protect('OTHER', '--action', 'BUY', '--stop', '25', '--force')['success'] is True
    finally:
        stack.close()


# ---------------------------------------------------------------------------
# the whole position, on its own conId, with the price in the right field
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('argv, expected', [
    (['AUDIT', '--stop', '8.25'], ('AUDIT', 'STP', 'SELL', 100.0, None, 8.25, None, 'GTC', 100)),
    (['AUDIT', '--take-profit', '12.5'], ('AUDIT', 'LMT', 'SELL', 100.0, 12.5, None, None, 'GTC', 100)),
    (['AUDIT', '--trail', '5.5'], ('AUDIT', 'TRAIL', 'SELL', 100.0, None, None, 5.5, 'GTC', 100)),
    (['AUDIT', '--stop', '8.25', '--tif', 'DAY'], ('AUDIT', 'STP', 'SELL', 100.0, None, 8.25, None, 'DAY', 100)),
    (['OTHER', '--action', 'BUY', '--stop', '25'], ('OTHER', 'STP', 'BUY', 40.0, None, 25.0, None, 'GTC', 200)),
    (['OTHER', '--action', 'BUY', '--take-profit', '15'], ('OTHER', 'LMT', 'BUY', 40.0, 15.0, None, None, 'GTC', 200)),
])
def test_the_broker_holds_the_protection_that_was_asked_for(command, argv, expected):
    reply = command.protect(*argv)
    assert reply['success'] is True, reply
    assert command.at_the_broker() == [expected]
    assert reply['order_id'] == command.broker.sent[0].order_id and reply['replaced'] == []
    # routed through SMART on the position's own conId, whatever shape the portfolio row had
    (call,) = command.rpc_calls
    assert call['contract'].conId == expected[-1]
    # ... and the handler NAMED that listing to the SDK. The SDK's contract cache is keyed by
    # ticker; the conId is what ties the order to the row whose size and mark the handler
    # read. With one position per ticker a handler that passed no conId places the same order
    # (two positions sharing a ticker are register gap G54 / BUG-33).
    (handed,) = command.sdk_calls
    assert handed['con_id'] == expected[-1] and handed['symbol'] == expected[0]
    assert handed['currency'] == 'USD'              # the position's own, when the operator names none
    assert cli._exit_code == 0


def test_a_currency_the_operator_names_is_the_one_handed_on(command):
    """`--currency` is the operator's statement of which listing is meant. The handler hands
    it on as given, beside the conId of the position row it read - it does not overwrite it
    with the position's. (What the SDK then does with a hint that contradicts the listing is
    its own decision: WP-10.)"""
    command.protect('AUDIT', '--stop', '8.25', '--currency', 'AUD')
    (handed,) = command.sdk_calls
    assert handed['currency'] == 'AUD' and handed['con_id'] == audit().conId


def test_protecting_a_short_with_the_default_side_is_refused_by_the_server(command):
    """`--action` defaults to SELL. Against the short that is an order that ADDS to the
    position; the handler lets it through and the server's exit-class rule refuses it."""
    reply = command.protect('OTHER', '--stop', '15')
    assert reply['success'] is False and 'protective/exit-class only' in reply['message']
    assert command.broker.sent == [] and cli._exit_code == 1


# ---------------------------------------------------------------------------
# never more than the position
# ---------------------------------------------------------------------------

def test_more_than_the_position_is_refused_before_the_server_is_asked(command):
    for quantity in ('150', '101', '100.5'):
        reply = command.protect('AUDIT', '--stop', '8.25', '--quantity', quantity)
        assert reply['success'] is False and 'exceeds position size 100' in reply['message']
    assert command.rpc_calls == [] and command.broker.sent == []


def test_part_of_the_position_can_be_protected(command):
    reply = command.protect('AUDIT', '--stop', '8.25', '--quantity', '40')
    assert reply['success'] is True, reply
    assert command.at_the_broker() == [('AUDIT', 'STP', 'SELL', 40.0, None, 8.25, None, 'GTC', 100)]


@pytest.mark.parametrize('argv, expected', [
    (['AUDIT', '--stop', '8.25', '--quantity', '100'], ('AUDIT', 'STP', 'SELL', 100.0, None, 8.25, None, 'GTC', 100)),
    (['AUDIT', '--take-profit', '12.5', '--quantity', '100.0'],
     ('AUDIT', 'LMT', 'SELL', 100.0, 12.5, None, None, 'GTC', 100)),
    (['AUDIT', '--trail', '5.5', '--quantity', '100'], ('AUDIT', 'TRAIL', 'SELL', 100.0, None, None, 5.5, 'GTC', 100)),
    (['AUDIT', '--stop', '8.25', '--quantity', '99.5'], ('AUDIT', 'STP', 'SELL', 99.5, None, 8.25, None, 'GTC', 100)),
    (['OTHER', '--action', 'BUY', '--stop', '25', '--quantity', '40'],
     ('OTHER', 'STP', 'BUY', 40.0, None, 25.0, None, 'GTC', 200)),
    (['OTHER', '--action', 'BUY', '--take-profit', '15', '--quantity', '39.5'],
     ('OTHER', 'LMT', 'BUY', 39.5, 15.0, None, None, 'GTC', 200)),
], ids=['long-whole', 'long-whole-take-profit', 'long-whole-trail', 'long-half-a-share-less',
        'short-whole', 'short-half-a-share-less'])
def test_the_whole_position_given_as_a_quantity_is_not_more_than_the_position(command, argv, expected):
    """`--quantity 100` on 100 shares says what leaving `--quantity` out says. The check
    above is "MORE than the position": at the position's own size - of a long or of a short,
    whose size is negative - the order is placed, for exactly that many shares. (The cases
    of the whole position before this one pass no `--quantity`, which skips the check, so
    it could refuse the position's own size with every test green.)"""
    reply = command.protect(*argv)
    assert reply['success'] is True, reply
    assert command.at_the_broker() == [expected]
    assert cli._exit_code == 0


def test_more_than_a_short_position_is_refused_before_the_server_is_asked(command):
    """The short of 40: its size is -40, and what may not be exceeded is 40 shares."""
    for quantity in ('60', '41', '40.5'):
        reply = command.protect('OTHER', '--action', 'BUY', '--stop', '25', '--quantity', quantity)
        assert reply['success'] is False and 'exceeds position size 40' in reply['message']
    assert command.rpc_calls == [] and command.broker.sent == []


def test_a_trailing_percentage_is_not_a_price_to_compare_with_the_market(command):
    """`--trail 25` on a stock marked 10.00 is a stop 25% under the high, wherever the market
    is: it is placed. Read as a stop PRICE of 25 it would be "above the market" and refused."""
    reply = command.protect('AUDIT', '--trail', '25')
    assert reply['success'] is True, reply
    assert command.at_the_broker() == [('AUDIT', 'TRAIL', 'SELL', 100.0, None, None, 25.0, 'GTC', 100)]
    # and for the short, where 15 would be "below the market" of 20.00 for a BUY stop
    reply = command.protect('OTHER', '--action', 'BUY', '--trail', '15')
    assert reply['success'] is True, reply
    assert ('OTHER', 'TRAIL', 'BUY', 40.0, None, None, 15.0, 'GTC', 200) in command.at_the_broker()


def test_exactly_one_kind_of_protection_per_command(command):
    for argv in (['AUDIT'], ['AUDIT', '--stop', '8', '--trail', '5'],
                 ['AUDIT', '--stop', '8', '--take-profit', '12', '--trail', '5']):
        reply = command.protect(*argv)
        assert reply['success'] is False and 'specify one of --stop, --trail, or --take-profit' in reply['message']
    assert command.rpc_calls == []


def test_a_symbol_that_is_not_held_is_not_protected(command):
    reply = command.protect('NOSUCH', '--stop', '8.25')
    assert reply['success'] is False and 'no open position found' in reply['message']
    assert command.rpc_calls == []


def test_a_symbol_that_is_not_held_is_not_protected_when_a_quantity_is_given_either(command):
    """With `--quantity` there is a size to place although nothing is held. It still is not
    placed: there is no mark to judge a stop against, and with `--force` (or a trailing stop,
    which needs no mark) no position to name a contract by. A refusal each time - not an
    order, and not a traceback from a handler that only set its variables for a held symbol."""
    for argv in (['NOSUCH', '--stop', '8.25', '--quantity', '10'],
                 ['NOSUCH', '--stop', '8.25', '--quantity', '10', '--force'],
                 ['NOSUCH', '--trail', '5.5', '--quantity', '10']):
        reply = command.protect(*argv)
        assert reply['success'] is False, argv
    assert command.broker.sent == [] and command.broker.cancels == []
    assert cli._exit_code == 1


def test_with_nothing_held_at_all_protect_says_so(command):
    """An empty book - the first command on a new account - is "no open position", not a crash."""
    command.sdk._client.rpc.return_value.get_portfolio_summary.side_effect = lambda: []
    reply = command.protect('AUDIT', '--stop', '8.25')
    assert reply['success'] is False and 'no open position found' in reply['message']
    assert command.rpc_calls == [] and command.broker.sent == []


# ---------------------------------------------------------------------------
# at a terminal: what the operator reads
# ---------------------------------------------------------------------------

def test_without_json_a_placed_order_reads_as_placed_and_a_refused_one_as_failed(tmp_path, capsys, monkeypatch):
    """Every other test here reads the `--json` document. An operator at a terminal reads a
    sentence, and the sentence has to be about what happened: the order that was placed, with
    its id and what it replaced - or that it was NOT placed, and why, with a non-zero exit."""
    monkeypatch.setattr(cli, '_json_mode', False)
    monkeypatch.setattr(cli, '_exit_code', 0)
    stack = staged_stack(tmp_path, held=100, other_held=-40)
    try:
        command = Command(stack, capsys, {'AUDIT': 10.0, 'OTHER': 20.0})
        placed = command.protect_as_text('AUDIT', '--stop', '8.25')
        (stop,) = stack.broker.working()
        assert 'placed' in placed and 'Failed' not in placed
        assert 'stop @ 8.25 for 100 AUDIT' in placed and f'order {stop.order_id}' in placed
        assert cli._exit_code == 0

        replaced = command.protect_as_text('AUDIT', '--trail', '5.5')
        assert 'placed' in replaced and f'(order {stop.order_id})' in replaced       # the stop it replaced
        assert cli._exit_code == 0

        refused = command.protect_as_text('OTHER', '--stop', '15')                    # SELL adds to the short
        assert 'Failed to place protective order' in refused and 'placed:' not in refused
        assert 'protective/exit-class only' in refused
        assert cli._exit_code == 1
        assert [s.symbol for s in stack.broker.working()] == ['AUDIT']
    finally:
        stack.close()


# ---------------------------------------------------------------------------
# a second protect replaces the first, and says so
# ---------------------------------------------------------------------------

def test_a_second_protect_reports_the_stop_it_replaced(command):
    first = command.protect('AUDIT', '--stop', '8.25')
    second = command.protect('AUDIT', '--trail', '5.5')
    assert first['success'] and second['success']
    assert len(second['replaced']) == 1
    assert 'cancelled working STP SELL 100 AUDIT stop 8.25' in second['replaced'][0]
    assert f"(order {first['order_id']})" in second['replaced'][0]
    assert command.at_the_broker() == [('AUDIT', 'TRAIL', 'SELL', 100.0, None, None, 5.5, 'GTC', 100)]


def test_a_protect_that_replaces_a_stop_and_a_take_profit_reports_both(command):
    """A stop for 60 and a take-profit for 40 fit in the position together; a trailing stop
    for the whole of it cancels both, and `replaced` has a line for each - by order id, with
    that order's own type, size and price."""
    stop = command.protect('AUDIT', '--stop', '8.25', '--quantity', '60')
    target = command.protect('AUDIT', '--take-profit', '12.5', '--quantity', '40')
    assert stop['success'] and target['success'] and target['replaced'] == []
    trail = command.protect('AUDIT', '--trail', '5.5')
    assert trail['success'] is True, trail
    assert len(trail['replaced']) == 2
    (stop_line,) = [line for line in trail['replaced'] if f"(order {stop['order_id']})" in line]
    (target_line,) = [line for line in trail['replaced'] if f"(order {target['order_id']})" in line]
    assert 'cancelled working STP SELL 60 AUDIT stop 8.25' in stop_line
    assert 'cancelled working LMT SELL 40 AUDIT limit 12.5' in target_line
    assert command.at_the_broker() == [('AUDIT', 'TRAIL', 'SELL', 100.0, None, None, 5.5, 'GTC', 100)]
