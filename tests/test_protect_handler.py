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
from trader.data.data_access import PortfolioSummary
from ib_async import Stock


class Command:
    """The stack, an SDK wired to it, and what the last command printed."""

    def __init__(self, stack, capsys, marks):
        self.stack, self.broker, self.capsys = stack, stack.broker, capsys
        self.rpc_calls = []
        client = _make_mock_rpc()
        rpc = client.rpc.return_value
        # The portfolio as IB reports it: a US stock carries its LISTING exchange as the
        # route and no primaryExchange (ib_async 3). Marks are what the handler judges against.
        rpc.get_portfolio_summary.side_effect = lambda: [
            PortfolioSummary(Stock('AUDIT', 'NYSE', 'USD', conId=audit().conId), self.broker.held(audit()),
                             marks.get('AUDIT'), 0.0, 10.0, 0.0, 0.0, ACCOUNT, 0.0),
            PortfolioSummary(Stock('OTHER', 'NASDAQ', 'USD', conId=other().conId), self.broker.held(other()),
                             marks.get('OTHER'), 0.0, 20.0, 0.0, 0.0, ACCOUNT, 0.0)]

        def place_standalone_order(**kwargs):
            self.rpc_calls.append(kwargs)
            return stack.api.place_standalone_order(**kwargs)      # the SDK runs the coroutine

        rpc.place_standalone_order.side_effect = place_standalone_order
        self.sdk = _make_mmr_with_mock(client)

    def protect(self, *argv):
        """Run `mmr --json protect <argv>`; return the JSON document it printed."""
        arguments = cli.build_parser().parse_args(['protect', *argv])
        self.capsys.readouterr()
        cli._handle_protect(self.sdk, arguments)
        printed = self.capsys.readouterr().out.strip()
        return json.loads(printed.splitlines()[-1])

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
    assert 'Nothing was placed or cancelled' in reply['message'] and '--force' in reply['message']
    assert command.rpc_calls == [] and command.broker.sent == [] and command.broker.cancels == []
    assert cli._exit_code == 1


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
    assert cli._exit_code == 0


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


def test_exactly_one_kind_of_protection_per_command(command):
    for argv in (['AUDIT'], ['AUDIT', '--stop', '8', '--trail', '5'],
                 ['AUDIT', '--stop', '8', '--take-profit', '12', '--trail', '5']):
        reply = command.protect(*argv)
        assert reply['success'] is False and 'exactly one of --stop, --trail, or --take-profit' in reply['message']
    assert command.rpc_calls == []


def test_a_symbol_that_is_not_held_is_not_protected(command):
    reply = command.protect('NOSUCH', '--stop', '8.25')
    assert reply['success'] is False and 'no open position found' in reply['message']
    assert command.rpc_calls == []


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
