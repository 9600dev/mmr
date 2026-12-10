"""What an operator types is the order that is sent.

`mmr buy`, `mmr sell` and `mmr close` are the commands a person reaches for
when something has to happen now, and until this file nothing asserted which
side, how much, at what price or on which contract they send. With
``MMR.buy`` sending SELL, ``MMR.sell`` sending BUY, the CLI's `buy` calling
``mmr.sell``, the amount and the quantity swapped, the limit dropped or the
market flag forced, every test in the repository still passed (register G28:
the assertions that existed were on the canned success of a ``MagicMock``).

Three layers are driven here, all production code:

* the command line is parsed by ``trader.mmr_cli.build_parser`` and run by
  ``trader.mmr_cli.dispatch``;
* the SDK is a real ``trader.sdk.MMR``;
* the RPC records what would cross the wire, bound against the real
  ``TraderServiceApi`` signatures (``tests/command_harness.py``).

The last class goes one step further and puts the real trader_service
endpoint and the real ``Trader`` behind the SDK, so the assertion is on the
order that reaches the broker adapter.

The universally quantified form of the same statements is the spec:
``tests/invariants/test_command_to_order.py``.
"""
import datetime as dt
import json
import math

import pandas as pd
import pytest

from command_harness import (ACCOUNT, AMD, AMD_CALL, BHP_ADR, BHP_ASX, SHOP, Desk, Holding, Listing, catalogue,
                             no_role_and_no_key, run_cli, sdk_over)
from trader.common.reactivex import SuccessFail


@pytest.fixture(autouse=True)
def _an_operators_shell():
    with no_role_and_no_key():
        yield


def _book():
    """A CAD-base book: a US long, a Canadian short, an option, nothing else."""
    return Desk(holdings=[Holding(AMD, 11, 150.0, daily_pnl=5.0),
                          Holding(SHOP, -40, 90.0, daily_pnl=3.0),
                          Holding(AMD_CALL, 2, 5.0, daily_pnl=1.0)])


def _order(rpc):
    """The single order a command sent, and proof that it did nothing else."""
    order = rpc.only('place_order_simple')
    assert rpc.changes() == [order], [call.method for call in rpc.changes()]
    return order


# --------------------------------------------------------------------------- buy / sell

class TestBuyAndSellSendWhatWasTyped:

    @pytest.mark.parametrize(('argv', 'action', 'amount', 'quantity', 'limit', 'market', 'listing'), [
        ('buy AMD --market --quantity 3', 'BUY', None, 3.0, None, True, AMD),
        ('sell AMD --market --quantity 3', 'SELL', None, 3.0, None, True, AMD),
        ('buy AMD --market --amount 5000', 'BUY', 5000.0, None, None, True, AMD),
        ('sell AMD --market --amount 5000', 'SELL', 5000.0, None, None, True, AMD),
        ('sell AMD --limit 41.5 --quantity 7', 'SELL', None, 7.0, 41.5, False, AMD),
        ('buy AMD --limit 12.25 --amount 2500', 'BUY', 2500.0, None, 12.25, False, AMD),
        # a fractional size, a price that is not a round number
        ('buy SHOP --limit 89.999 --quantity 0.25', 'BUY', None, 0.25, 89.999, False, SHOP),
        # the same ticker is two instruments: the hint decides, and only the hint
        ('sell BHP --market --quantity 10 --exchange ASX', 'SELL', None, 10.0, None, True, BHP_ASX),
        ('buy BHP --limit 61 --quantity 5 --currency USD', 'BUY', None, 5.0, 61.0, False, BHP_ADR),
        ('sell BHP --limit 44 --quantity 5 --exchange ASX --currency AUD', 'SELL', None, 5.0, 44.0, False, BHP_ASX),
        # a derivative is named by its security type, never reached by accident
        ('buy AMD --market --quantity 1 --sectype OPT', 'BUY', None, 1.0, None, True, AMD_CALL),
    ])
    def test_the_side_size_price_and_contract_reach_the_rpc(
            self, argv, action, amount, quantity, limit, market, listing):
        mmr, rpc = sdk_over(_book())

        run_cli(mmr, argv.split())

        order = _order(rpc)
        assert order['action'] == action
        assert order['equity_amount'] == amount
        assert order['quantity'] == quantity
        assert order['limit_price'] == limit
        assert order['market_order'] is market
        assert order.con_id == listing.con_id
        assert order['contract'].currency == listing.currency
        assert order['contract'].secType == listing.sec_type
        # Nothing the operator did not type rides along.
        assert order['stop_loss_percentage'] == 0.0
        assert order['debug'] is False
        assert order['skip_risk_gate'] is False
        assert order['algo_name'] == 'global'
        assert order['approver_key'] == ''
        assert order['allow_overnight'] is False

    def test_buy_and_sell_are_not_each_other(self):
        """The same arguments under the two verbs differ in the side and in nothing else."""
        sent = {}
        for verb in ('buy', 'sell'):
            mmr, rpc = sdk_over(_book())
            run_cli(mmr, [verb, 'AMD', '--limit', '149.5', '--quantity', '4'])
            arguments = dict(_order(rpc).arguments)
            sent[verb] = (arguments.pop('action'), arguments.pop('client_intent_id'), arguments)
        assert (sent['buy'][0], sent['sell'][0]) == ('BUY', 'SELL')
        assert sent['buy'][2] == sent['sell'][2]

    def test_overnight_is_sent_only_when_asked_for(self):
        mmr, rpc = sdk_over(_book())
        run_cli(mmr, 'buy AMD --limit 150 --quantity 2 --overnight'.split())
        assert _order(rpc)['allow_overnight'] is True

    def test_every_order_carries_its_own_intent_id(self):
        """The id is what makes a retry of a lost reply safe; two commands never share one."""
        mmr, rpc = sdk_over(_book())
        run_cli(mmr, 'buy AMD --market --quantity 1'.split())
        run_cli(mmr, 'buy AMD --market --quantity 1'.split())
        first, second = (call['client_intent_id'] for call in rpc.sent('place_order_simple'))
        assert first.startswith('direct:') and second.startswith('direct:') and first != second

    @pytest.mark.parametrize('argv', [
        'buy AMD --quantity 3',                    # neither --market nor --limit
        'sell AMD --market',                       # neither --amount nor --quantity
        'buy NOSUCH --market --quantity 3',        # not an instrument
        'sell BHP --market --quantity 3',          # two instruments, none named
        'buy AMD --market --quantity 1 --exchange ASX',     # a hint no listing satisfies
    ])
    def test_a_command_that_does_not_name_one_order_sends_nothing(self, argv, capsys):
        mmr, rpc = sdk_over(_book())
        run_cli(mmr, argv.split())
        assert rpc.changes() == []
        assert json.loads(capsys.readouterr().out)['success'] is False

    def test_a_number_that_is_also_a_conid_is_not_guessed(self, capsys):
        """`mmr buy 4391` is the ticker 4391 or AMD's conId: refused, nothing sent."""
        mmr, rpc = sdk_over(_book())
        run_cli(mmr, 'buy 4391 --market --quantity 1'.split())
        assert rpc.changes() == []
        assert 'ambiguous' in json.loads(capsys.readouterr().out)['message']

    def test_the_sdk_sends_the_same_order_without_the_cli(self):
        mmr, rpc = sdk_over(_book())
        assert mmr.sell('AMD', quantity=7, limit_price=41.5, exchange='', currency='USD').is_success()
        order = _order(rpc)
        assert (order['action'], order['quantity'], order['limit_price'], order['market_order'],
                order['equity_amount'], order.con_id) == ('SELL', 7, 41.5, False, None, AMD.con_id)

    def test_an_rpc_that_fails_is_reported_as_unknown_not_as_refused(self):
        """The order may have gone out: the reply says so and names the intent to reconcile."""
        desk = _book()

        def lost(**_):
            raise TimeoutError('no reply')
        desk.place_order_simple = lost
        mmr, rpc = sdk_over(desk)

        result = mmr.buy('AMD', market=True, quantity=1)

        assert not result.is_success() and str(result.error).startswith('UNKNOWN')
        assert result.client_intent_id == rpc.only('place_order_simple')['client_intent_id']
        assert result.client_intent_id in str(result.error)
        assert not result.not_submitted


class TestTheDispatcherCallsTheVerbThatWasTyped:
    """The dispatcher alone, against an SDK that only records: `buy` reaches
    ``MMR.buy`` and `sell` reaches ``MMR.sell``, with the typed values under
    the right names."""

    class _Sdk:
        def __init__(self):
            self.calls = []

        def check_ib_upstream(self):
            return None

        def buy(self, symbol, **kwargs):
            self.calls.append(('buy', symbol, kwargs))
            return SuccessFail.success()

        def sell(self, symbol, **kwargs):
            self.calls.append(('sell', symbol, kwargs))
            return SuccessFail.success()

    @pytest.mark.parametrize('verb', ['buy', 'sell'])
    def test_verb_and_arguments(self, verb):
        sdk = self._Sdk()
        run_cli(sdk, [verb, 'BHP', '--limit', '44.5', '--quantity', '3', '--amount', '700',
                      '--exchange', 'ASX', '--currency', 'AUD', '--sectype', 'STK', '--overnight'])
        assert sdk.calls == [(verb, 'BHP', dict(amount=700.0, quantity=3.0, limit_price=44.5, market=False,
                                                sec_type='STK', exchange='ASX', currency='AUD',
                                                allow_overnight=True))]

    @pytest.mark.parametrize('verb', ['buy', 'sell'])
    def test_defaults(self, verb):
        sdk = self._Sdk()
        run_cli(sdk, [verb, 'AMD', '--market', '--quantity', '3'])
        assert sdk.calls == [(verb, 'AMD', dict(amount=None, quantity=3.0, limit_price=None, market=True,
                                                sec_type='STK', exchange='', currency='',
                                                allow_overnight=False))]


# --------------------------------------------------------------------------- close

class TestCloseSendsTheReducingOrder:

    @pytest.mark.parametrize(('argv', 'action', 'quantity', 'listing'), [
        ('close AMD --yes', 'SELL', 11.0, AMD),                     # a long is closed by selling
        ('close SHOP --yes', 'BUY', 40.0, SHOP),                    # a short is closed by BUYING
        ('close AMD --quantity 4 --yes', 'SELL', 4.0, AMD),         # part of it
        ('close SHOP --quantity 4 --yes', 'BUY', 4.0, SHOP),
        ('close AMD --quantity 50 --yes', 'SELL', 11.0, AMD),       # never more than is held
        ('close SHOP --quantity 50 --yes', 'BUY', 40.0, SHOP),
        ('close amd --yes', 'SELL', 11.0, AMD),                     # typed in lower case
        ('close --conid 100003 --yes', 'BUY', 40.0, SHOP),          # by exact conId
        ('close --conid 700001 --quantity 1 --yes', 'SELL', 1.0, AMD_CALL),
        ('c AMD -y', 'SELL', 11.0, AMD),                            # the alias
    ])
    def test_side_size_and_contract(self, argv, action, quantity, listing):
        mmr, rpc = sdk_over(_book())

        run_cli(mmr, argv.split())

        order = _order(rpc)
        assert (order['action'], order['quantity'], order.con_id) == (action, quantity, listing.con_id)
        # A close is a market order for a quantity: no price, no amount.
        assert order['market_order'] is True
        assert order['limit_price'] is None
        assert order['equity_amount'] is None
        assert order['stop_loss_percentage'] == 0.0 and order['debug'] is False

    @pytest.mark.parametrize('argv', [
        'close AMD',                    # not confirmed, and nobody to ask
        'close NOSUCH --yes',           # no such position
        'close --conid 4036812 --yes',  # a real listing that is not held
        'close 1 --yes',                # a row number outside the REPL
        'close --yes',                  # nothing named
    ])
    def test_a_close_that_names_no_open_position_sends_nothing(self, argv, capsys):
        mmr, rpc = sdk_over(_book())
        run_cli(mmr, argv.split())
        assert rpc.changes() == []
        assert json.loads(capsys.readouterr().out)['success'] is False

    @pytest.mark.parametrize('flat', [0.0, -0.0])
    def test_a_flat_position_is_not_closed(self, flat, capsys):
        desk = _book()
        desk.holdings[0].position = flat
        mmr, rpc = sdk_over(desk)
        run_cli(mmr, 'close AMD --quantity 5 --yes'.split())
        assert rpc.changes() == []
        assert 'nothing to close' in json.loads(capsys.readouterr().out)['message']

    def test_a_row_number_closes_that_row_inside_the_repl(self):
        mmr, rpc = sdk_over(_book())
        mmr.portfolio()                                     # the table the operator is looking at
        row = next(number for number, symbol in mmr._position_map.items() if symbol == 'SHOP')
        run_cli(mmr, ['close', str(row), '--yes'], interactive=True)
        order = _order(rpc)
        assert (order['action'], order['quantity'], order.con_id) == ('BUY', 40.0, SHOP.con_id)

    def test_a_row_number_is_the_row_of_the_table_that_was_shown(self, capsys):
        """The operator reads a number off the `portfolio` table and types
        `close N`. The table and the map `close N` looks the number up in are
        numbered in two places; here every row of the table is closed by its
        number and must be the position that row shows."""
        mmr, _ = sdk_over(_book())
        run_cli(mmr, ['portfolio', '--table'], interactive=True)
        shown = {row['#']: row for row in json.loads(capsys.readouterr().out)['data']}
        assert [shown[n]['conId'] for n in sorted(shown)] == [AMD.con_id, SHOP.con_id, AMD_CALL.con_id]

        for number, row in shown.items():
            mmr, rpc = sdk_over(_book())
            run_cli(mmr, ['portfolio', '--table'], interactive=True)
            run_cli(mmr, ['close', str(number), '--yes'], interactive=True)
            order = _order(rpc)
            assert (order.con_id, order['quantity']) == (row['conId'], abs(row['position'])), f'close {number}'
            assert order['action'] == ('SELL' if row['position'] > 0 else 'BUY')

    def test_the_reply_says_what_was_closed(self, capsys):
        mmr, rpc = sdk_over(_book())
        run_cli(mmr, 'close SHOP --quantity 50 --yes'.split())
        reply = json.loads(capsys.readouterr().out)
        assert reply['success'] is True and reply['symbol'] == 'SHOP' and reply['quantity'] == 40.0
        assert _order(rpc)['quantity'] == 40.0
        assert reply['order_id'] == 9001                    # the receipt of the order that was sent


class TestASizeAskedForWithAMinusSign:
    """`quantity=-40` and `--quantity -40` ask for 40 shares. The sign of a
    request is not a side - the side is the position's - and the size is still
    at most what is held. A script that passes a short's signed size along
    (`quantity=position`) relies on it: sent as it stands, the server refuses a
    negative quantity and the close does not happen. (The property over all
    books, sizes and routes is in the spec.)"""

    CASES = [
        ('AMD', -5, 'SELL', 5),             # long 11: five of them
        ('AMD', -50, 'SELL', 11),           # more than is held, with either sign: what is held
        ('SHOP', -5, 'BUY', 5),             # short 40
        ('SHOP', -40, 'BUY', 40),           # the short's own signed size
        ('SHOP', -50, 'BUY', 40),
    ]

    @pytest.mark.parametrize(('symbol', 'requested', 'action', 'quantity'), CASES)
    def test_through_the_sdk(self, symbol, requested, action, quantity):
        mmr, rpc = sdk_over(_book())

        assert mmr.close_position(symbol, quantity=requested).is_success()

        order = _order(rpc)
        assert (order['action'], order['quantity']) == (action, quantity)

    @pytest.mark.parametrize(('symbol', 'requested', 'action', 'quantity'), CASES)
    @pytest.mark.parametrize('typed', ['--quantity {}', '--quantity={}', '--quantity {}.0'])
    def test_through_the_command_line(self, typed, symbol, requested, action, quantity, capsys):
        mmr, rpc = sdk_over(_book())

        run_cli(mmr, f'close {symbol} {typed.format(requested)} --yes'.split())

        order = _order(rpc)
        assert (order['action'], order['quantity']) == (action, quantity)
        assert json.loads(capsys.readouterr().out)['quantity'] == quantity      # and the reply says so


class TestARequestedSizeThatIsNoSize:
    """What `close` does TODAY when the size asked for is zero, NaN or infinite.

    None of this is specified, and the spec says so. It is pinned as it stands
    for two reasons. Three wrong implementations of the size passed every test
    before this class (a requested 0 closing the whole position through the
    SDK; `--quantity 0` passed on as zero; a NaN clamped to the position). And
    which answer is MEANT is the owner's decision (register, decision 13),
    which is easier to take against facts:

        asked for    MMR.close_position(quantity=)     mmr close --quantity
        0            an order for 0 shares             the WHOLE position
        NaN          an order for NaN shares           an order for NaN shares
        infinity     the whole position                the whole position

    The server refuses a quantity of zero or NaN before the broker sees it
    (``TestTheTypedOrderIsTheBrokerOrder``), so three of the four odd cells
    place nothing. `--quantity 0` is the one that trades: it closes everything.
    A change to any cell fails here and has to be made on purpose.
    """

    @pytest.mark.parametrize('zero', [0, 0.0, -0.0])
    @pytest.mark.parametrize(('symbol', 'action'), [('AMD', 'SELL'), ('SHOP', 'BUY')])
    def test_the_sdk_sends_zero_as_an_order_for_zero(self, symbol, action, zero):
        mmr, rpc = sdk_over(_book())

        mmr.close_position(symbol, quantity=zero)

        order = _order(rpc)
        assert (order['action'], order['quantity']) == (action, 0)

    @pytest.mark.parametrize('typed', ['0', '0.0', '-0'])
    @pytest.mark.parametrize(('symbol', 'action', 'held'), [('AMD', 'SELL', 11.0), ('SHOP', 'BUY', 40.0)])
    def test_the_command_line_reads_zero_as_the_whole_position(self, symbol, action, held, typed, capsys):
        """The handler tests the option for truth, so `--quantity 0` is the same
        as no `--quantity` at all."""
        mmr, rpc = sdk_over(_book())

        run_cli(mmr, ['close', symbol, '--quantity', typed, '--yes'])

        order = _order(rpc)
        assert (order['action'], order['quantity']) == (action, held)
        assert json.loads(capsys.readouterr().out)['quantity'] == held

    @pytest.mark.parametrize('route', ['sdk', 'command line'])
    @pytest.mark.parametrize(('symbol', 'action'), [('AMD', 'SELL'), ('SHOP', 'BUY')])
    def test_nan_is_passed_on_as_nan(self, symbol, action, route):
        """NaN is not above the position, so the clamp lets it through, on the
        position's own side."""
        mmr, rpc = sdk_over(_book())

        if route == 'sdk':
            mmr.close_position(symbol, quantity=float('nan'))
        else:
            run_cli(mmr, ['close', symbol, '--quantity', 'nan', '--yes'])

        order = _order(rpc)
        assert order['action'] == action and math.isnan(order['quantity'])

    @pytest.mark.parametrize('route', ['sdk +inf', 'sdk -inf', 'command line inf', 'command line =-inf'])
    @pytest.mark.parametrize(('symbol', 'action', 'held'), [('AMD', 'SELL', 11.0), ('SHOP', 'BUY', 40.0)])
    def test_infinity_is_the_whole_position(self, symbol, action, held, route):
        """More than is held, like any other oversized request."""
        mmr, rpc = sdk_over(_book())

        if route.startswith('sdk'):
            mmr.close_position(symbol, quantity=float(route.split()[1]))
        else:
            option = ['--quantity', 'inf'] if route.endswith(' inf') else ['--quantity=-inf']
            run_cli(mmr, ['close', symbol] + option + ['--yes'])

        order = _order(rpc)
        assert (order['action'], order['quantity']) == (action, held)


class TestACloseOfWhatAStrategyHolds:
    """A holding a strategy's executor attributes to itself is closed THROUGH
    that executor, and the direct order is for what no strategy owns. Sent in
    full as well, the strategy's shares would be sold a second time."""

    @staticmethod
    def _desk(attributed):
        desk = _book()                                      # AMD: long 11
        desk.strategy_holdings = [{'strategy': 'orb_amd', 'conid': AMD.con_id, 'quantity': attributed,
                                   'protective_order_id': 77}]
        return desk

    def test_the_direct_order_is_for_what_no_strategy_owns(self):
        mmr, rpc = sdk_over(self._desk(4))

        result = mmr.close_position('AMD')

        assert result.is_success()
        handed, order = rpc.changes()                       # the executor first, then the rest
        assert (handed.method, handed['strategy'], handed['conid']) == (
            'close_strategy_holding', 'orb_amd', AMD.con_id)
        assert (order.method, order['action'], order['quantity'], order.con_id) == (
            'place_order_simple', 'SELL', 7.0, AMD.con_id)
        assert [report['strategy'] for report in result.strategy_closes] == ['orb_amd']

    def test_a_position_a_strategy_holds_entirely_sends_no_direct_order(self):
        mmr, rpc = sdk_over(self._desk(11))

        result = mmr.close_position('AMD')

        assert result.is_success()
        assert [call.method for call in rpc.changes()] == ['close_strategy_holding']

    def test_a_partial_close_is_sent_directly_and_in_full(self):
        """Which lot a partial close means is not the SDK's to guess: nothing is
        handed to the executor and nothing is taken off the size."""
        mmr, rpc = sdk_over(self._desk(4))

        assert mmr.close_position('AMD', quantity=5).is_success()

        order = _order(rpc)
        assert (order['action'], order['quantity']) == ('SELL', 5)

    def test_another_instruments_holding_takes_nothing_off(self):
        desk = self._desk(4)
        desk.strategy_holdings[0]['conid'] = SHOP.con_id
        mmr, rpc = sdk_over(desk)

        assert mmr.close_position('AMD').is_success()

        order = _order(rpc)
        assert (order['action'], order['quantity']) == ('SELL', 11.0)

    def test_through_the_command_line(self, capsys):
        mmr, rpc = sdk_over(self._desk(4))

        run_cli(mmr, 'close AMD --yes'.split())

        assert [(call.method, call.arguments.get('quantity')) for call in rpc.changes()] == [
            ('close_strategy_holding', None), ('place_order_simple', 7.0)]
        reply = json.loads(capsys.readouterr().out)
        assert reply['success'] is True
        assert [report['strategy'] for report in reply['strategy_closes']] == ['orb_amd']


BUG_24 =('BUG-24: close decides the side with `pos_size > 0` and guards only `pos_size == 0`, so a '
          'position whose size is NaN is closed with a BUY')


class TestAPositionOfUnknownSizeIsNotClosed:
    """A position row can carry no size: ``PortfolioItem.position`` is unset until
    IB reports it, and the server turns that into NaN. Nothing can be said about
    which side reduces such a position, so `close` must send nothing."""

    def test_an_unset_broker_position_reaches_the_sdk_as_nan(self):
        """Where the NaN comes from, through the server's own portfolio read."""
        from types import SimpleNamespace
        from ib_async.objects import PortfolioItem
        from trader.trading.trading_runtime import Trader
        item = PortfolioItem(contract=AMD.held_contract(), position=None, marketPrice=None,
                             marketValue=None, averageCost=None, unrealizedPNL=None, realizedPNL=None,
                             account='DU_COMMANDS')
        server = object.__new__(Trader)
        server.ib_account = 'DU_COMMANDS'
        server.pnl = SimpleNamespace(cache={})
        server.portfolio = SimpleNamespace(portfolio_items=[], get_portfolio_items=lambda: [])
        server.client = SimpleNamespace(ib=SimpleNamespace(portfolio=lambda account=None: [item]))
        desk = _book()
        desk.get_portfolio_summary = server._get_portfolio_summary_sync
        mmr, _ = sdk_over(desk)

        row = mmr.portfolio().iloc[0]

        assert row['symbol'] == 'AMD' and math.isnan(row['position'])

    def test_the_row_comes_from_the_servers_cache_not_from_ib_asyncs_portfolio(self):
        """How such a row exists with the ib_async this stack runs. ib_async 3
        does not keep an item whose size is unset (or zero): ``ib.portfolio()``
        never lists it. It hands the update to its listeners all the same, and
        the server's own cache stores it. That cache is what the server
        answers from when IB lists nothing for the account (BUG-23) - so the
        NaN row, and with it BUG-24, is reached on that path."""
        from types import SimpleNamespace
        from ib_async import IB
        from trader.trading.portfolio import Portfolio
        from trader.trading.trading_runtime import Trader
        ib = IB()                                           # the real client, never connected
        server = object.__new__(Trader)
        server.ib_account = ACCOUNT
        server.pnl = SimpleNamespace(cache={})
        server.portfolio = Portfolio()                      # as Trader.__init__ builds it
        server.client = SimpleNamespace(ib=ib)
        ib.updatePortfolioEvent += server.portfolio.add_portfolio_item      # Trader.__update_portfolio's first act

        # IB reports the position before it has a size for it.
        ib.wrapper.updatePortfolio(AMD.held_contract(), None, None, None, None, None, None, ACCOUNT)

        assert ib.portfolio(ACCOUNT) == []                  # ib_async dropped it ...
        desk = _book()
        desk.get_portfolio_summary = server._get_portfolio_summary_sync
        mmr, _ = sdk_over(desk)
        row = mmr.portfolio().iloc[0]                       # ... and the server serves it from its cache
        assert row['symbol'] == 'AMD' and math.isnan(row['position'])

    @pytest.mark.xfail(strict=True, reason=BUG_24)
    @pytest.mark.parametrize('argv', ['close AMD --quantity 5 --yes', 'close AMD --yes',
                                      'close --conid 4391 --quantity 5 --yes'])
    def test_the_command_line_sends_nothing(self, argv):
        desk = _book()
        desk.holdings[0].position = float('nan')
        mmr, rpc = sdk_over(desk)
        run_cli(mmr, argv.split())
        assert rpc.changes() == [], [(c.method, c['action'], c['quantity']) for c in rpc.changes()]

    def test_control_the_same_commands_close_a_position_that_has_a_size(self):
        """The xfail above fails for the NaN, not for the fixture."""
        for argv, quantity in (('close AMD --quantity 5 --yes', 5.0), ('close AMD --yes', 11.0),
                               ('close --conid 4391 --quantity 5 --yes', 5.0)):
            mmr, rpc = sdk_over(_book())
            run_cli(mmr, argv.split())
            order = _order(rpc)
            assert (order['action'], order['quantity']) == ('SELL', quantity)


BUG_23 = ('BUG-23: when IB reports nothing for the trading account the server answers from its Portfolio '
          'cache, which has no account filter and never forgets an item, and `close` sizes its order from that row')


class TestAPositionOfAnotherAccountIsNotClosed:
    """The login can see more than one account; trader_service trades one. A
    position of another account must not size, side or prompt a close in the
    trading account. Through the server's own portfolio read, like the NaN
    above: the SDK acts on the rows it is given and cannot tell whose they are.

    How far this reaches today: the server's cache keeps every portfolio
    update it is handed, whatever the account, and serves all of it when IB
    lists nothing for the trading account. IB sends such updates for the
    account the connection subscribed to, which is the pinned one, so another
    account's row gets in only where that does not hold (no account pinned;
    a subscription changed under a running service). The missing filter is
    the defect; this is what it lets through at the command line."""

    @staticmethod
    def _item(position, account):
        from ib_async.objects import PortfolioItem
        return PortfolioItem(contract=AMD.held_contract(), position=position, marketPrice=150.0,
                             marketValue=position * 150.0, averageCost=150.0, unrealizedPNL=0.0,
                             realizedPNL=0.0, account=account)

    def _sdk(self, at_the_broker, seen_by_the_server):
        """``at_the_broker``: what IB holds, for every account, right now.
        ``seen_by_the_server``: the portfolio updates its cache was sent."""
        from types import SimpleNamespace
        from trader.trading.portfolio import Portfolio
        from trader.trading.trading_runtime import Trader
        server = object.__new__(Trader)
        server.ib_account = ACCOUNT
        server.pnl = SimpleNamespace(cache={})
        server.portfolio = Portfolio()                      # as Trader.__init__ builds it
        for item in seen_by_the_server:
            server.portfolio.add_portfolio_item(item)
        server.client = SimpleNamespace(ib=SimpleNamespace(
            portfolio=lambda account=None: [item for item in at_the_broker if account in (None, item.account)]))
        desk = Desk()
        desk.get_portfolio_summary = server._get_portfolio_summary_sync
        return sdk_over(desk)

    ROUTES = {
        'sdk': lambda mmr: mmr.close_position('AMD'),
        'command line': lambda mmr: run_cli(mmr, 'close AMD --yes'.split()),
        'command line, by conId': lambda mmr: run_cli(mmr, 'close --conid 4391 --yes'.split()),
        'close-all': lambda mmr: run_cli(mmr, 'close-all-positions --yes'.split(), json_mode=False),
    }

    @pytest.mark.xfail(strict=True, raises=AssertionError, reason=BUG_23)
    @pytest.mark.parametrize('theirs', [500, -500])
    @pytest.mark.parametrize('route', sorted(ROUTES))
    def test_a_flat_trading_account_sends_nothing(self, route, theirs):
        """Our account holds no AMD; another account is long (or short) 500 and
        the server's cache has seen that row. `close AMD` then sends SELL 500 -
        or BUY 500 - in the trading account, where it opens a position."""
        other = self._item(theirs, 'DU_SOMEONE_ELSE')
        mmr, rpc = self._sdk(at_the_broker=[other], seen_by_the_server=[other])
        mmr.portfolio()             # the read answers: a read that raised would also send nothing

        self.ROUTES[route](mmr)

        assert rpc.orders() == [], [(c.method, c['action'], c['quantity']) for c in rpc.orders()]

    @pytest.mark.parametrize('theirs', [500, -500])
    @pytest.mark.parametrize('route', ['sdk', 'command line', 'command line, by conId'])
    def test_control_our_own_position_is_what_a_close_reads_while_ib_reports_it(self, route, theirs):
        """The xfail above fails for the empty report, not for the second
        account: with our 11 shares reported, the other account's row is not
        served and the close is ours."""
        ours, other = self._item(11, ACCOUNT), self._item(theirs, 'DU_SOMEONE_ELSE')
        mmr, rpc = self._sdk(at_the_broker=[other, ours], seen_by_the_server=[other, ours])

        self.ROUTES[route](mmr)

        order = _order(rpc)
        assert (order['action'], order['quantity'], order.con_id) == ('SELL', 11.0, AMD.con_id)


class TestTheCloseHandlerItself:
    """The handler's own decisions, against an SDK that only records. Behind the
    real SDK two of them are invisible at the RPC (the SDK clamps and refuses a
    flat position a second time), so they are asked here."""

    class _Sdk:
        _position_map: dict = {}

        def __init__(self, rows):
            self.rows = rows
            self.closes = []

        def check_ib_upstream(self):
            return None

        def portfolio(self):
            return pd.DataFrame(self.rows)

        positions = portfolio

        def close_position(self, symbol, **kwargs):
            self.closes.append((symbol, kwargs))
            return SuccessFail.success()

    ROWS = [{'symbol': 'AMD', 'conId': 4391, 'position': 11.0, 'currency': 'USD', 'mktPrice': 150.0},
            {'symbol': 'SHOP', 'conId': 100003, 'position': -40.0, 'currency': 'CAD', 'mktPrice': 90.0},
            {'symbol': 'FLAT', 'conId': 555, 'position': 0.0, 'currency': 'USD', 'mktPrice': 1.0}]

    def test_the_position_and_its_conid_are_handed_to_the_sdk(self):
        sdk = self._Sdk(self.ROWS)
        run_cli(sdk, 'close SHOP --quantity 4 --yes'.split())
        assert sdk.closes == [('SHOP', dict(quantity=4.0, con_id=100003, _pos_size=-40.0))]

    @pytest.mark.parametrize(('argv', 'quantity'), [
        ('close AMD --quantity 50 --yes', 11.0),
        ('close SHOP --quantity 50 --yes', 40.0),
        ('close SHOP --quantity -50 --yes', 40.0),
        ('close SHOP --yes', 40.0),
    ])
    def test_the_handler_never_asks_for_more_than_the_position(self, argv, quantity):
        sdk = self._Sdk(self.ROWS)
        run_cli(sdk, argv.split())
        (_, kwargs), = sdk.closes
        assert kwargs['quantity'] == quantity

    def test_a_flat_row_never_reaches_the_sdk(self, capsys):
        sdk = self._Sdk(self.ROWS)
        run_cli(sdk, 'close FLAT --quantity 5 --yes'.split())
        assert sdk.closes == []
        assert 'nothing to close' in json.loads(capsys.readouterr().out)['message']


class TestCloseAllPositions:

    def test_every_position_is_closed_on_its_own_side_and_contract_after_the_cancels(self):
        mmr, rpc = sdk_over(_book())

        run_cli(mmr, 'close-all-positions --yes'.split(), json_mode=False)

        changes = rpc.changes()
        assert changes[0].method == 'cancel_all'            # working orders first
        orders = changes[1:]
        assert all(call.method == 'place_order_simple' for call in orders)
        assert sorted((call.con_id, call['action'], call['quantity']) for call in orders) == sorted([
            (AMD.con_id, 'SELL', 11.0), (SHOP.con_id, 'BUY', 40.0), (AMD_CALL.con_id, 'SELL', 2.0)])
        assert all(call['market_order'] is True and call['limit_price'] is None
                   and call['equity_amount'] is None for call in orders)

    @pytest.mark.parametrize('argv', ['close-all-positions', 'close-all-positions --dry-run',
                                      'close-all-positions --dry-run --yes'])
    def test_nothing_is_cancelled_or_closed_without_a_yes(self, argv):
        mmr, rpc = sdk_over(_book())
        run_cli(mmr, argv.split())
        assert rpc.changes() == []

    def test_a_flat_row_is_skipped(self):
        desk = _book()
        desk.holdings[0].position = 0.0
        mmr, rpc = sdk_over(desk)
        run_cli(mmr, 'close-all-positions --yes'.split(), json_mode=False)
        assert sorted(call.con_id for call in rpc.orders()) == sorted([SHOP.con_id, AMD_CALL.con_id])


# --------------------------------------------------------------------------- the other order commands

class TestCancelAndToMarketNameTheirOrder:

    def test_cancel_sends_the_order_id_that_was_typed(self):
        mmr, rpc = sdk_over(_book())
        run_cli(mmr, 'cancel 42'.split())
        assert [(call.method, call.arguments) for call in rpc.changes()] == [('cancel_order', {'order_id': 42})]

    def test_cancel_all_cancels_and_places_nothing(self):
        mmr, rpc = sdk_over(_book())
        run_cli(mmr, ['cancel-all'])
        assert [call.method for call in rpc.changes()] == ['cancel_all']

    def test_to_market_of_an_order_that_is_not_in_the_book_touches_nothing(self, capsys):
        mmr, rpc = sdk_over(_book())
        run_cli(mmr, 'to-market 42'.split())
        assert rpc.changes() == []
        assert '#42 not found' in json.loads(capsys.readouterr().out)['message']


class TestProtectSendsTheStopThatWasTyped:

    @pytest.mark.parametrize(('argv', 'order_type', 'action', 'quantity', 'aux', 'limit', 'trail', 'listing'), [
        ('protect AMD --stop 120', 'STP', 'SELL', 11.0, 120.0, 0.0, 0.0, AMD),
        ('protect AMD --take-profit 180', 'LMT', 'SELL', 11.0, 0.0, 180.0, 0.0, AMD),
        ('protect AMD --trail 8', 'TRAIL', 'SELL', 11.0, 0.0, 0.0, 8.0, AMD),
        ('protect AMD --stop 120 --quantity 4', 'STP', 'SELL', 4.0, 120.0, 0.0, 0.0, AMD),
        # a short is protected by a BUY stop ABOVE the market
        ('protect SHOP --stop 99 --action BUY', 'STP', 'BUY', 40.0, 99.0, 0.0, 0.0, SHOP),
        ('protect SHOP --take-profit 80 --action BUY', 'LMT', 'BUY', 40.0, 0.0, 80.0, 0.0, SHOP),
    ])
    def test_type_side_size_price_and_contract(self, argv, order_type, action, quantity, aux, limit, trail,
                                               listing):
        mmr, rpc = sdk_over(_book())

        run_cli(mmr, argv.split())

        order = rpc.only('place_standalone_order')
        assert rpc.changes() == [order]
        assert (order['order_type'], order['action'], order['quantity'], order.con_id) == (
            order_type, action, quantity, listing.con_id)
        assert (order['aux_price'], order['limit_price'], order['trailing_percent']) == (aux, limit, trail)
        assert order['tif'] == 'GTC'
        assert order['client_intent_id'].startswith('protective:')

    @pytest.mark.parametrize('argv', [
        'protect AMD --stop 151',                   # a SELL stop above the market: an instant exit
        'protect AMD --take-profit 149',            # a take-profit below it
        'protect SHOP --stop 89 --action BUY',      # a BUY stop below the market
        'protect AMD --stop 120 --quantity 12',     # more than the position
        'protect AMD --stop 120 --trail 5',         # two protections in one command
        'protect AMD',                              # none
        'protect NOSUCH --stop 5',                  # no such position
    ])
    def test_a_protection_that_is_not_one_is_not_sent(self, argv, capsys):
        mmr, rpc = sdk_over(_book())
        run_cli(mmr, argv.split())
        assert rpc.changes() == []
        assert json.loads(capsys.readouterr().out)['success'] is False

    def test_force_places_the_order_as_given(self):
        mmr, rpc = sdk_over(_book())
        run_cli(mmr, 'protect AMD --stop 151 --force'.split())
        order = rpc.only('place_standalone_order')
        assert (order['order_type'], order['aux_price'], order['quantity']) == ('STP', 151.0, 11.0)


# --------------------------------------------------------------------------- end to end

AUDIT = Listing(100, 'AUDIT', 'SMART', 'NASDAQ', 'USD')         # the review harness's instrument


class _TraderService:
    """The real ``TraderServiceApi`` over the real ``Trader`` of the review harness."""

    def __init__(self, trader):
        from trader.messaging.trader_service_api import TraderServiceApi
        self._api = TraderServiceApi(trader)

    def get_status(self):
        return {'ib_upstream_connected': True}

    def __getattr__(self, name):
        return getattr(self._api, name)


@pytest.fixture
def live(tmp_path):
    """``live(held)`` -> ``(mmr, trader)``: the SDK over the real server for a book of ``held`` AUDIT."""
    from review.test_review_order_contract import _coordinated_trader
    from trader.trading.risk_gate import RiskGate, RiskLimits
    traders = []

    def build(held):
        home = tmp_path / f'book{len(traders)}'
        home.mkdir()
        trader = _coordinated_trader(home, held=held)
        trader.risk_gate = RiskGate(RiskLimits(), trader.event_store)
        trader.startup_time = dt.datetime.now()
        trader.universe_accessor = catalogue((AUDIT,))
        traders.append(trader)
        mmr, _ = sdk_over(_TraderService(trader))
        return mmr, trader

    yield build
    for trader in traders:
        trader.order_tracker.close(timeout=1)
        journal = getattr(trader, '_server_order_journal', None)
        if journal is not None:
            journal.journal.close()


def _at_the_broker(trader):
    return [(t.order.action, float(t.order.totalQuantity), t.order.orderType,
             None if t.order.lmtPrice is None else float(t.order.lmtPrice), t.contract.conId)
            for t in trader.placed]


class TestTheTypedOrderIsTheBrokerOrder:
    """Command line -> SDK -> RPC endpoint -> Trader -> broker adapter, nothing
    stubbed in between: the order that arrives is the one that was typed."""

    @pytest.mark.parametrize(('held', 'argv', 'expected'), [
        (0, 'buy AUDIT --market --quantity 3', ('BUY', 3.0, 'MKT', None, 100)),
        (0, 'buy AUDIT --limit 9.5 --quantity 7', ('BUY', 7.0, 'LMT', 9.5, 100)),
        (100, 'sell AUDIT --limit 12 --quantity 7', ('SELL', 7.0, 'LMT', 12.0, 100)),
        (100, 'sell AUDIT --market --quantity 5', ('SELL', 5.0, 'MKT', None, 100)),
        (-100, 'buy AUDIT --market --quantity 5', ('BUY', 5.0, 'MKT', None, 100)),
        (0, 'sell AUDIT --limit 12 --quantity 2', ('SELL', 2.0, 'LMT', 12.0, 100)),     # opens a short
    ])
    def test_buy_and_sell(self, live, held, argv, expected):
        mmr, trader = live(held)
        run_cli(mmr, argv.split())
        assert _at_the_broker(trader) == [expected]

    @pytest.mark.parametrize(('held', 'requested', 'expected'), [
        (100, None, ('SELL', 100.0, 'MKT', None, 100)),
        (-100, None, ('BUY', 100.0, 'MKT', None, 100)),      # a short is closed by buying
        (100, 30, ('SELL', 30.0, 'MKT', None, 100)),
        (-100, 30, ('BUY', 30.0, 'MKT', None, 100)),
        (100, 250, ('SELL', 100.0, 'MKT', None, 100)),       # clamped: the book is flattened, not flipped
        (-100, 250, ('BUY', 100.0, 'MKT', None, 100)),
    ])
    def test_close(self, live, held, requested, expected):
        mmr, trader = live(held)
        mmr.strategy_holdings = lambda con_id: []            # no strategy service in this stack
        assert mmr.close_position('AUDIT', quantity=requested, con_id=100, _pos_size=float(held)).is_success()
        assert _at_the_broker(trader) == [expected]

    @pytest.mark.parametrize(('held', 'requested', 'expected'), [
        (100, -30, ('SELL', 30.0, 'MKT', None, 100)),        # a size with a minus sign is that size
        (-100, -30, ('BUY', 30.0, 'MKT', None, 100)),
        (-100, -100, ('BUY', 100.0, 'MKT', None, 100)),      # a short's own signed size closes it
        (100, -250, ('SELL', 100.0, 'MKT', None, 100)),
        (100, float('inf'), ('SELL', 100.0, 'MKT', None, 100)),
        (-100, float('-inf'), ('BUY', 100.0, 'MKT', None, 100)),
    ])
    def test_close_for_a_size_with_a_minus_sign_or_without_bound(self, live, held, requested, expected):
        mmr, trader = live(held)
        mmr.strategy_holdings = lambda con_id: []
        assert mmr.close_position('AUDIT', quantity=requested, con_id=100, _pos_size=float(held)).is_success()
        assert _at_the_broker(trader) == [expected]

    @pytest.mark.parametrize('held', [100, -100])
    @pytest.mark.parametrize('requested', [0, 0.0, float('nan')])
    def test_a_close_for_zero_or_nan_shares_is_refused_by_the_server(self, live, held, requested):
        """What the SDK passes on for a size that is no size (see
        ``TestARequestedSizeThatIsNoSize``) never reaches the broker: the
        server refuses the order and the reply is a failure, not a receipt."""
        mmr, trader = live(held)
        mmr.strategy_holdings = lambda con_id: []

        result = mmr.close_position('AUDIT', quantity=requested, con_id=100, _pos_size=float(held))

        assert not result.is_success() and str(result.error).startswith('REJECTED')
        assert _at_the_broker(trader) == []

    @pytest.mark.xfail(strict=True, reason=BUG_24)
    def test_a_close_never_adds_to_the_position(self, live):
        """Long 100 at the broker, the SDK's row says NaN: `close --quantity 5`
        arrives as BUY 5 and the server places it as an open beside the long."""
        mmr, trader = live(100)
        mmr.strategy_holdings = lambda con_id: []
        mmr.close_position('AUDIT', quantity=5, con_id=100, _pos_size=float('nan'))
        assert [order for order in _at_the_broker(trader) if order[0] == 'BUY'] == []
