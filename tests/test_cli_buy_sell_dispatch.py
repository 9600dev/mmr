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
import itertools
import json
import math
import sys

import pandas as pd
import pytest

from command_harness import (ACCOUNT, AMD, AMD_CALL, BHP_ADR, BHP_ASX, SHOP, TOYOTA, Desk, Holding, Listing,
                             catalogue, no_role_and_no_key, run_cli, sdk_over)
from command_harness import a_wide_screen, rows_on_the_screen
from command_harness import LISTINGS
from command_harness import names_the_number as _names_the_number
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


# What trader_service reports as the day's P&L of a position its P&L feed has not answered for.
NAN = float('nan')

# For each listing a price, a cost and a realized P&L of its own.
_ITS_OWN = {AMD: (150.0, 120.0, -15.0), SHOP: (90.0, 104.0, 75.0), AMD_CALL: (5.0, 6.5, 30.0),
            TOYOTA: (2500.0, 2380.0, -1200.0), BHP_ADR: (60.0, 55.5, 12.5)}


def _held(listing, position, day):
    """A holding that has nothing in common with its neighbours but what a
    test gives it: its price, its cost, its realized P&L and with them its
    value, its return and its unrealized P&L are its listing's own. In a book
    of these no column of a table is the same for two rows - the account
    apart, and the day's P&L or the currency where a test is about that - so
    no other column could have put the rows in the order they are shown in."""
    price, cost, realized = _ITS_OWN[listing]
    unrealized = (price - cost) * position * float(listing.multiplier or 1)
    return Holding(listing, position, price, daily_pnl=day, avg_cost=cost, unrealized_pnl=unrealized,
                   realized_pnl=realized)


# Twenty stocks, for a book with more rows than pandas' default sort keeps in their order: it is stable up to
# sixteen rows and not beyond. Fifteen in US dollars and five in Canadian; the tickers are not in the order
# of the conIds.
_TWENTY = tuple(Listing(910003 + 37 * n, f'T{(n * 7) % 20:02d}', 'SMART', 'TSE' if n % 4 == 3 else 'NYSE',
                        'CAD' if n % 4 == 3 else 'USD') for n in range(20))


def _twenty_positions(day):
    """A book of twenty positions, long and short, reported in the order of
    ``_TWENTY``; ``day(n)`` is the day's P&L of the n-th. Size, price, cost,
    value, return, unrealized and realized P&L are each position's own."""
    holdings = []
    for n, listing in enumerate(_TWENTY):
        position = (n % 4 + 2) * 15 * (-1 if n % 3 == 1 else 1)
        price, cost = 12.5 + 3.25 * ((n * 11) % 20), 9.75 + 2.5 * ((n * 13) % 20)
        holdings.append(Holding(listing, position, price, daily_pnl=day(n), avg_cost=cost,
                                unrealized_pnl=(price - cost) * position, realized_pnl=4.0 * ((n * 3) % 20) - 30.0))
    return Desk(holdings=holdings, listings=LISTINGS + _TWENTY)


# Found while the two open items of the third review were closed (2026-12-13). None is in the register;
# each is stated as it must be and marked xfail(strict), with a control beside it.
NEW_WP_10_1 = ('NEW-WP-10-1: the `portfolio` table leaves a flat row out and numbers the rows it shows, while '
               'the map `close N` reads numbers every row, so `close N` closes the position ANOTHER row shows')
NEW_WP_10_2 = ('NEW-WP-10-2: every read of the portfolio or of the positions renumbers the rows `close N` '
               'reads, also a read that shows no numbered table (the second read of a `close`, a close itself, '
               'the card view), so a number read off the table on the screen closes another position')
NEW_WP_10_3 = ('NEW-WP-10-3: the row map keeps a row\'s TICKER, not its conId, so `close N` of a `positions` '
               'row whose ticker a second position shares closes that second position when the portfolio '
               'summary lists it alone')
NEW_WP_10_4 = ('NEW-WP-10-4: `mmr close AMD --conid <a conId that is not held>` answers "AMD: no open '
               'position — nothing to close" although AMD is open: the refusal names the ticker typed beside '
               'the conId, not the conId that found nothing')
# The same defect where the conId does find a row and the row is flat (second round of the follow-up,
# 2026-12-14): the words are again a ticker's, and an open position has that ticker.
NEW_WP_10_4_FLAT = ('NEW-WP-10-4: `mmr close BHP --conid <the conId of a FLAT row>` answers "BHP: no open position '
                    '— nothing to close" although the other BHP listing is open: the refusal names a ticker, not '
                    'the conId whose row is flat')


# Books in which one row is FLAT: a position that was closed earlier and that trader_service still reports,
# at zero. (IB lists such rows in-session - the `portfolio` table has a filter for them - and the server's own
# cache keeps one for good: BUG-23.) Each is given the zero it is reported with: 0.0, or -0.0.
A_ROW_IS_FLAT = {
    # AMD (long 11) and the call (long 2) are open; SHOP is the flat row.
    'shop': lambda flat: Desk(holdings=[
        Holding(AMD, 11, 150.0, daily_pnl=5.0), Holding(SHOP, flat, 90.0, daily_pnl=3.0),
        Holding(AMD_CALL, 2, 5.0, daily_pnl=1.0)]),
    # One ticker, two listings: BHP on the ASX is the flat row, and its New York ADR is SHORT 20.
    'asx': lambda flat: Desk(holdings=[
        Holding(BHP_ASX, flat, 45.0, daily_pnl=10.0), Holding(BHP_ADR, -20, 60.0, daily_pnl=2.0),
        Holding(AMD, 11, 150.0, daily_pnl=5.0)]),
    # The same, and the flat row is one that only the positions read still lists.
    'asx, in the positions read alone': lambda flat: Desk(holdings=[
        Holding(BHP_ASX, flat, 45.0, daily_pnl=10.0, in_summary=False), Holding(BHP_ADR, -20, 60.0, daily_pnl=2.0),
        Holding(AMD, 11, 150.0, daily_pnl=5.0)]),
    # The other way round: the ADR is the flat row, and the listing on the ASX is long 300.
    'adr': lambda flat: Desk(holdings=[
        Holding(BHP_ASX, 300, 45.0, daily_pnl=10.0), Holding(AMD, 11, 150.0, daily_pnl=5.0),
        Holding(BHP_ADR, flat, 60.0, daily_pnl=2.0)]),
}


@pytest.mark.parametrize(('reply', 'number', 'named'), [
    ('0: no open position — nothing to close', 0, True),
    ('No position for 0', 0, True),
    ('AMD: no open position — nothing to close', 0, False),
    ('conId 100003: no open position', 0, False),               # the zeros of another number
    ('-4391: no open position — nothing to close', -4391, True),
    ('-4391: no open position — nothing to close', 4391, False),    # a sign is part of the number
    ('BHP names more than one open position: conId 4036812 (AUD, 0), conId 4165466 (USD, -20).', 4165466, True),
    ('BHP names more than one open position: conId 4036812 (AUD, 0), conId 4165466 (USD, -20).', 20, False),
    ('No position for 4392.', '4392', True),                    # the full stop of a sentence is not a decimal point
    ('14391.5 shares of 43915', 4391, False),
])
def test_what_it_is_for_a_reply_to_name_a_number(reply, number, named):
    """The reading that the strict xfails about what a refusal SAYS, and
    their controls, rest on: a number is named when it stands in the reply
    as a number of its own. Too loose, an xfail would pass for the 0 in
    "100003"; too tight, a control would fail for a conId at the end of a
    sentence."""
    assert _names_the_number(reply, number) is named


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
        'close --conid 0 --yes',        # a number that is no conId, and nothing beside it
        'close --conid -4391 --yes',    # AMD's conId with a minus sign
    ])
    def test_a_close_that_names_no_open_position_sends_nothing(self, argv, capsys):
        mmr, rpc = sdk_over(_book())
        run_cli(mmr, argv.split())
        assert rpc.changes() == []
        assert json.loads(capsys.readouterr().out)['success'] is False

    # A conId that no open position carries, typed beside a ticker that one does. The book holds AMD
    # (long 11, conId 4391), SHOP (short 40, 100003) and the AMD call (700001).
    NOT_HELD_BESIDE_A_TICKER = [
        # (i) a number that is no instrument at all: one off AMD's own conId
        'close AMD --conid 4392 --yes',
        'close SHOP --conid 4392 --yes',                    # beside a SHORT: falling back to the ticker would buy
        'close AMD --conid 4392 --quantity 5 --yes',
        'close NOSUCH --conid 4392 --yes',                  # and beside a ticker nobody holds
        # (ii) a real listing that is not held
        'close AMD --conid 4036812 --yes',                  # BHP on the ASX
        'close SHOP --conid 27270915 --yes',                # Toyota
        'close SHOP --conid 4165466 --quantity 4 --yes',    # the BHP ADR
        'close amd --conid 4036812 --yes',                  # typed in lower case
        'c AMD --conid 4036812 -y',                         # the alias
        # (iii) 0 - the one number that a test for truth ("was a conId given?") tells apart from every other.
        # Read as "no conId", `close AMD --conid 0 --yes` sold the 11 AMD and every test passed (second round
        # of the follow-up, 2026-12-14). It is a conId that no position carries, like 4392.
        'close AMD --conid 0 --yes',
        'close SHOP --conid 0 --quantity 4 --yes',          # beside the short: read as "no conId" this BUYS
        'close amd --conid 0 --yes',
        'c SHOP --conid 0 -y',
        # (iv) a conId with a minus sign. The sign of a SIZE is dropped (`--quantity -40` asks for 40 shares);
        # a conId's is not: -4391 is not AMD, and it is not "no conId" either.
        'close AMD --conid -4391 --yes',
        'close AMD --conid=-4391 --yes',
        'close SHOP --conid -100003 --quantity 4 --yes',
        'close SHOP --conid -1 --yes',
        # (v) a ROW NUMBER beside the conId. Typed alone at the REPL a number is a row of the last table (after
        # `portfolio`: 1 AMD, 2 SHOP, 3 the call); beside a conId it is not, and the conId is still the name.
        # (With a conId that closes nothing replaced by the row typed beside it, `close 1 --conid 4392 --yes`
        # at the REPL closed a position and every test passed. And with `--conid 0` taken for no conId from
        # the handler's first line on, `close 2 --conid 0 --yes` there buys back the 40 SHOP.)
        'close 2 --conid 0 --yes',
        'close 1 --conid 4392 --yes',
        'close 3 --conid -4391 --quantity 1 --yes',
        'close 2 --conid 4036812 --yes',
    ]

    @pytest.mark.parametrize('repl', [False, True], ids=['one-shot', 'in the repl, after portfolio'])
    @pytest.mark.parametrize('argv', NOT_HELD_BESIDE_A_TICKER)
    def test_a_conid_no_open_position_carries_closes_nothing_whatever_ticker_is_beside_it(self, argv, repl, capsys):
        """`close AMD --conid 4036812`: AMD is held, 4036812 is not (it is BHP
        on the ASX). The conId is the name - `close AMD --conid 100003`
        closes SHOP, below - so a conId that names nothing closes nothing. It
        does not fall back to the ticker typed beside it: that is an order
        for a position the conId did not name (register G54).

        Until the third review the only unheld conIds tried at the command
        line had no ticker beside them, and a handler with that fallback
        passed every test: `close AMD --conid 4036812 --yes` sold the 11 AMD.

        What is asserted of the reply is that it is the handler's refusal
        for a name that found no position - not an order that got further
        and failed (a handler that keeps the conId and takes the size from
        the ticker's row is answered "Could not resolve conId 4392" by the
        SDK, and for a real listing places an order in an instrument that
        is not held at all)."""
        mmr, rpc = sdk_over(_book())
        if repl:
            run_cli(mmr, ['portfolio'], interactive=True)       # the SDK has read the book and cached its contracts
            capsys.readouterr()

        run_cli(mmr, argv.split(), interactive=repl)

        assert rpc.changes() == []
        reply = json.loads(capsys.readouterr().out)
        assert reply['success'] is False and 'nothing to close' in reply['message']

    def test_control_the_tickers_beside_those_conids_are_open_positions(self):
        """The test above fails for the conId, not because nothing was there
        to fall back to: each ticker, without the conId, is closed."""
        for argv, expected in (('close AMD --yes', ('SELL', 11.0, AMD.con_id)),
                               ('close SHOP --yes', ('BUY', 40.0, SHOP.con_id)),
                               ('close amd --quantity 5 --yes', ('SELL', 5.0, AMD.con_id))):
            mmr, rpc = sdk_over(_book())
            run_cli(mmr, argv.split())
            order = _order(rpc)
            assert (order['action'], order['quantity'], order.con_id) == expected

    @pytest.mark.xfail(strict=True, raises=AssertionError, reason=NEW_WP_10_4)
    @pytest.mark.parametrize('argv', ['close AMD --conid 4392 --yes', 'close AMD --conid 4036812 --yes',
                                      'close SHOP --conid 27270915 --quantity 4 --yes'])
    def test_the_refusal_names_the_conid_that_found_nothing(self, argv, capsys):
        """What the refusal SAYS. Today: "AMD: no open position — nothing to
        close" - of a ticker that is an open position of 11 shares (in the
        third case, of the SHOP short), and without the number that found
        nothing. An operator, or the loop that reads `--json`, is told that
        AMD is flat. The refusal must name the conId: that is what was looked
        up and what is not held."""
        mmr, rpc = sdk_over(_book())

        run_cli(mmr, argv.split())

        assert rpc.changes() == []
        message = json.loads(capsys.readouterr().out)['message']
        # the refusal for a name that found no position (not an order that failed further on), about the conId
        assert 'nothing to close' in message and argv.split()[3] in message, message

    @pytest.mark.parametrize('argv', ['close --conid 4392 --yes', 'close --conid 4036812 --yes'])
    def test_control_without_a_ticker_beside_it_the_refusal_does_name_the_conid(self, argv, capsys):
        """The xfail above fails for the ticker that is typed beside the
        conId, not for the lookup: alone, the conId is what the reply names."""
        mmr, rpc = sdk_over(_book())
        run_cli(mmr, argv.split())
        assert rpc.changes() == []
        message = json.loads(capsys.readouterr().out)['message']
        assert argv.split()[2] in message and 'nothing to close' in message

    @pytest.mark.xfail(strict=True, raises=AssertionError, reason=NEW_WP_10_4)
    @pytest.mark.parametrize('argv', ['close AMD --conid 0 --yes', 'close SHOP --conid 0 --quantity 4 --yes',
                                      'close AMD --conid -4391 --yes'])
    def test_the_refusal_names_the_number_that_is_no_conid(self, argv, capsys):
        """The same defect for the two numbers of cases (iii) and (iv) above.
        Today: "AMD: no open position — nothing to close" for `close AMD
        --conid 0` and for `close AMD --conid -4391`, of a ticker that is
        long 11 (and "SHOP: ..." of the short). (That nothing is SENT for
        these commands is the test above; here only what is said is read.)"""
        mmr, _ = sdk_over(_book())

        run_cli(mmr, argv.split())

        message = json.loads(capsys.readouterr().out)['message']
        assert 'nothing to close' in message and _names_the_number(message, argv.split()[3]), message

    @pytest.mark.parametrize('argv', ['close --conid 0 --yes', 'close --conid -4391 --yes'])
    def test_control_alone_the_number_that_is_no_conid_is_what_the_refusal_names(self, argv, capsys):
        """... and that xfail, too, fails for the ticker typed beside the
        number: alone, the number is named."""
        mmr, rpc = sdk_over(_book())
        run_cli(mmr, argv.split())
        assert rpc.changes() == []
        message = json.loads(capsys.readouterr().out)['message']
        assert 'nothing to close' in message and _names_the_number(message, argv.split()[2]), message

    @pytest.mark.parametrize('flat', [0.0, -0.0])
    def test_a_flat_position_is_not_closed(self, flat, capsys):
        desk = _book()
        desk.holdings[0].position = flat
        mmr, rpc = sdk_over(desk)
        run_cli(mmr, 'close AMD --quantity 5 --yes'.split())
        assert rpc.changes() == []
        assert 'nothing to close' in json.loads(capsys.readouterr().out)['message']

    # The conId of a FLAT row, typed beside the ticker of a position that is open - or beside nothing, where
    # the row's own ticker is also that of a position that is open. (book of ``A_ROW_IS_FLAT``, what is typed)
    THE_CONID_OF_A_FLAT_ROW = [
        # SHOP is flat (conId 100003); AMD is long 11.
        ('shop', 'close AMD --conid 100003 --yes'),
        ('shop', 'close amd --conid 100003 --quantity 5 --yes'),
        ('shop', 'c AMD --conid 100003 -y'),
        ('shop', 'close NOSUCH --conid 100003 --yes'),
        ('shop', 'close SHOP --conid 100003 --yes'),            # beside its own ticker
        ('shop', 'close --conid 100003 --yes'),                 # and beside none
        # BHP on the ASX is flat (conId 4036812); the New York ADR, also "BHP", is short 20; AMD is long 11.
        ('asx', 'close BHP --conid 4036812 --yes'),             # the ticker is right - and it is the ADR's too
        ('asx', 'close bhp --conid 4036812 --quantity 7 --yes'),
        ('asx', 'close --conid 4036812 --yes'),                 # no ticker typed: the ROW's ticker is the ADR's
        ('asx', 'close AMD --conid 4036812 --yes'),
        ('asx, in the positions read alone', 'close BHP --conid 4036812 --yes'),
        ('asx, in the positions read alone', 'close bhp --conid 4036812 --quantity 7 --yes'),
        ('asx, in the positions read alone', 'close --conid 4036812 --yes'),
        ('asx, in the positions read alone', 'close AMD --conid 4036812 --yes'),
        # The ADR is flat (conId 4165466); BHP on the ASX is long 300.
        ('adr', 'close BHP --conid 4165466 --yes'),
        ('adr', 'close --conid 4165466 --quantity 25 --yes'),
        # A ROW NUMBER beside the conId of the flat row: no more a second name than a ticker is. (After
        # `portfolio` the numbers the row map has are 1 AMD, 2 SHOP, 3 the call - and 1 the flat ASX listing,
        # 2 AMD, 3 the ADR.)
        ('shop', 'close 1 --conid 100003 --yes'),
        ('shop', 'close 3 --conid 100003 --quantity 1 --yes'),
        ('asx', 'close 2 --conid 4036812 --yes'),
        ('asx', 'close 3 --conid 4036812 --yes'),
    ]

    @pytest.mark.parametrize('repl', [False, True], ids=['one-shot', 'in the repl, after portfolio'])
    @pytest.mark.parametrize('flat', [0.0, -0.0])
    @pytest.mark.parametrize(('book', 'argv'), THE_CONID_OF_A_FLAT_ROW)
    def test_the_conid_of_a_flat_row_closes_nothing_whatever_ticker_is_beside_it(self, book, argv, flat, repl, capsys):
        """`close AMD --conid 100003`, and 100003 is SHOP, which was closed
        earlier: the row is still reported, at zero. The conId is the name,
        and what it names is no open position, so nothing is closed - not
        the AMD typed beside it, and not, for `close --conid 4036812`, the
        other listing that shares the flat row's ticker.

        "A conId that no open position carries" was tried, until the second
        round of the follow-up, only with conIds that are not in the book at
        all. A handler that took the open row of the ticker whenever the row
        its conId found was flat passed every test: `close AMD --conid
        100003 --yes` sold the 11 AMD, and `close BHP --conid 4036812 --yes`
        bought 20 of the ADR. (Over all books: the spec, statement 4.)"""
        mmr, rpc = sdk_over(A_ROW_IS_FLAT[book](flat))
        if repl:
            run_cli(mmr, ['portfolio'], interactive=True)       # the SDK has read the book and cached its contracts
            capsys.readouterr()

        run_cli(mmr, argv.split(), interactive=repl)

        assert rpc.changes() == [], [(call.method, call.con_id, call.arguments.get('action')) for call in rpc.changes()]
        reply = json.loads(capsys.readouterr().out)
        assert reply['success'] is False and 'nothing to close' in reply['message']

    @pytest.mark.parametrize(('book', 'argv', 'expected'), [
        ('shop', 'close AMD --yes', ('SELL', 11.0, AMD.con_id)),
        ('shop', 'close amd --quantity 5 --yes', ('SELL', 5.0, AMD.con_id)),
        ('asx', 'close --conid 4165466 --yes', ('BUY', 20.0, BHP_ADR.con_id)),
        ('asx', 'close AMD --yes', ('SELL', 11.0, AMD.con_id)),
        ('asx, in the positions read alone', 'close BHP --conid 4165466 --quantity 7 --yes',
         ('BUY', 7.0, BHP_ADR.con_id)),
        ('asx, in the positions read alone', 'close AMD --quantity 5 --yes', ('SELL', 5.0, AMD.con_id)),
        ('adr', 'close --conid 4036812 --quantity 25 --yes', ('SELL', 25.0, BHP_ASX.con_id)),
    ])
    def test_control_the_positions_beside_those_flat_rows_are_open(self, book, argv, expected):
        """The test above fails for the flat row, not because nothing was
        there to close in its place: named for themselves, the positions
        beside it are closed."""
        mmr, rpc = sdk_over(A_ROW_IS_FLAT[book](0.0))
        run_cli(mmr, argv.split())
        order = _order(rpc)
        assert (order['action'], order['quantity'], order.con_id) == expected

    @pytest.mark.parametrize('flat', [0.0, -0.0])
    @pytest.mark.parametrize('book', ['asx', 'adr'])
    @pytest.mark.parametrize('argv', ['close BHP --yes', 'close bhp --quantity 5 --yes'])
    def test_today_a_flat_listing_in_the_summary_still_makes_its_ticker_two_listings(self, argv, book, flat, capsys):
        """Why the control above closes the open BHP listing by its conId.
        Typed as `close BHP`, the bare ticker finds two rows in the portfolio
        summary - the flat one and the open one - and is refused as two
        listings are: nothing is sent, and both conIds are named, so that
        the operator can pass one. Recorded for the owner and pinned as it
        stands. Whether a ticker that names ONE open position and one flat
        row should be closed is not decided anywhere, and the refusal is the
        side that sends nothing; a flat row can also be a stale one (BUG-23),
        which is a reason not to wave it through."""
        mmr, rpc = sdk_over(A_ROW_IS_FLAT[book](flat))

        run_cli(mmr, argv.split())

        assert rpc.changes() == []
        reply = json.loads(capsys.readouterr().out)
        assert reply['success'] is False
        assert all(_names_the_number(reply['message'], listing.con_id) for listing in (BHP_ASX, BHP_ADR)), (
            reply['message'])

    @pytest.mark.xfail(strict=True, raises=AssertionError, reason=NEW_WP_10_4_FLAT)
    @pytest.mark.parametrize(('book', 'argv'), [
        ('asx', 'close BHP --conid 4036812 --yes'),
        ('asx', 'close --conid 4036812 --yes'),
        ('asx', 'close AMD --conid 4036812 --yes'),
        ('asx, in the positions read alone', 'close BHP --conid 4036812 --yes'),
        ('adr', 'close BHP --conid 4165466 --yes'),
    ])
    def test_the_refusal_names_the_conid_whose_row_is_flat(self, book, argv, capsys):
        """What the refusal SAYS when the flat row's ticker is also that of a
        position that is open. Today: "BHP: no open position — nothing to
        close" - while BHP, the other listing, is open (short 20 of the ADR;
        in the last case long 300 on the ASX). An operator, or the loop that
        reads `--json`, is told that BHP is flat. What was looked up, and
        what is flat, is the conId: the refusal must name it. (That nothing
        is SENT is the test above; here only what is said is read.)"""
        mmr, _ = sdk_over(A_ROW_IS_FLAT[book](0.0))

        run_cli(mmr, argv.split())

        message = json.loads(capsys.readouterr().out)['message']
        con_id = argv.split()[argv.split().index('--conid') + 1]
        assert 'nothing to close' in message and _names_the_number(message, con_id), message

    @pytest.mark.parametrize('argv', ['close AMD --conid 100003 --yes', 'close --conid 100003 --yes',
                                      'close SHOP --conid 100003 --quantity 4 --yes'])
    def test_control_a_flat_row_whose_ticker_no_open_position_shares_is_named_by_it(self, argv, capsys):
        """The xfail above fails for the ticker the flat row SHARES with an
        open position, not for a flat row as such: SHOP's row is flat, no
        other position is called SHOP, and "SHOP: no open position" is true
        - also beside `AMD`, which the reply does not mention. (Its conId
        would name the row as well; either is what was found flat.)"""
        mmr, rpc = sdk_over(A_ROW_IS_FLAT['shop'](0.0))
        run_cli(mmr, argv.split())
        assert rpc.changes() == []
        message = json.loads(capsys.readouterr().out)['message']
        assert 'nothing to close' in message and 'AMD' not in message
        assert 'SHOP' in message or _names_the_number(message, SHOP.con_id), message

    def test_a_row_number_closes_that_row_inside_the_repl(self):
        mmr, rpc = sdk_over(_book())
        mmr.portfolio()                                     # the table the operator is looking at
        row = next(number for number, symbol in mmr._position_map.items() if symbol == 'SHOP')
        run_cli(mmr, ['close', str(row), '--yes'], interactive=True)
        order = _order(rpc)
        assert (order['action'], order['quantity'], order.con_id) == ('BUY', 40.0, SHOP.con_id)

    def test_today_a_conid_decides_even_against_the_ticker_typed_beside_it(self, capsys):
        """`close AMD --conid 100003`, and 100003 is SHOP. The row is looked up
        by the conId and the ticker is not compared with it: the SHOP short is
        closed, and the reply says SHOP. Recorded for the owner - whether a
        ticker that contradicts the conId beside it should be a refusal is
        not decided anywhere - and pinned as it stands, so that a change is
        made on purpose."""
        mmr, rpc = sdk_over(_book())

        run_cli(mmr, 'close AMD --conid 100003 --yes'.split())

        order = _order(rpc)
        assert (order['action'], order['quantity'], order.con_id) == ('BUY', 40.0, SHOP.con_id)
        assert json.loads(capsys.readouterr().out)['symbol'] == 'SHOP'

    @pytest.mark.parametrize('row', ['4', '9', '0'])
    def test_a_row_number_the_table_does_not_have_closes_nothing(self, row, capsys):
        mmr, rpc = sdk_over(_book())
        run_cli(mmr, ['portfolio'], interactive=True)       # three rows
        capsys.readouterr()

        run_cli(mmr, ['close', row, '--yes'], interactive=True)

        assert rpc.changes() == []
        reply = json.loads(capsys.readouterr().out)
        assert reply['success'] is False and f'Row #{row} not found' in reply['message']

    @pytest.mark.parametrize('reported', list(itertools.permutations(range(3))), ids=lambda order: (
        'reported ' + ', '.join(('AMD', 'SHOP', 'the call')[at] for at in order)))
    def test_a_row_number_is_the_row_of_the_table_that_was_shown(self, reported, capsys):
        """The operator reads a number off the `portfolio` table and types
        `close N`. The table and the map `close N` looks the number up in are
        numbered in two places; here every row of the table is closed by its
        number and must be the position that row shows.

        In whichever order trader_service reports the three positions: all six
        are tried. The table is ordered by the day's P&L, not by arrival, and
        so must the numbers be. With the book reported in the table's own
        order and in no other - as it was here until the third review - a row
        map numbered in order of ARRIVAL passed this test and every other one:
        reported SHOP, the call, AMD, `close 1` sent BUY 40 SHOP where row 1
        shows AMD. (Over all books and both tables: the spec, statement 5.)"""
        def book():
            desk = _book()
            desk.holdings = [desk.holdings[at] for at in reported]      # the order they are reported in
            return desk

        mmr, _ = sdk_over(book())
        run_cli(mmr, ['portfolio', '--table'], interactive=True)
        shown = {row['#']: row for row in json.loads(capsys.readouterr().out)['data']}
        assert [shown[n]['conId'] for n in sorted(shown)] == [AMD.con_id, SHOP.con_id, AMD_CALL.con_id]

        for number, row in shown.items():
            mmr, rpc = sdk_over(book())
            run_cli(mmr, ['portfolio', '--table'], interactive=True)
            run_cli(mmr, ['close', str(number), '--yes'], interactive=True)
            order = _order(rpc)
            assert (order.con_id, order['quantity']) == (row['conId'], abs(row['position'])), f'close {number}'
            assert order['action'] == ('SELL' if row['position'] > 0 else 'BUY')

    # Books whose rows the table's own sort key does NOT put in an order: several rows share it, or have none.
    # Three positions each, written in one order and reported, below, in all six.
    #
    # The `portfolio` table is ordered by the day's P&L. For a position its P&L feed has not answered for
    # trader_service reports NaN - for the whole book, after a connect - and 0.0 for one that has not moved.
    # The `positions` table is ordered by currency: every row of a one-currency account shares the key.
    # Nothing else is the same for two rows of a book (``_held``): the size, the price, the cost, the value, the
    # return, the unrealized and the realized P&L are each position's own.
    THE_SORT_KEY_DOES_NOT_DECIDE = {
        'one P&L for all three': lambda: [_held(SHOP, -40, 0.0), _held(AMD, 11, 0.0), _held(AMD_CALL, 2, 0.0)],
        'no P&L known yet': lambda: [_held(SHOP, -40, NAN), _held(AMD, 11, NAN), _held(AMD_CALL, 2, NAN)],
        'two share a P&L and the third made more': lambda: [
            _held(SHOP, -40, 3.0), _held(AMD, 11, 3.0), _held(AMD_CALL, 2, 5.0)],
        'one P&L not known, one a loss': lambda: [_held(AMD, 11, 5.0), _held(SHOP, -40, -2.0), _held(TOYOTA, 300, NAN)],
        'two P&Ls not known, the third nothing': lambda: [
            _held(TOYOTA, 300, NAN), _held(SHOP, -40, NAN), _held(AMD, 11, 0.0)],
        'nothing, and minus nothing': lambda: [_held(SHOP, -40, -0.0), _held(AMD, 11, 0.0), _held(AMD_CALL, 2, -0.0)],
        'every position in one currency': lambda: [
            _held(AMD_CALL, 2, 1.0), _held(BHP_ADR, -20, 2.0), _held(AMD, 11, 5.0)],
        'two of the three in one currency': lambda: [
            _held(BHP_ADR, -20, 2.0), _held(AMD, 11, 5.0), _held(SHOP, -40, 3.0)],
    }
    IN_EVERY_ORDER = pytest.mark.parametrize('reported', list(itertools.permutations(range(3))), ids=lambda order: (
        'reported ' + ', '.join(('first', 'second', 'third')[at] for at in order)))

    @pytest.mark.parametrize('table', ['portfolio --table', 'positions'])
    @IN_EVERY_ORDER
    @pytest.mark.parametrize('book', sorted(THE_SORT_KEY_DOES_NOT_DECIDE))
    def test_a_row_number_is_the_row_shown_where_the_sort_key_does_not_decide(self, book, reported, table, capsys):
        """The test above with the one thing its book did not have: rows the
        table's sort key does not tell apart. Its three P&Ls are 5.0, 3.0 and
        1.0, so "numbered in the table's order" and "ranked by the day's P&L"
        are one and the same there - and a row map ranked by the day's P&L
        THROUGH A SORT OF ITS OWN passed it, and every other test: ties
        broken by ticker where the table keeps them as they were reported, or
        a P&L that is not known counted as zero where the table puts it last
        (second round of the follow-up, 2026-12-14). With SHOP, AMD and the
        call reported in that order and one P&L for all three - which is the
        whole book until the P&L feed answers - the table read 1: SHOP,
        2: AMD, 3: the call, and `close 1` sold the 11 AMD.

        Each book is reported in all six orders and shown as both tables.
        Whatever order a table gives rows it cannot tell apart, the row map
        gives the same: every number closes the row it is beside. Nothing
        but the order of ARRIVAL distinguishes the six, so a map ordered by
        anything a row carries - ticker, conId, size, value - is wrong in
        at least one of them."""
        def desk():
            holdings = self.THE_SORT_KEY_DOES_NOT_DECIDE[book]()
            return Desk(holdings=[holdings[at] for at in reported])     # the order they are reported in

        mmr, _ = sdk_over(desk())
        run_cli(mmr, table.split(), interactive=True)
        shown = {row['#']: row for row in json.loads(capsys.readouterr().out)['data']}
        assert sorted(shown) == [1, 2, 3]
        assert sorted(row['conId'] for row in shown.values()) == sorted(h.listing.con_id for h in desk().holdings)

        for number, row in shown.items():
            mmr, rpc = sdk_over(desk())
            run_cli(mmr, table.split(), interactive=True)
            run_cli(mmr, ['close', str(number), '--yes'], interactive=True)
            order = _order(rpc)
            assert (order.con_id, order['quantity']) == (row['conId'], abs(row['position'])), (
                f'close {number} after `{table}`')
            assert order['action'] == ('SELL' if row['position'] > 0 else 'BUY')

    @pytest.mark.parametrize('table', ['portfolio --table', 'positions'])
    @IN_EVERY_ORDER
    @pytest.mark.parametrize('book', sorted(THE_SORT_KEY_DOES_NOT_DECIDE))
    def test_today_rows_a_sort_key_does_not_tell_apart_are_shown_as_they_were_reported(
            self, book, reported, table, capsys):
        """What makes those books a test: the order the two tables give such
        rows TODAY, in a book of this size. The `portfolio` table: best day
        first, a P&L that is not known last, and rows with the same P&L (or
        with none) in the order trader_service reported them. The
        `positions` table: by currency, rows of one currency as reported.
        So a book reported SHOP, AMD, the call with one P&L is shown in that
        order - not the order of the tickers, of the conIds or of the sizes
        - and in another order when IB reports it in another. No document
        says so and no rule depends on it (the rule is the test above,
        whatever the order is): recorded, and pinned as it stands, so that a
        table that comes to order such rows its own way is a change made on
        purpose.

        "As reported" is a property of pandas' default sort on few rows: it
        holds up to sixteen. A bigger book's rows with one P&L are shown in
        an order of the sort's own, which is not pinned (it is the
        machine's) - the book of twenty below."""
        holdings = self.THE_SORT_KEY_DOES_NOT_DECIDE[book]()
        holdings = [holdings[at] for at in reported]
        if table == 'positions':
            expected = sorted(holdings, key=lambda holding: holding.listing.currency)
        else:
            known = [holding for holding in holdings if not math.isnan(holding.daily_pnl)]
            expected = (sorted(known, key=lambda holding: -holding.daily_pnl)
                        + [holding for holding in holdings if math.isnan(holding.daily_pnl)])
        mmr, _ = sdk_over(Desk(holdings=holdings))

        run_cli(mmr, table.split(), interactive=True)

        shown = {row['#']: row for row in json.loads(capsys.readouterr().out)['data']}
        assert [shown[n]['conId'] for n in sorted(shown)] == [holding.listing.con_id for holding in expected]

    # What the server reports before its P&L feed has answered: (which positions it has answered for, with what).
    # None is an answer without a figure: ib_async 3 leaves a P&L that IBKR has not computed unset.
    THE_PNL_FEED_HAS_ANSWERED_FOR = {
        'none of them': {},
        'SHOP alone, a loss': {SHOP.con_id: -2.0},
        'SHOP and Toyota, the same loss': {SHOP.con_id: -2.0, TOYOTA.con_id: -2.0},
        'AMD alone, without a figure': {AMD.con_id: None},
        'all three, nothing has moved': {SHOP.con_id: 0.0, AMD.con_id: 0.0, TOYOTA.con_id: 0.0},
    }

    @pytest.mark.parametrize('answered', sorted(THE_PNL_FEED_HAS_ANSWERED_FOR))
    def test_a_row_number_is_the_row_shown_before_the_pnl_feed_has_answered(self, answered, capsys):
        """Where a P&L that is not known comes from, and that the books above
        are not a fixture's invention: through the server's own portfolio
        read. ``Trader._get_portfolio_summary_sync`` takes the day's P&L of
        each position from the cache its per-position P&L subscriptions
        fill, and reports NaN for a position that is not in it yet. After a
        connect that is every position; then they come in one by one.

        IB lists SHOP (short 40), AMD (long 11) and Toyota (long 300), in
        that order - not the order of their tickers or of their conIds.
        Whatever the feed has answered for so far, every number on the table
        closes the row it is beside."""
        from types import SimpleNamespace
        from ib_async.objects import PnLSingle, PortfolioItem
        from trader.common.dataclass_cache import DataClassCache
        from trader.trading.trading_runtime import Trader
        figures = self.THE_PNL_FEED_HAS_ANSWERED_FOR[answered]
        book = [_held(SHOP, -40, NAN), _held(AMD, 11, NAN), _held(TOYOTA, 300, NAN)]   # no column the same for two
        items = [PortfolioItem(contract=held.listing.held_contract(), position=held.position, marketPrice=held.price,
                               marketValue=held.market_value, averageCost=held.cost, unrealizedPNL=held.unrealized_pnl,
                               realizedPNL=held.realized_pnl, account=ACCOUNT) for held in book]
        server = object.__new__(Trader)
        server.ib_account = ACCOUNT
        server.pnl = DataClassCache[PnLSingle](lambda pnl: str((pnl.account, pnl.conId)))   # as Trader.__init__ does
        for con_id, figure in figures.items():                  # what IB's pnlSingle stream has delivered so far
            server.pnl.update(PnLSingle(account=ACCOUNT, modelCode='', conId=con_id, dailyPnL=figure))
        server.portfolio = SimpleNamespace(portfolio_items=[], get_portfolio_items=lambda: [])
        server.client = SimpleNamespace(ib=SimpleNamespace(portfolio=lambda account=None: list(items)))
        desk = Desk()
        desk.get_portfolio_summary = server._get_portfolio_summary_sync

        mmr, _ = sdk_over(desk)
        run_cli(mmr, ['portfolio', '--table'], interactive=True)
        shown = {row['#']: row for row in json.loads(capsys.readouterr().out)['data']}
        # The server reported a figure for exactly the positions that have one, and "not known" for the rest.
        assert {row['conId']: row['dailyPNL'] for row in shown.values()} == {
            listing.con_id: figures.get(listing.con_id) for listing in (SHOP, AMD, TOYOTA)}

        for number, row in shown.items():
            mmr, rpc = sdk_over(desk)
            run_cli(mmr, ['portfolio', '--table'], interactive=True)
            run_cli(mmr, ['close', str(number), '--yes'], interactive=True)
            order = _order(rpc)
            assert (order.con_id, order['quantity']) == (row['conId'], abs(row['position'])), f'close {number}'
            assert order['action'] == ('SELL' if row['position'] > 0 else 'BUY')

    # The day's P&L of the n-th of twenty positions, where it tells little.
    TWENTY_SHARE_THE_SORT_KEY = {
        'one P&L for all twenty': lambda n: 0.0,
        'two figures, ten positions each': lambda n: 4.0 if n % 2 else -2.5,
        'known for every other one': lambda n: NAN if n % 2 else 0.0,
        'none known yet': lambda n: NAN,
    }

    @pytest.mark.parametrize('table', ['portfolio --table', 'positions'])
    @pytest.mark.parametrize('day', sorted(TWENTY_SHARE_THE_SORT_KEY))
    def test_a_row_number_is_the_row_shown_in_a_book_of_twenty_whose_rows_share_the_sort_key(
            self, day, table, capsys):
        """The books above have three rows, and three rows hide one more way
        for the table and the row map to part. pandas' default sort keeps
        rows it cannot tell apart in their order only up to sixteen of them.
        Twenty positions with one P&L are SHOWN in an order of the sort's
        own (where this was written: the first two as reported, the next
        seventeen backwards, the twentieth last) - which a row map ranked by
        another sort of the same rows, a stable one say, does not come to,
        although for any book of sixteen it does.

        Every number closes the row it is beside, whatever that order is on
        the machine this runs on. Twenty rows are also the first to have
        numbers of two digits."""
        def desk():
            return _twenty_positions(self.TWENTY_SHARE_THE_SORT_KEY[day])

        mmr, _ = sdk_over(desk())
        run_cli(mmr, table.split(), interactive=True)
        shown = {row['#']: row for row in json.loads(capsys.readouterr().out)['data']}
        assert sorted(shown) == list(range(1, 21))
        assert sorted(row['conId'] for row in shown.values()) == sorted(listing.con_id for listing in _TWENTY)

        for number, row in shown.items():
            mmr, rpc = sdk_over(desk())
            run_cli(mmr, table.split(), interactive=True)
            run_cli(mmr, ['close', str(number), '--yes'], interactive=True)
            order = _order(rpc)
            assert (order.con_id, order['quantity']) == (row['conId'], abs(row['position'])), (
                f'close {number} after `{table}`')
            assert order['action'] == ('SELL' if row['position'] > 0 else 'BUY')

    @pytest.mark.parametrize('table', ['portfolio --table', 'positions'])
    def test_the_number_typed_is_the_number_on_the_screen(self, table, capsys):
        """The same, read as a person at the REPL reads it: off the table as it
        is DRAWN, in text, not off the JSON a program would get. The two can
        be numbered apart - the card view of the same portfolio is drawn in
        ticker order, where the table and the row map are in P&L order - and
        the tests above would not see a table that is.

        The book is reported AMD, SHOP, the call: neither table's own order.
        The `portfolio` table is by the day's P&L (the call, AMD, SHOP) and
        the `positions` table by currency (SHOP, then the two in dollars).
        Nor is any other column of the portfolio table in the day's order,
        up or down - conId, ticker, size, price, value, unrealized and
        realized P&L each put the three rows differently - so numbers taken
        from a table sorted by the wrong column do not pass for these."""
        def book():
            return Desk(holdings=[
                Holding(AMD, 11, 150.0, daily_pnl=3.0, unrealized_pnl=640.0, realized_pnl=-15.0),
                Holding(SHOP, -40, 90.0, daily_pnl=1.0, unrealized_pnl=-200.0, realized_pnl=75.0),
                Holding(AMD_CALL, 2, 5.0, daily_pnl=5.0, unrealized_pnl=120.0, realized_pnl=30.0)])
        in_its_own_order = {'portfolio --table': [AMD_CALL.con_id, AMD.con_id, SHOP.con_id],
                            'positions': [SHOP.con_id, AMD.con_id, AMD_CALL.con_id]}

        with a_wide_screen():
            mmr, _ = sdk_over(book())
            run_cli(mmr, table.split(), json_mode=False, interactive=True)
            drawn = rows_on_the_screen(capsys.readouterr().out)
            assert [row['#'] for row in drawn] == ['1', '2', '3']
            assert [int(row['conId']) for row in drawn] == in_its_own_order[table]

            for row in drawn:
                mmr, rpc = sdk_over(book())
                run_cli(mmr, table.split(), json_mode=False, interactive=True)
                run_cli(mmr, ['close', row['#'], '--yes'], json_mode=False, interactive=True)
                order = _order(rpc)
                assert order.con_id == int(row['conId']), f'close {row["#"]} after `{table}`'
                assert order['action'] == ('BUY' if row['position'].startswith('-') else 'SELL')

    @pytest.mark.parametrize('table', ['portfolio --table', 'positions'])
    @IN_EVERY_ORDER
    @pytest.mark.parametrize('book', sorted(THE_SORT_KEY_DOES_NOT_DECIDE))
    def test_the_number_typed_is_the_number_on_the_screen_where_the_sort_key_does_not_decide(
            self, book, reported, table, capsys):
        """The books whose rows the sort key does not tell apart, read as a
        person reads them: off the table as it is DRAWN. The table drawn for
        a person and the JSON a program gets are printed by two branches of
        one function; a table that was put in ticker order for the eye
        alone, among rows with one P&L, would pass the test that reads the
        JSON and send a person's `close 1` to another row. (A P&L that is
        not known is drawn as a dash.)"""
        def desk():
            holdings = self.THE_SORT_KEY_DOES_NOT_DECIDE[book]()
            return Desk(holdings=[holdings[at] for at in reported])

        with a_wide_screen():
            mmr, _ = sdk_over(desk())
            run_cli(mmr, table.split(), json_mode=False, interactive=True)
            drawn = rows_on_the_screen(capsys.readouterr().out)
            assert [row['#'] for row in drawn] == ['1', '2', '3']
            assert sorted(int(row['conId']) for row in drawn) == sorted(h.listing.con_id for h in desk().holdings)

            for row in drawn:
                mmr, rpc = sdk_over(desk())
                run_cli(mmr, table.split(), json_mode=False, interactive=True)
                run_cli(mmr, ['close', row['#'], '--yes'], json_mode=False, interactive=True)
                order = _order(rpc)
                assert order.con_id == int(row['conId']), f'close {row["#"]} after `{table}`'
                assert order['action'] == ('BUY' if row['position'].startswith('-') else 'SELL')

    @pytest.mark.parametrize('table', ['portfolio --table', 'positions'])
    @pytest.mark.parametrize('day', ['one P&L for all twenty', 'two figures, ten positions each'])
    def test_the_number_typed_is_the_number_on_the_screen_in_a_book_of_twenty(self, day, table, capsys):
        """The twenty positions, read off the table as it is drawn - which,
        being taller than the screen, is drawn through the pager."""
        def desk():
            return _twenty_positions(self.TWENTY_SHARE_THE_SORT_KEY[day])

        with a_wide_screen():
            mmr, _ = sdk_over(desk())
            run_cli(mmr, table.split(), json_mode=False, interactive=True)
            drawn = rows_on_the_screen(capsys.readouterr().out)
            assert [row['#'] for row in drawn] == [str(number) for number in range(1, 21)]
            assert sorted(int(row['conId']) for row in drawn) == sorted(listing.con_id for listing in _TWENTY)

            for row in drawn:
                mmr, rpc = sdk_over(desk())
                run_cli(mmr, table.split(), json_mode=False, interactive=True)
                run_cli(mmr, ['close', row['#'], '--yes'], json_mode=False, interactive=True)
                order = _order(rpc)
                assert order.con_id == int(row['conId']), f'close {row["#"]} after `{table}`'
                assert order['action'] == ('BUY' if row['position'].startswith('-') else 'SELL')

    def test_the_reply_says_what_was_closed(self, capsys):
        mmr, rpc = sdk_over(_book())
        run_cli(mmr, 'close SHOP --quantity 50 --yes'.split())
        reply = json.loads(capsys.readouterr().out)
        assert reply['success'] is True and reply['symbol'] == 'SHOP' and reply['quantity'] == 40.0
        assert _order(rpc)['quantity'] == 40.0
        assert reply['order_id'] == 9001                    # the receipt of the order that was sent

    @pytest.mark.parametrize(('symbol', 'held', 'action', 'listing'), [
        ('SHOP', -40.0, 'BUY', SHOP),
        (AMD_CALL.local_symbol, 2.0, 'SELL', AMD_CALL),
        ('AMD', 11.0, 'SELL', AMD),
    ], ids=['the short', 'the option', 'the long'])
    def test_the_sdk_handed_a_size_and_no_conid_closes_the_position_the_ticker_names(
            self, symbol, held, action, listing):
        """A caller that has read the portfolio and passes a row's size on
        without its conId (`close` and `close-all` do when a row carries none).
        The contract is then the one the SDK has under that ticker - not the
        first one it happens to hold: with that slip every test passed, none
        had ever found a contract there (review round 2). AMD is the first
        position of this book, so the other two are what tell."""
        mmr, rpc = sdk_over(_book())
        mmr.portfolio()

        assert mmr.close_position(symbol, _pos_size=held).is_success()

        order = _order(rpc)
        assert (order['action'], order['quantity'], order.con_id) == (action, abs(held), listing.con_id)

    def test_the_same_without_a_portfolio_read_is_resolved_by_the_ticker(self):
        mmr, rpc = sdk_over(_book())

        assert mmr.close_position('SHOP', quantity=15, _pos_size=-40.0).is_success()

        assert rpc.sent('get_portfolio_summary') == []
        order = _order(rpc)
        assert (order['action'], order['quantity'], order.con_id) == ('BUY', 15, SHOP.con_id)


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

    Three wrong implementations of the size passed every test before this class
    (a requested 0 closing the whole position through the SDK; `--quantity 0`
    passed on as zero; a NaN clamped to the position). Which answer is MEANT was
    the owner's decision (register, decision 13). It was taken for zero on
    2026-12-28: `--quantity 0` closed the WHOLE position, and is refused now. The
    others are pinned as they stand:

        asked for    MMR.close_position(quantity=)     mmr close --quantity
        0            an order for 0 shares             refused, nothing is sent
        NaN          an order for NaN shares           an order for NaN shares
        infinity     the whole position                the whole position

    The server refuses a quantity of zero or NaN before the broker sees it
    (``TestTheTypedOrderIsTheBrokerOrder``), so none of the odd cells but
    infinity places an order. A change to any cell fails here and has to be made on purpose.
    """

    @pytest.mark.parametrize('zero', [0, 0.0, -0.0])
    @pytest.mark.parametrize(('symbol', 'action'), [('AMD', 'SELL'), ('SHOP', 'BUY')])
    def test_the_sdk_sends_zero_as_an_order_for_zero(self, symbol, action, zero):
        mmr, rpc = sdk_over(_book())

        mmr.close_position(symbol, quantity=zero)

        order = _order(rpc)
        assert (order['action'], order['quantity']) == (action, 0)

    @pytest.mark.parametrize('typed', ['0', '0.0', '-0'])
    @pytest.mark.parametrize('named', [['AMD'], ['SHOP'], ['--conid', str(AMD.con_id)]], ids=' '.join)
    def test_the_command_line_refuses_zero_and_asks_nothing_of_the_trader(self, named, typed, capsys):
        """It was the same as no `--quantity` at all: on 2026-12-28 it sold the six Ford shares that were left."""
        mmr, rpc = sdk_over(_book())

        run_cli(mmr, ['close', *named, '--quantity', typed, '--yes'])

        assert rpc.changes() == []
        reply = json.loads(capsys.readouterr().out)
        assert reply['success'] is False and 'closes nothing, and nothing was sent' in reply['message']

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

    @pytest.mark.parametrize('route', ['sdk', 'command line'])
    def test_an_executor_that_does_not_take_the_close_stops_it_there(self, route, capsys):
        """The strategy's executor refuses. Its 4 shares stay where they are,
        with their stop - and the direct order is not sent either: for the
        whole 11 it would sell the strategy's shares from under it, and for 7
        the operator would not know the position is still open. The reply is
        a failure that names the strategy. (An SDK that ignored the refusal
        and sent the order passed every test of this package; one older test
        caught it, against a mock.)"""
        desk = self._desk(4)
        desk.close_strategy_holding = lambda strategy, conid, reason='': SuccessFail.fail(
            error='executor is paused')
        mmr, rpc = sdk_over(desk)

        if route == 'sdk':
            result = mmr.close_position('AMD')
            assert not result.is_success()
            message = result.error
        else:
            run_cli(mmr, 'close AMD --yes'.split())
            reply = json.loads(capsys.readouterr().out)
            assert reply['success'] is False
            message = reply['message']

        assert 'orb_amd' in message and 'executor is paused' in message
        assert [call.method for call in rpc.changes()] == ['close_strategy_holding']

    def test_an_executor_whose_answer_is_lost_stops_it_too(self):
        desk = self._desk(4)

        def lost(strategy, conid, reason=''):
            raise TimeoutError('close_strategy_holding timed out')
        desk.close_strategy_holding = lost
        mmr, rpc = sdk_over(desk)

        with pytest.raises(TimeoutError):
            mmr.close_position('AMD')

        assert rpc.orders() == []

    def test_a_strategy_service_that_cannot_be_asked_does_not_hold_the_close_back(self):
        """Not knowing who holds the shares is no reason to refuse an exit: the
        direct close goes out for the whole position, and the server still
        defers it if a strategy's stop has the shares reserved."""
        desk = self._desk(4)

        def unreachable(conid=None):
            raise ConnectionError('strategy_service unreachable')
        desk.list_strategy_holdings = unreachable
        mmr, rpc = sdk_over(desk)

        assert mmr.close_position('AMD').is_success()

        order = _order(rpc)
        assert (order['action'], order['quantity'], order.con_id) == ('SELL', 11.0, AMD.con_id)


BUG_24 =('BUG-24: close decides the side with `pos_size > 0` and guards only `pos_size == 0`, so a '
          'position whose size is NaN is closed with a BUY')


class TestAPositionOfUnknownSizeIsNotClosed:
    """A position row can carry no size: ``PortfolioItem.position`` is unset until
    IB reports it, and the server turns that into NaN. Nothing can be said about
    which side reduces such a position, so `close` must send nothing when
    neither read states a size (decision 11: the positions read is asked, and
    a size it states is closed - tests/test_close_unreadable_size.py)."""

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


class TestAPositionOfAnotherAccountIsNotClosed:
    """The login can see more than one account; trader_service trades one. A
    position of another account is never closed, and never opens one in the
    trading account - but its row still sizes, sides and prompts the close
    that is ASKED for. Through the server's own portfolio read, like the NaN
    above: the SDK acts on the rows it is given and cannot tell whose they are.

    How far this reaches: the server's cache keeps every portfolio update it
    is handed, whatever the account, and serves all of it when IB lists
    nothing for the trading account (BUG-23). IB sends such updates for the
    account the connection subscribed to, which is the pinned one, so another
    account's row gets in only where that does not hold (no account pinned;
    a subscription changed under a running service).

    Decided 2026-12-13 (row 11 of the decisions log, "exits keep the cache"):
    the cache is not filtered - a summary that unlists remembered rows delays
    an exit in the moment a position is reported
    (tests/test_stale_portfolio_row_at_the_broker.py). What bounds the row is
    decision 25: a close may only reduce, and the server reads the trading
    account's own position. So each route asks for a reduce-only close sized
    from the other account's row; behind a real Trader nothing is placed for a
    flat trading account, and where the trading account holds the instrument
    at most that holding is reduced. (Until fix unit D66 the first of these
    was a strict xfail that asked for no order at all.)"""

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

    @pytest.mark.parametrize('theirs', [500, -500])
    @pytest.mark.parametrize('route', sorted(ROUTES))
    def test_a_flat_trading_account_is_asked_for_a_reduce_only_close_sized_from_their_row(self, route, theirs):
        """Our account holds no AMD; another account is long (or short) 500 and
        the server's cache has seen that row. `close AMD` then asks for SELL
        500 - or BUY 500 - in the trading account, and says that the order may
        only reduce. (A summary that filtered the cache by account would send
        nothing here: this is the test that such a filter fails.)"""
        other = self._item(theirs, 'DU_SOMEONE_ELSE')
        mmr, rpc = self._sdk(at_the_broker=[other], seen_by_the_server=[other])
        mmr.portfolio()             # the read answers: a read that raised would send nothing

        self.ROUTES[route](mmr)

        orders = rpc.orders()
        assert [(c.method, c['action'], c['quantity'], c.con_id) for c in orders] == [
            ('place_order_simple', 'SELL' if theirs > 0 else 'BUY', 500.0, AMD.con_id)]
        assert orders[0]['reduce_only'] is True

    # The same four routes behind the real RPC handlers and a real Trader over ib_async's own IB
    # (the stack of tests/test_stale_portfolio_row_at_the_broker.py: AUDIT is its instrument).
    AT_A_REAL_SERVER = {
        'sdk': lambda mmr: mmr.close_position('AUDIT'),
        'command line': 'close AUDIT --yes',
        'command line, by conId': 'close --conid 100 --yes',
        'close-all': 'close-all-positions --yes',
    }

    @staticmethod
    async def _at_a_real_server(directory, route, ours, theirs):
        """``ours`` shares are held in the trading account; the only row the summary has is
        another account's ``theirs`` of the same instrument."""
        import test_stale_portfolio_row_at_the_broker as stack
        seen = await stack._observe(directory, dict(held=ours, cache=[(stack.THEM, stack.AUDIT, str(theirs), 10.0)]),
                                    [TestAPositionOfAnotherAccountIsNotClosed.AT_A_REAL_SERVER[route]])
        assert seen.listed == [(stack.THEM, 'AUDIT', float(theirs))]
        # every route asks for the size and the side of THEIR row, reduce-only
        assert [call for call in seen.calls if call[0] != 'cancel_all'] == [
            ('place_order_simple', 'SELL' if theirs > 0 else 'BUY', 500.0)]
        assert seen.reduce_only == [True]
        return seen

    @pytest.mark.asyncio
    @pytest.mark.parametrize('theirs', [500, -500])
    @pytest.mark.parametrize('route', sorted(AT_A_REAL_SERVER))
    async def test_behind_a_real_trader_nothing_is_placed_for_a_flat_trading_account(self, tmp_path, route, theirs):
        seen = await self._at_a_real_server(tmp_path, route, ours=0, theirs=theirs)
        assert seen.sent == [] and seen.working == [] and seen.held == []

    @pytest.mark.asyncio
    @pytest.mark.parametrize(('ours', 'theirs', 'sent'), [
        (100, 500, ['MKT SELL 100 AUDIT DAY for global [exit]']),      # their long beside ours: ours is closed
        (-100, -500, ['MKT BUY 100 AUDIT DAY for global [exit]']),     # their short beside ours: ours is covered
        (100, -500, []),                                               # their short beside our long: a BUY
        (-100, 500, []),                                               # ... reduces nothing, and is not sent
    ])
    @pytest.mark.parametrize('route', sorted(AT_A_REAL_SERVER))
    async def test_behind_a_real_trader_at_most_the_trading_accounts_holding_is_reduced(
            self, tmp_path, route, ours, theirs, sent):
        seen = await self._at_a_real_server(tmp_path, route, ours=ours, theirs=theirs)
        assert seen.sent == sent
        assert seen.held == [('AUDIT', float(ours))]                    # (the gateway of this stack does not fill)

    @pytest.mark.parametrize('theirs', [500, -500])
    @pytest.mark.parametrize('route', ['sdk', 'command line', 'command line, by conId'])
    def test_control_our_own_position_is_what_a_close_reads_while_ib_reports_it(self, route, theirs):
        """The orders above are sized from the other account's row because of
        the empty report, not because of the second account: with our 11
        shares reported, the other account's row is not served and the close
        is ours."""
        ours, other = self._item(11, ACCOUNT), self._item(theirs, 'DU_SOMEONE_ELSE')
        mmr, rpc = self._sdk(at_the_broker=[other, ours], seen_by_the_server=[other, ours])

        self.ROUTES[route](mmr)

        order = _order(rpc)
        assert (order['action'], order['quantity'], order.con_id) == ('SELL', 11.0, AMD.con_id)


def _half_reported_book():
    """The book at the moment `mmr close` has its second read for.

    IB reports a holding twice, on two feeds: as a position, and as the
    portfolio item that carries its price and value. The two do not arrive
    together. Here IB has reported all three positions and has valued AMD
    only, so the positions read lists the SHOP short and the Toyota long while
    the portfolio summary, the table `close` looks in first, has no row for
    either."""
    return Desk(holdings=[Holding(AMD, 11, 150.0, daily_pnl=5.0),
                          Holding(SHOP, -40, 90.0, in_summary=False),           # a short, in the base currency
                          Holding(TOYOTA, 300, 2500.0, in_summary=False)])      # a long in yen; its ticker is a number


class TestCloseOfAPositionOnlyThePositionsReadLists:
    """`mmr close` resolves the position from the portfolio summary and, when
    that has no row for what was typed, from the positions read. What is said
    of a close above holds on that second route as well: the reducing side,
    never more than is held, the position's own contract, nothing for a flat
    row, a refusal for a ticker that names two.

    No test took the route. Every book answered the two reads with the same
    holdings, so with the second read deleted from the handler, or with the
    sign of a position read through it lost - `close SHOP` on a short of 40
    sending SELL 40 - all 785 tests of this package passed, and so did the
    2,077 tests of the older files that import the command line or use the
    SDK's contract cache (review round 2). The property over all books is in
    the spec."""

    @pytest.mark.parametrize(('argv', 'action', 'quantity', 'listing'), [
        ('close SHOP --yes', 'BUY', 40.0, SHOP),                            # a short is closed by BUYING
        ('close SHOP --quantity 4 --yes', 'BUY', 4.0, SHOP),                # part of it
        ('close SHOP --quantity 50 --yes', 'BUY', 40.0, SHOP),              # never more than is held
        ('close SHOP --quantity -4 --yes', 'BUY', 4.0, SHOP),               # a size with a minus sign is that size
        ('close SHOP --quantity=-40 --yes', 'BUY', 40.0, SHOP),             # the short's own signed size
        ('close SHOP --quantity inf --yes', 'BUY', 40.0, SHOP),
        ('close shop --yes', 'BUY', 40.0, SHOP),                            # typed in lower case
        ('c SHOP -y', 'BUY', 40.0, SHOP),                                   # the alias
        ('close --conid 100003 --yes', 'BUY', 40.0, SHOP),                  # by exact conId
        ('close --conid 100003 --quantity 4 --yes', 'BUY', 4.0, SHOP),
        ('close SHOP --conid 100003 --quantity 50 --yes', 'BUY', 40.0, SHOP),
        ('close --conid 27270915 --yes', 'SELL', 300.0, TOYOTA),            # a long is closed by selling
        ('close --conid 27270915 --quantity 120 --yes', 'SELL', 120.0, TOYOTA),
        ('close --conid 27270915 --quantity 1000 --yes', 'SELL', 300.0, TOYOTA),
    ])
    def test_side_size_and_contract(self, argv, action, quantity, listing):
        mmr, rpc = sdk_over(_half_reported_book())

        run_cli(mmr, argv.split())

        order = _order(rpc)                                 # one order, and nothing else placed or cancelled
        assert (order['action'], order['quantity'], order.con_id) == (action, quantity, listing.con_id)
        assert order['contract'].currency == listing.currency and order['contract'].secType == 'STK'
        assert order['market_order'] is True
        assert order['limit_price'] is None
        assert order['equity_amount'] is None
        assert order['stop_loss_percentage'] == 0.0 and order['debug'] is False

    @pytest.mark.parametrize(('argv', 'action', 'quantity', 'listing'), [
        ('close AMD --yes', 'SELL', 11.0, AMD),
        ('close SHOP --quantity 4 --yes', 'BUY', 4.0, SHOP),
        ('close --conid 700001 --yes', 'SELL', 2.0, AMD_CALL),
    ])
    def test_the_position_the_summary_does_list_is_closed_as_before(self, argv, action, quantity, listing):
        """The same book as everywhere else in this file with one more position
        beside it that only the positions read lists: nothing changes for the
        rows the summary has."""
        desk = _book()
        desk.holdings.append(Holding(TOYOTA, 300, 2500.0, in_summary=False))
        mmr, rpc = sdk_over(desk)

        run_cli(mmr, argv.split())

        order = _order(rpc)
        assert (order['action'], order['quantity'], order.con_id) == (action, quantity, listing.con_id)

    @pytest.mark.parametrize(('argv', 'action', 'quantity', 'listing'), [
        ('close AMD --yes', 'SELL', 11.0, AMD),
        ('close SHOP --quantity 4 --yes', 'BUY', 4.0, SHOP),
        ('close --conid 100003 --quantity 50 --yes', 'BUY', 40.0, SHOP),
    ])
    def test_a_summary_that_lists_nothing_at_all(self, argv, action, quantity, listing):
        """IB has valued nothing yet (the first moments of a connection; a
        connect at which the account-updates request timed out, which
        ``IBAIORx.connect`` notes for a busy gateway). The table `close` reads
        first is empty, not merely short of a row."""
        desk = _half_reported_book()
        for holding in desk.holdings:
            holding.in_summary = False
        mmr, rpc = sdk_over(desk)
        assert mmr.portfolio().empty

        run_cli(mmr, argv.split())

        order = _order(rpc)
        assert (order['action'], order['quantity'], order.con_id) == (action, quantity, listing.con_id)

    def test_the_reply_says_what_was_closed(self, capsys):
        mmr, rpc = sdk_over(_half_reported_book())

        run_cli(mmr, 'close shop --quantity 50 --yes'.split())

        reply = json.loads(capsys.readouterr().out)
        assert reply['success'] is True and reply['symbol'] == 'SHOP' and reply['quantity'] == 40.0
        assert reply['order_id'] == 9001                    # the receipt of the order that was sent
        assert _order(rpc)['quantity'] == 40.0

    @pytest.mark.parametrize('flat', [0.0, -0.0])
    @pytest.mark.parametrize('argv', ['close SHOP --yes', 'close SHOP --quantity 5 --yes',
                                      'close --conid 100003 --yes'])
    def test_a_flat_row_sends_nothing(self, argv, flat, capsys):
        desk = _half_reported_book()
        desk.holdings[1].position = flat
        mmr, rpc = sdk_over(desk)

        run_cli(mmr, argv.split())

        assert rpc.changes() == []
        reply = json.loads(capsys.readouterr().out)
        assert reply['success'] is False and 'nothing to close' in reply['message']

    @pytest.mark.parametrize('argv', ['close NOSUCH --yes', 'close --conid 4036812 --yes', 'close AMDX --yes'])
    def test_a_name_neither_read_lists_sends_nothing(self, argv, capsys):
        """The second read is a second place to look for what was typed; it is
        not a list to pick from."""
        mmr, rpc = sdk_over(_half_reported_book())
        run_cli(mmr, argv.split())
        assert rpc.changes() == []
        assert json.loads(capsys.readouterr().out)['success'] is False

    @pytest.mark.parametrize('argv', [
        'close SHOP --conid 4392 --yes',            # SHOP is short 40, and only the positions read lists it;
        'close SHOP --conid 100004 --yes',          #   4392 and 100004 are no instruments (one off AMD's, SHOP's)
        'close SHOP --conid 4036812 --yes',         # a real listing that is not held
        'close shop --conid 4165466 --quantity 4 --yes',
        'close 7203 --conid 4392 --yes',            # Toyota: long 300, only in the positions read, a ticker of digits
        'close AMD --conid 4392 --yes',             # AMD is the one position the summary lists
        'close AMD --conid 700001 --yes',           # a real listing of the SAME name - the call - and it is not held
    ])
    def test_a_conid_neither_read_lists_closes_nothing_whatever_ticker_is_beside_it(self, argv, capsys):
        """The second read is a second place to look for the conId that was
        typed. It is not a place to look for the ticker instead - whichever
        of the two reads lists that ticker. (With that fallback through the
        positions read `close SHOP --conid 4392 --yes` bought 40 SHOP and
        every test passed: the only unheld conId tried on this book had no
        ticker beside it.)"""
        mmr, rpc = sdk_over(_half_reported_book())

        run_cli(mmr, argv.split())

        assert rpc.changes() == []
        reply = json.loads(capsys.readouterr().out)
        assert reply['success'] is False and 'nothing to close' in reply['message']

    # -- one ticker, two listings, neither valued yet ---------------------------

    @staticmethod
    def _two_listings(first=BHP_ASX):
        """BHP twice - long 300 on the ASX, SHORT 20 of the New York ADR - and
        only the positions read lists them, in either order."""
        held = {BHP_ASX: Holding(BHP_ASX, 300, 45.0, in_summary=False),
                BHP_ADR: Holding(BHP_ADR, -20, 60.0, in_summary=False)}
        second = BHP_ADR if first is BHP_ASX else BHP_ASX
        return Desk(holdings=[held[first], Holding(AMD, 11, 150.0, daily_pnl=5.0), held[second]])

    @pytest.mark.parametrize('first', [BHP_ASX, BHP_ADR], ids=['asx-reported-first', 'adr-reported-first'])
    @pytest.mark.parametrize('argv', ['close BHP --yes', 'close BHP --quantity 5 --yes', 'close bhp --yes'])
    def test_two_listings_are_refused_by_their_ticker_and_both_are_named(self, argv, first, capsys):
        mmr, rpc = sdk_over(self._two_listings(first))

        run_cli(mmr, argv.split())

        assert rpc.changes() == []
        message = json.loads(capsys.readouterr().out)['message']
        assert 'more than one open position' in message
        assert str(BHP_ASX.con_id) in message and str(BHP_ADR.con_id) in message

    @pytest.mark.parametrize('first', [BHP_ASX, BHP_ADR], ids=['asx-reported-first', 'adr-reported-first'])
    @pytest.mark.parametrize(('argv', 'action', 'quantity', 'listing'), [
        (f'close BHP --conid {BHP_ASX.con_id} --yes', 'SELL', 300.0, BHP_ASX),
        (f'close BHP --conid {BHP_ADR.con_id} --yes', 'BUY', 20.0, BHP_ADR),
        (f'close --conid {BHP_ASX.con_id} --quantity 25 --yes', 'SELL', 25.0, BHP_ASX),
        (f'close --conid {BHP_ADR.con_id} --quantity 25 --yes', 'BUY', 20.0, BHP_ADR),    # THAT listing's size and side
    ])
    def test_a_conid_closes_that_listing(self, argv, action, quantity, listing, first):
        mmr, rpc = sdk_over(self._two_listings(first))

        run_cli(mmr, argv.split())

        order = _order(rpc)
        assert (order['action'], order['quantity'], order.con_id) == (action, quantity, listing.con_id)
        assert order['contract'].currency == listing.currency

    @pytest.mark.parametrize(('held', 'action'), [(Holding(BHP_ADR, -20, 60.0, in_summary=False), 'BUY'),
                                                  (Holding(BHP_ASX, 300, 45.0, in_summary=False), 'SELL')],
                             ids=['the adr alone', 'the asx listing alone'])
    def test_one_listing_held_alone_is_closed_by_its_ticker_on_its_own_conid(self, held, action):
        """BHP names two instruments in the catalogue and ONE position in this
        book. The order is for the conId of the row that was found: the ticker
        alone could not say which instrument, and a lookup by it would refuse."""
        mmr, rpc = sdk_over(Desk(holdings=[Holding(AMD, 11, 150.0, daily_pnl=5.0), held]))

        run_cli(mmr, 'close BHP --yes'.split())

        order = _order(rpc)
        assert (order['action'], order['quantity'], order.con_id) == (action, abs(held.position), held.listing.con_id)

    def test_a_row_number_of_the_positions_table_closes_that_row(self, capsys):
        """In the REPL the `positions` table lists every position, valued or
        not, and numbers its rows. `close N` typed after it closes the row
        that table shows as N - a row the summary does not have, and one whose
        ticker is a number, included."""
        mmr, _ = sdk_over(_half_reported_book())
        run_cli(mmr, ['positions'], interactive=True)
        shown = {row['#']: row for row in json.loads(capsys.readouterr().out)['data']}
        assert sorted(row['conId'] for row in shown.values()) == sorted([AMD.con_id, SHOP.con_id, TOYOTA.con_id])

        for number, row in shown.items():
            mmr, rpc = sdk_over(_half_reported_book())
            run_cli(mmr, ['positions'], interactive=True)
            run_cli(mmr, ['close', str(number), '--yes'], interactive=True)
            order = _order(rpc)
            assert (order.con_id, order['quantity']) == (row['conId'], abs(row['position'])), f'close {number}'
            assert order['action'] == ('SELL' if row['position'] > 0 else 'BUY')

    # -- the same state, as the server's own reads produce it --------------------

    @staticmethod
    def _server(synced=False):
        """The real ``Trader`` reads over a real, never connected ib_async
        client. Returns ``(ib, desk)``: a desk whose two reads are the
        server's own. ``synced``: the server regards the connection as up and
        its positions as synced - the state of a service that has been running
        for a while (neither read asks today; ``get_positions`` does when IB
        lists nothing)."""
        from types import SimpleNamespace
        from ib_async import IB
        from trader.trading.portfolio import Portfolio
        from trader.trading.trading_runtime import Trader
        ib = IB()
        server = object.__new__(Trader)
        server.ib_account = ACCOUNT
        server.pnl = SimpleNamespace(cache={})
        server.portfolio = Portfolio()                      # as Trader.__init__ builds it
        server.client = SimpleNamespace(ib=ib)
        ib.updatePortfolioEvent += server.portfolio.add_portfolio_item      # Trader.__update_portfolio's first act
        if synced:
            server._positions_synced_ib = ib                # what setup_subscriptions records
            ib.isConnected = lambda: True
        desk = Desk()
        desk.get_portfolio_summary = server._get_portfolio_summary_sync
        desk.get_positions = server.get_positions
        return ib, desk

    def test_ib_has_reported_the_position_and_no_portfolio_item_yet(self):
        """How the state arises with the ib_async this stack runs. IB answers
        the positions request (``position``) and sends portfolio items on
        another feed (``updatePortfolio``). Between the two the server's
        positions read lists the short and its portfolio summary has no row
        for it. `close SHOP` then closes it from the positions read - sizes as
        ib_async 3 holds them, Decimal."""
        from decimal import Decimal
        ib, desk = self._server()
        ib.wrapper.updatePortfolio(AMD.held_contract(), Decimal(11), Decimal(150), Decimal(1650), Decimal(150),
                                   Decimal(0), Decimal(0), ACCOUNT)
        ib.wrapper.position(ACCOUNT, AMD.held_contract(), Decimal(11), Decimal(150))
        ib.wrapper.position(ACCOUNT, SHOP.held_contract(), Decimal(-40), Decimal(90))       # no portfolio item yet
        mmr, rpc = sdk_over(desk)
        assert list(mmr.portfolio()['symbol']) == ['AMD']                   # the table `close` reads first
        assert sorted(mmr.positions()['symbol']) == ['AMD', 'SHOP']

        run_cli(mmr, 'close SHOP --yes'.split())

        order = _order(rpc)
        assert (order['action'], order['quantity'], order.con_id) == ('BUY', 40.0, SHOP.con_id)

    def test_ib_has_sent_no_portfolio_item_at_all(self):
        from decimal import Decimal
        ib, desk = self._server()
        ib.wrapper.position(ACCOUNT, SHOP.held_contract(), Decimal(-40), Decimal(90))
        mmr, rpc = sdk_over(desk)
        assert ib.portfolio(ACCOUNT) == [] and mmr.portfolio().empty

        run_cli(mmr, 'close SHOP --quantity 15 --yes'.split())

        order = _order(rpc)
        assert (order['action'], order['quantity'], order.con_id) == ('BUY', 15.0, SHOP.con_id)

    @pytest.mark.parametrize('argv', ['close AMD --yes', 'close --conid 4391 --yes'])
    @pytest.mark.parametrize('theirs', [500, -500])
    def test_another_accounts_position_in_ibs_position_feed_is_not_closed(self, theirs, argv, capsys):
        """The login sees more than one account and IB's position feed carries
        all of them. The server's positions read keeps the trading account's
        (unlike its portfolio summary when IB lists nothing: BUG-23, above),
        so another account's AMD is in neither read and nothing is sent for
        it - while our own short, in the same feed, is found."""
        from decimal import Decimal
        ib, desk = self._server()
        ib.wrapper.position(ACCOUNT, SHOP.held_contract(), Decimal(-40), Decimal(90))
        ib.wrapper.position('DU_SOMEONE_ELSE', AMD.held_contract(), Decimal(theirs), Decimal(150))
        mmr, rpc = sdk_over(desk)
        assert len(ib.positions()) == 2 and list(mmr.positions()['symbol']) == ['SHOP']

        run_cli(mmr, argv.split())

        assert rpc.changes() == []
        assert 'nothing to close' in json.loads(capsys.readouterr().out)['message']

        run_cli(mmr, 'close SHOP --yes'.split())            # control: the same reads do find what is ours
        order = _order(rpc)
        assert (order['action'], order['quantity'], order.con_id) == ('BUY', 40.0, SHOP.con_id)

    def test_a_flat_row_the_servers_cache_still_holds_does_not_hide_the_position(self):
        """BUG-23 from the other side. AMD was held and closed; IB's last
        portfolio update for it said zero, ib_async dropped the item and the
        server's cache kept it. AMD is bought again and so far only IB's
        position feed says so. IB lists no portfolio item, so the summary is
        answered from the cache: one row, AMD, flat. `close AMD` finds that
        row first, reads "nothing to close" and never looks at the positions -
        an exit refused for a position IB reports."""
        from decimal import Decimal
        ib, desk = self._server(synced=True)
        ib.wrapper.updatePortfolio(AMD.held_contract(), Decimal(11), Decimal(150), Decimal(1650), Decimal(150),
                                   Decimal(0), Decimal(0), ACCOUNT)
        ib.wrapper.updatePortfolio(AMD.held_contract(), Decimal(0), Decimal(150), Decimal(0), Decimal(0),
                                   Decimal(0), Decimal(25), ACCOUNT)                # closed
        ib.wrapper.position(ACCOUNT, AMD.held_contract(), Decimal(11), Decimal(151))    # bought again
        mmr, rpc = sdk_over(desk)
        assert ib.portfolio(ACCOUNT) == [] and list(mmr.positions()['position']) == [11.0]

        run_cli(mmr, 'close AMD --yes'.split())

        assert [(call.method, call['action'], call['quantity']) for call in rpc.changes()] == [
            ('place_order_simple', 'SELL', 11.0)]

    def test_control_without_the_stale_row_the_same_position_is_closed(self):
        """The xfail above fails for the row in the cache, not for the reads."""
        from decimal import Decimal
        ib, desk = self._server(synced=True)
        ib.wrapper.position(ACCOUNT, AMD.held_contract(), Decimal(11), Decimal(151))
        mmr, rpc = sdk_over(desk)

        run_cli(mmr, 'close AMD --yes'.split())

        order = _order(rpc)
        assert (order['action'], order['quantity'], order.con_id) == ('SELL', 11.0, AMD.con_id)


class TestWhatElseHappensTodayToAPositionOnlyThePositionsReadLists:
    """Recorded for the owner. None of this is in the register; all of it was
    found while the class above was written, by asking the same of the
    neighbouring commands and of the other security types. Each is pinned as
    it stands today, so that the day it changes it changes on purpose, and in
    each the harm is asserted as well: nothing is sent that could add to a
    position or act on one that was not named.

        close <a derivative>   closed, since 2026-12-29 (until then refused:
                               ``MMR.close_position`` looked up a conId it
                               had not cached as a STOCK)
        close BHP              one BHP listing in the summary, the other only
                               in the positions read: the listed one is closed
                               and nothing is said of the other
        close-all-positions    closes what the summary lists; of the rest it
                               says nothing, or "No positions to close"
        protect                places nothing; says what the positions read
                               lists (it said "no open position found"
                               until fix unit C72, BUG-288)
        MMR.close_position     "No position for ...": the second read is the
                               command line's, not the SDK's
    """

    def test_a_derivative_is_closed_as_a_stock_is(self, capsys):
        """The option is held (2 contracts) and only the positions read lists
        it, as it is in the seconds after its fill. Until 2026-12-29 the SDK,
        which has cached nothing for conId 700001, resolved it as security type
        STK, which it is not, and the close was refused: "Could not resolve
        conId 700001". The number is exact: whatever has it is what is held."""
        desk = Desk(holdings=[Holding(AMD, 11, 150.0, daily_pnl=5.0), Holding(AMD_CALL, 2, 5.0, in_summary=False)])
        for argv in (['close', '--conid', '700001', '--yes'], ['close', AMD_CALL.local_symbol, '--yes']):
            mmr, rpc = sdk_over(desk)

            run_cli(mmr, argv)

            order = _order(rpc)
            assert (order['action'], order['quantity'], order.con_id, order['contract'].secType) == ('SELL', 2.0, AMD_CALL.con_id, 'OPT')
            assert json.loads(capsys.readouterr().out)['success'] is True

    def test_control_the_same_derivative_is_closed_once_the_summary_lists_it(self):
        desk = Desk(holdings=[Holding(AMD, 11, 150.0, daily_pnl=5.0), Holding(AMD_CALL, 2, 5.0)])
        mmr, rpc = sdk_over(desk)
        run_cli(mmr, ['close', '--conid', '700001', '--yes'])
        order = _order(rpc)
        assert (order['action'], order['quantity'], order.con_id) == ('SELL', 2.0, AMD_CALL.con_id)

    @pytest.mark.parametrize('listed', [BHP_ASX, BHP_ADR], ids=['asx-in-the-summary', 'adr-in-the-summary'])
    def test_a_ticker_with_one_listing_in_each_read_closes_the_one_in_the_summary(self, listed, capsys):
        """Long 300 on the ASX and short 20 of the ADR; IB has valued one of
        them. `close BHP` finds ONE row in the table it reads first and looks
        no further, so the ambiguity that `close` otherwise refuses (both in
        the summary: tests/test_two_listing_book.py; both only in the
        positions read: the class above) is not seen. What is sent is the
        reducing order of the listing in the summary, in full, and the reply
        does not mention the other."""
        held = {BHP_ASX: Holding(BHP_ASX, 300, 45.0), BHP_ADR: Holding(BHP_ADR, -20, 60.0)}
        other = BHP_ADR if listed is BHP_ASX else BHP_ASX
        held[other].in_summary = False
        mmr, rpc = sdk_over(Desk(holdings=[held[BHP_ASX], Holding(AMD, 11, 150.0), held[BHP_ADR]]))

        run_cli(mmr, 'close BHP --yes'.split())

        order = _order(rpc)
        assert (order.con_id, order['quantity']) == (listed.con_id, abs(held[listed].position))
        assert order['action'] == ('SELL' if held[listed].position > 0 else 'BUY')      # reducing, for that listing
        reply = json.loads(capsys.readouterr().out)
        assert reply['success'] is True and str(other.con_id) not in json.dumps(reply)

    def test_control_the_conid_still_reaches_the_listing_the_summary_does_not_show(self):
        held = [Holding(BHP_ASX, 300, 45.0), Holding(AMD, 11, 150.0), Holding(BHP_ADR, -20, 60.0, in_summary=False)]
        mmr, rpc = sdk_over(Desk(holdings=held))
        run_cli(mmr, f'close BHP --conid {BHP_ADR.con_id} --yes'.split())
        order = _order(rpc)
        assert (order['action'], order['quantity'], order.con_id) == ('BUY', 20.0, BHP_ADR.con_id)

    def test_close_all_closes_what_the_summary_lists(self, capsys):
        mmr, rpc = sdk_over(_half_reported_book())          # AMD valued; SHOP and Toyota not

        run_cli(mmr, 'close-all-positions --yes'.split(), json_mode=False)

        changes = rpc.changes()
        assert [call.method for call in changes] == ['cancel_all', 'place_order_simple']
        assert (changes[1].con_id, changes[1]['action'], changes[1]['quantity']) == (AMD.con_id, 'SELL', 11.0)
        assert 'Positions to close (1)' in capsys.readouterr().out

    def test_close_all_says_there_is_nothing_when_the_summary_is_empty(self, capsys):
        """Two positions are open, IB has valued neither, and the liquidation
        command neither cancels nor closes anything: it reads the summary and
        nothing else."""
        desk = Desk(holdings=[Holding(AMD, 11, 150.0, in_summary=False), Holding(SHOP, -40, 90.0, in_summary=False)])
        mmr, rpc = sdk_over(desk)

        run_cli(mmr, 'close-all-positions --yes'.split(), json_mode=False)

        assert rpc.changes() == []
        assert 'No positions to close' in capsys.readouterr().out

    def test_protect_does_not_find_it(self, capsys):
        """`protect` still places nothing for it: whether it should take its
        size from the positions read is the owner's (decision 178). What it
        SAYS changed with fix unit C72 (BUG-288): it asks the positions once
        and names what they list and the command that places the stop,
        where it said "no open position found"
        (tests/test_protect_says_what_the_positions_read_lists.py)."""
        mmr, rpc = sdk_over(_half_reported_book())

        run_cli(mmr, 'protect SHOP --stop 99 --action BUY'.split())

        assert rpc.changes() == []
        assert [call.method for call in rpc.sent('get_portfolio_summary', 'get_positions')] == [
            'get_portfolio_summary', 'get_positions']
        reply = json.loads(capsys.readouterr().out)
        assert reply['success'] is False and 'no open position found' not in reply['message']
        assert 'the positions read lists 40 SHOP short (conId 100003)' in reply['message']
        assert 'Nothing was placed' in reply['message']

    @pytest.mark.parametrize('how', ['by ticker', 'by conId'])
    def test_the_sdk_by_itself_finds_it_in_the_positions_read(self, how):
        """Since 129e1bcc ``close_position`` makes the second read itself; it answered 'No position
        for SHOP' and asked for nothing. The order is the one `mmr close` sends: the whole short,
        bought back, in the position's own contract."""
        mmr, rpc = sdk_over(_half_reported_book())

        result = (mmr.close_position('SHOP') if how == 'by ticker'
                  else mmr.close_position('SHOP', con_id=SHOP.con_id))

        assert result.is_success(), result.error
        assert len(rpc.changes()) == 1 and len(rpc.sent('get_positions')) == 1
        order = _order(rpc)
        assert (order['action'], order['quantity'], order.con_id) == ('BUY', 40, SHOP.con_id)

    def test_the_sdk_closes_it_when_the_caller_brings_the_size_and_the_conid(self):
        """Which is what the command line does after its second read."""
        mmr, rpc = sdk_over(_half_reported_book())

        assert mmr.close_position('SHOP', quantity=4, con_id=SHOP.con_id, _pos_size=-40.0).is_success()

        order = _order(rpc)
        assert (order['action'], order['quantity'], order.con_id) == ('BUY', 4, SHOP.con_id)


class TestWhatARowNumberDoesNotSurviveToday:
    """`close N` means row N of the table on the screen. That is held, for a
    book of open positions and a `close N` typed straight after the table,
    by ``TestCloseSendsTheReducingOrder`` above and over all books by the
    spec (statement 5). In three situations it does not hold today, and in
    each an order goes out for a position the operator did not point at:

        NEW-WP-10-1   a flat row. The `portfolio` table leaves it out and
                      numbers what it shows; the map `close N` reads numbers
                      every row. Every number below the flat row closes the
                      row ABOVE the one it is beside.
        NEW-WP-10-2   something typed between the table and the `close N`.
                      Every read of the portfolio or of the positions writes
                      the map again, in its own order, whether or not it
                      shows a numbered table: the second read of a `close`
                      (also one that is refused), a close itself, the
                      portfolio drawn as cards.
        NEW-WP-10-3   two positions with one ticker, one of them not valued
                      yet. The map keeps the row's TICKER, so `close N` of
                      that row is a close by ticker - and the handler finds
                      the other position, the one the summary lists.

    The first two were recorded, unpinned, in the package's report ("the map
    `close N` reads is written by reads the operator never sees"); the third
    came out of stating the rule over books in which the two reads differ.
    Each is stated as it must be - in terms of the harm only: what `close N`
    sends is the close of the row the table shows under N, or nothing - and
    marked xfail(strict), with a control that fails for nothing else."""

    @staticmethod
    def _sent(rpc, since=0):
        return [(call.con_id, call.arguments.get('action'), call.arguments.get('quantity'))
                for call in rpc.changes()[since:]]

    @staticmethod
    def _the_close_of(row):
        """The one order that closes the position a row of a table shows."""
        return [(row['conId'], 'SELL' if row['position'] > 0 else 'BUY', abs(row['position']))]

    def _typed_off_the_table(self, book, number, capsys, table='portfolio --table'):
        """Show ``table``, type `close <number>`: what the table showed, and what was sent."""
        mmr, rpc = sdk_over(book())
        run_cli(mmr, table.split(), interactive=True)
        shown = {row['#']: row for row in json.loads(capsys.readouterr().out)['data']}
        run_cli(mmr, ['close', str(number), '--yes'], interactive=True)
        capsys.readouterr()
        return shown, self._sent(rpc)

    # -- NEW-WP-10-1: a flat row -------------------------------------------------

    @staticmethod
    def _amd_was_closed_earlier_today(its_day):
        """SHOP (short 40, +3.0 on the day) and the call (long 2, +1.0) are
        open. AMD was closed earlier today and its row is still reported,
        flat, with the day's P&L it made. Such rows are what the table's
        filter is for ("closed positions (qty=0) that IB still reports
        in-session", the same filter says in `watch`); with the ib_async
        this stack runs they come from the server's cache, which it answers
        from when IB lists nothing for the account - the moments after a
        reconnect, for one."""
        def book():
            desk = _book()
            desk.holdings[0].position, desk.holdings[0].daily_pnl = 0.0, its_day
            return desk
        return book

    @pytest.mark.xfail(strict=True, raises=AssertionError, reason=NEW_WP_10_1)
    @pytest.mark.parametrize('number', [1, 2, 3])
    def test_a_flat_row_the_table_leaves_out_does_not_shift_the_numbers(self, number, capsys):
        """AMD made the most today, so its row sorts first - and is not
        shown. The table reads 1: SHOP, 2: the call. Today `close 1` answers
        "AMD: no open position", `close 2` BUYS 40 SHOP (row 2 is the call)
        and `close 3`, a number the table does not have, sells the call."""
        shown, sent = self._typed_off_the_table(self._amd_was_closed_earlier_today(its_day=5.0), number, capsys)

        row = shown.get(number)
        expected = self._the_close_of(row) if row is not None and row['position'] != 0 else []
        assert sent == expected, f'close {number}: the table shows {row and row["conId"]}; sent {sent}'

    def test_control_a_flat_row_below_the_others_shifts_nothing(self, capsys):
        """The xfail above fails for the row left out ABOVE the others, not
        for the flat row or the fixture: with the worst day of the three, the
        same row is last in the map, and every number means what it shows."""
        for number, expected in ((1, [(SHOP.con_id, 'BUY', 40.0)]), (2, [(AMD_CALL.con_id, 'SELL', 2.0)]), (3, [])):
            shown, sent = self._typed_off_the_table(self._amd_was_closed_earlier_today(its_day=-9.0), number, capsys)
            assert [(n, shown[n]['conId']) for n in sorted(shown)] == [(1, SHOP.con_id), (2, AMD_CALL.con_id)]
            assert sent == expected, f'close {number}'

        # ... and the table of the xfail shows the same two rows, the flat one left out. (Which numbers it
        # should put beside them is the fix's to choose: its own, or the row map's.)
        shown, _ = self._typed_off_the_table(self._amd_was_closed_earlier_today(its_day=5.0), 9, capsys)
        assert [shown[n]['conId'] for n in sorted(shown)] == [SHOP.con_id, AMD_CALL.con_id]

    # -- NEW-WP-10-2: something typed in between -----------------------------------

    # name -> (the book, the table on the screen, what is typed next, then `close N`).
    # What is typed next shows no numbered table; each of them reads the book.
    TYPED_IN_BETWEEN = {
        'a close that is refused, no such ticker': (_book, 'portfolio --table', 'close TYPO --yes', 1),
        'a close that is refused, no such conId': (_book, 'portfolio --table', 'close --conid 4392 --yes', 1),
        'a close of a position only the positions read lists': (
            _half_reported_book, 'portfolio --table', 'close SHOP --quantity 4 --yes', 1),
        'a close typed off the same table': (_book, 'positions', 'close 1 --quantity 4 --yes', 2),
        'the portfolio, drawn as cards': (_book, 'positions', 'portfolio', 1),
    }

    def _typed_after_something_else(self, scenario, capsys, between=None):
        book, table, typed_next, number = self.TYPED_IN_BETWEEN[scenario]
        typed_next = typed_next if between is None else between
        mmr, rpc = sdk_over(book())
        run_cli(mmr, table.split(), interactive=True)
        shown = {row['#']: row for row in json.loads(capsys.readouterr().out)['data']}
        # Cards are what a person gets; a program asking for JSON gets the numbered rows instead.
        run_cli(mmr, typed_next.split(), json_mode=(typed_next != 'portfolio'), interactive=True)
        in_between = capsys.readouterr().out
        already = len(rpc.changes())

        run_cli(mmr, ['close', str(number), '--yes'], interactive=True)

        capsys.readouterr()
        return shown[number], self._sent(rpc, since=already), in_between

    @pytest.mark.xfail(strict=True, raises=AssertionError, reason=NEW_WP_10_2)
    @pytest.mark.parametrize('scenario', sorted(TYPED_IN_BETWEEN))
    def test_what_is_typed_in_between_does_not_renumber_the_rows(self, scenario, capsys):
        """The table is still the last numbered table on the screen, and the
        number is read off it. Today: after a refused `close TYPO`, after a
        refused `close --conid 4392` and after a `close SHOP --quantity 4`
        that went through the second read, `close 1` buys 40 SHOP where row 1
        shows AMD; after `close 1 --quantity 4` typed off the `positions`
        table, `close 2` buys 40 SHOP where row 2 shows AMD; and after the
        portfolio was drawn as cards, `close 1` sells the 11 AMD where row 1
        of the `positions` table shows SHOP."""
        row, sent, _ = self._typed_after_something_else(scenario, capsys)

        assert sent in ([], self._the_close_of(row)), f'the row shows conId {row["conId"]}; sent {sent}'

    @pytest.mark.parametrize('scenario', sorted(TYPED_IN_BETWEEN))
    def test_control_typed_straight_after_the_table_the_same_number_closes_that_row(self, scenario, capsys):
        """The xfail above fails for what is typed in between, not for the
        books, the tables or the numbers."""
        book, table, _, number = self.TYPED_IN_BETWEEN[scenario]

        shown, sent = self._typed_off_the_table(book, number, capsys, table)

        assert sent == self._the_close_of(shown[number])

    @pytest.mark.parametrize('scenario', sorted(TYPED_IN_BETWEEN))
    @pytest.mark.parametrize('between', ['orders', 'cancel 42'])
    def test_control_a_command_that_reads_neither_leaves_the_numbers_alone(self, scenario, between, capsys):
        """... and not for there being a command in between: one that reads
        neither the portfolio nor the positions changes nothing."""
        row, sent, _ = self._typed_after_something_else(scenario, capsys, between=between)

        assert sent == self._the_close_of(row)

    def test_control_the_cards_show_no_numbers(self, capsys):
        """Why the card view counts as "shows no numbered table": drawn for a
        person it has no row numbers at all (and is in ticker order). The
        numbers on the screen are still those of the table before it. (Were
        the cards given numbers, they would be the numbered table on the
        screen, this would fail, and that scenario above would have to read
        its numbers off them.)"""
        _, _, cards = self._typed_after_something_else('the portfolio, drawn as cards', capsys)

        assert 'cId: 4391' in cards and 'cId: 100003' in cards and 'cId: 700001' in cards     # it is the portfolio
        assert '#' not in cards, 'the cards carry row numbers now: they are the numbered table on the screen'

    # -- NEW-WP-10-3: one ticker, two positions, one of them not valued yet ----------

    @staticmethod
    def _bhp_twice(valued):
        """BHP twice - long 300 on the ASX, short 20 of the New York ADR - and
        IB has valued only ``valued``: the other is in the positions read
        alone. AMD sits between them."""
        def book():
            held = {BHP_ASX: Holding(BHP_ASX, 300, 45.0, daily_pnl=10.0),
                    BHP_ADR: Holding(BHP_ADR, -20, 60.0, daily_pnl=2.0)}
            held[BHP_ADR if valued is BHP_ASX else BHP_ASX].in_summary = False
            return Desk(holdings=[held[BHP_ASX], Holding(AMD, 11, 150.0, daily_pnl=5.0), held[BHP_ADR]])
        return book

    def _close_the_row_of(self, listing, valued, capsys):
        """Show `positions`, type the number beside ``listing``'s row."""
        mmr, _ = sdk_over(self._bhp_twice(valued)())
        run_cli(mmr, ['positions'], interactive=True)
        number = next(row['#'] for row in json.loads(capsys.readouterr().out)['data']
                      if row['conId'] == listing.con_id)
        shown, sent = self._typed_off_the_table(self._bhp_twice(valued), number, capsys, 'positions')
        return shown[number], sent

    @pytest.mark.xfail(strict=True, raises=AssertionError, reason=NEW_WP_10_3)
    @pytest.mark.parametrize('valued', [BHP_ASX, BHP_ADR], ids=['asx-in-the-summary', 'adr-in-the-summary'])
    def test_a_row_of_the_positions_table_is_not_closed_as_the_other_position_of_its_ticker(self, valued, capsys):
        """The `positions` table shows both BHP rows. The number beside the
        one IB has not valued yet is typed. Today the OTHER listing is
        closed, in full: SELL 300 on the ASX where the row shows the ADR
        short, BUY 20 of the ADR where the row shows the ASX long. (Typed as
        `close BHP` the same lookup is the case the spec sets aside; a row
        number names one row.)"""
        other = BHP_ADR if valued is BHP_ASX else BHP_ASX

        row, sent = self._close_the_row_of(other, valued, capsys)

        assert sent in ([], self._the_close_of(row)), f'the row shows conId {row["conId"]}; sent {sent}'

    @pytest.mark.parametrize('valued', [BHP_ASX, BHP_ADR], ids=['asx-in-the-summary', 'adr-in-the-summary'])
    def test_control_the_row_of_the_listing_the_summary_lists_is_closed_as_itself(self, valued, capsys):
        """The xfail above fails for the row the summary does not have, not
        for the two BHP rows: the number beside the valued listing closes it."""
        row, sent = self._close_the_row_of(valued, valued, capsys)

        assert sent == self._the_close_of(row) and row['conId'] == valued.con_id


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

        def pairs_held(self):
            return pd.DataFrame()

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

    @pytest.mark.parametrize('argv', [
        'close AMD --conid 999 --yes',                  # a ticker with one row, a conId with none
        'close SHOP --conid 4392 --quantity 4 --yes',
        'close FLAT --conid 999 --yes',
        'close --conid 999 --yes',
        'close AMD --conid 0 --yes',                    # 0 is a conId no row carries, not "no conId"
        'close SHOP --conid 0 --quantity 4 --yes',
        'close --conid 0 --yes',
        'close AMD --conid -4391 --yes',                # and AMD's conId with a minus sign is not AMD's
        'close SHOP --conid -1 --yes',
    ])
    def test_a_conid_no_row_carries_never_reaches_the_sdk(self, argv, capsys):
        """Whatever ticker is typed beside it. Behind the real SDK a handler
        that takes the size from the ticker's row and hands the typed conId
        on is hidden for a conId that names no instrument (the SDK cannot
        resolve it and nothing is sent); here the hand-over itself is read."""
        sdk = self._Sdk(self.ROWS)
        run_cli(sdk, argv.split())
        assert sdk.closes == []
        assert 'nothing to close' in json.loads(capsys.readouterr().out)['message']

    @pytest.mark.parametrize('argv', [
        'close AMD --conid 555 --yes',                  # 555 is the FLAT row; AMD is long 11
        'close SHOP --conid 555 --quantity 4 --yes',    # and SHOP is short 40
        'close amd --conid 555 --yes',
        'close NOSUCH --conid 555 --yes',
        'close FLAT --conid 555 --yes',
        'close --conid 555 --yes',
    ])
    def test_the_conid_of_a_flat_row_never_reaches_the_sdk_whatever_ticker_is_beside_it(self, argv, capsys):
        """The conId finds a row and the row is flat: there is nothing to
        hand over - not the row of the ticker typed beside it. (A handler
        that then took the ticker's row handed the SDK `AMD`, conId 4391
        and a size of 11: a close of a position the conId did not name.)"""
        sdk = self._Sdk(self.ROWS)
        run_cli(sdk, argv.split())
        assert sdk.closes == []
        assert 'nothing to close' in json.loads(capsys.readouterr().out)['message']

    @pytest.mark.parametrize('argv', ['close BHP --conid 4036812 --yes', 'close --conid 4036812 --yes',
                                      'close bhp --conid 4036812 --quantity 7 --yes'])
    def test_the_conid_of_a_flat_row_does_not_reach_the_sdk_as_the_open_row_of_the_same_ticker(self, argv, capsys):
        """Two rows called BHP, one flat and one open. The conId of the flat
        one is not a way to the other, with the ticker typed or without it
        (without it, the only ticker in play is the flat row's own)."""
        rows = self.ROWS + [{'symbol': 'BHP', 'conId': 4036812, 'position': 0.0, 'currency': 'AUD', 'mktPrice': 45.0},
                            {'symbol': 'BHP', 'conId': 4165466, 'position': -20.0, 'currency': 'USD',
                             'mktPrice': 60.0}]
        sdk = self._Sdk(rows)
        run_cli(sdk, argv.split())
        assert sdk.closes == []
        assert 'nothing to close' in json.loads(capsys.readouterr().out)['message']

        run_cli(sdk, 'close BHP --conid 4165466 --yes'.split())         # control: the open row, by ITS conId
        assert sdk.closes == [('BHP', dict(quantity=20.0, con_id=4165466, _pos_size=-20.0))]


class TestTheCloseHandlerOnItsSecondRead:
    """The same decisions when the row comes from the positions read. Behind the
    real SDK a missing clamp or a flat row handed on is masked (the SDK clamps
    and refuses again); here what the handler hands over is read as it is."""

    class _Sdk(TestTheCloseHandlerItself._Sdk):
        def __init__(self, summary, positions):
            super().__init__(summary)
            self.position_rows = positions

        def positions(self):
            return pd.DataFrame(self.position_rows)

    SUMMARY = [{'symbol': 'AMD', 'conId': 4391, 'position': 11.0, 'currency': 'USD', 'mktPrice': 150.0}]
    # The frame ``MMR.positions`` builds: no price, a cost instead.
    POSITIONS = [
        {'account': ACCOUNT, 'conId': 4391, 'symbol': 'AMD', 'secType': 'STK', 'position': 11.0,
         'avgCost': 150.0, 'currency': 'USD', 'total': 1650.0},
        {'account': ACCOUNT, 'conId': 100003, 'symbol': 'SHOP', 'secType': 'STK', 'position': -40.0,
         'avgCost': 90.0, 'currency': 'CAD', 'total': -3600.0},
        {'account': ACCOUNT, 'conId': 555, 'symbol': 'FLAT', 'secType': 'STK', 'position': 0.0,
         'avgCost': 1.0, 'currency': 'USD', 'total': 0.0},
    ]

    @pytest.mark.parametrize('summary', [SUMMARY, []], ids=['a summary without the row', 'an empty summary'])
    def test_the_signed_size_and_the_conid_of_the_row_are_handed_to_the_sdk(self, summary):
        """The size goes over with its sign - it is what tells the SDK which
        side closes - and the conId is the row's."""
        sdk = self._Sdk(summary, self.POSITIONS)
        run_cli(sdk, 'close SHOP --quantity 4 --yes'.split())
        assert sdk.closes == [('SHOP', dict(quantity=4.0, con_id=100003, _pos_size=-40.0))]

    def test_a_conid_finds_the_row_and_its_ticker(self):
        sdk = self._Sdk(self.SUMMARY, self.POSITIONS)
        run_cli(sdk, 'close --conid 100003 --yes'.split())
        assert sdk.closes == [('SHOP', dict(quantity=40.0, con_id=100003, _pos_size=-40.0))]

    @pytest.mark.parametrize(('argv', 'quantity'), [
        ('close SHOP --quantity 50 --yes', 40.0),
        ('close SHOP --quantity -50 --yes', 40.0),
        ('close SHOP --quantity inf --yes', 40.0),
        ('close SHOP --yes', 40.0),
    ])
    def test_the_handler_never_asks_for_more_than_the_position(self, argv, quantity):
        sdk = self._Sdk(self.SUMMARY, self.POSITIONS)
        run_cli(sdk, argv.split())
        (_, kwargs), = sdk.closes
        assert kwargs['quantity'] == quantity

    def test_a_flat_row_never_reaches_the_sdk(self, capsys):
        sdk = self._Sdk(self.SUMMARY, self.POSITIONS)
        run_cli(sdk, 'close FLAT --quantity 5 --yes'.split())
        assert sdk.closes == []
        assert 'nothing to close' in json.loads(capsys.readouterr().out)['message']

    @pytest.mark.parametrize('summary', [SUMMARY, []], ids=['a summary without the row', 'an empty summary'])
    @pytest.mark.parametrize('argv', [
        'close SHOP --conid 999 --yes',                 # SHOP: one row, in the positions read alone
        'close SHOP --conid 100004 --quantity 4 --yes',
        'close AMD --conid 999 --yes',                  # AMD: a row in both reads (in one, under the empty summary)
        'close --conid 999 --yes',
        'close SHOP --conid 0 --yes',                   # 0 is a conId neither read has, not "no conId"
        'close AMD --conid 0 --quantity 4 --yes',
        'close SHOP --conid -100003 --yes',             # SHOP's conId with a minus sign is not SHOP's
    ])
    def test_a_conid_neither_read_has_never_reaches_the_sdk(self, argv, summary, capsys):
        """The second read is asked for the conId as well, not for the ticker
        in its place."""
        sdk = self._Sdk(summary, self.POSITIONS)
        run_cli(sdk, argv.split())
        assert sdk.closes == []
        assert 'nothing to close' in json.loads(capsys.readouterr().out)['message']

    @pytest.mark.parametrize('summary', [SUMMARY, []], ids=['a summary without the row', 'an empty summary'])
    @pytest.mark.parametrize('argv', [
        'close SHOP --conid 555 --yes',                 # 555 is flat, and in the positions read alone - as SHOP is
        'close SHOP --conid 555 --quantity 4 --yes',
        'close AMD --conid 555 --yes',                  # AMD: a row in both reads (in one, under the empty summary)
        'close FLAT --conid 555 --yes',
        'close --conid 555 --yes',
    ])
    def test_the_conid_of_a_flat_row_of_the_second_read_never_reaches_the_sdk(self, argv, summary, capsys):
        """The flat row is found in the positions read, and that is the
        answer: neither read is then asked for the ticker typed beside it."""
        sdk = self._Sdk(summary, self.POSITIONS)
        run_cli(sdk, argv.split())
        assert sdk.closes == []
        assert 'nothing to close' in json.loads(capsys.readouterr().out)['message']

    def test_today_the_row_of_the_summary_is_the_one_used_when_both_reads_have_one(self):
        """The second read is a fallback: with AMD in both, the size handed
        over is the summary's, whatever the positions read says. The two feeds
        can disagree for a moment, and which of them should size a close then
        is not decided anywhere (register G16 is the neighbouring question).
        Pinned as it stands, so that a change of precedence is made on
        purpose."""
        positions = [dict(row, position=row['position'] * 2) for row in self.POSITIONS]
        sdk = self._Sdk(self.SUMMARY, positions)
        run_cli(sdk, 'close AMD --yes'.split())
        assert sdk.closes == [('AMD', dict(quantity=11.0, con_id=4391, _pos_size=11.0))]


class TestWhatIsAnsweredAtThePrompt:
    """Without --yes, at a terminal, `close`, `close-all-positions` and
    `resize-positions` say what they are about to do and ask. The answer is
    the last thing the operator types before an order goes out, and until this
    class no test in the repository had ever given one: the reading of the
    answer had never run, and neither had what `close` and
    `close-all-positions` do with a "no" (`resize-positions` was tested with
    the question itself replaced). A "no" that closes or liquidates anyway,
    or anything-but-"n" read as a yes, passed every test."""

    YES = ['y', 'Y', ' y ', 'y\t']
    NOT_A_YES = ['n', 'N', '', ' ', 'no', 'yes', 'ok', 'yy', 'y n', '1', 'true', 'q']

    @pytest.fixture
    def terminal(self, monkeypatch):
        """``terminal(answer, ...)``: stdin is a terminal and the operator
        types the answers, one for each prompt (an exception instance: what
        ``input`` raises). Returns the list the prompts shown are added to."""
        def install(*answers):
            prompts, pending = [], list(answers)

            class _Stdin:
                @staticmethod
                def isatty():
                    return True

            def typed(prompt=''):
                prompts.append(prompt)
                assert pending, f'asked more often than expected: {prompts}'
                answer = pending.pop(0)
                if isinstance(answer, BaseException):
                    raise answer
                return answer

            monkeypatch.setattr(sys, 'stdin', _Stdin())
            monkeypatch.setattr('builtins.input', typed)
            return prompts
        return install

    # -- close -------------------------------------------------------------------

    @pytest.mark.parametrize('answer', YES)
    def test_a_yes_closes(self, answer, terminal):
        prompts = terminal(answer)
        mmr, rpc = sdk_over(_book())

        run_cli(mmr, 'close SHOP'.split(), json_mode=False)

        order = _order(rpc)
        assert (order['action'], order['quantity'], order.con_id) == ('BUY', 40.0, SHOP.con_id)
        assert len(prompts) == 1

    @pytest.mark.parametrize('answer', NOT_A_YES)
    def test_anything_else_closes_nothing(self, answer, terminal, capsys):
        """Only "y" is a yes. "yes" is not - odd, and on the side that sends
        nothing."""
        prompts = terminal(answer)
        mmr, rpc = sdk_over(_book())

        run_cli(mmr, 'close SHOP'.split(), json_mode=False)

        assert rpc.changes() == []
        assert len(prompts) == 1 and 'Cancelled' in capsys.readouterr().out

    @pytest.mark.parametrize(('argv', 'shown', 'quantity'), [
        ('close SHOP', 'Close SHOP (40 shares) at market?', 40.0),
        ('close SHOP --quantity 4', 'Close SHOP (4 shares) at market?', 4.0),
        ('close SHOP --quantity 50', 'Close SHOP (40 shares) at market?', 40.0),         # what will be sent,
        ('close SHOP --quantity -4', 'Close SHOP (4 shares) at market?', 4.0),           # not what was typed
        ('close --conid 100003', 'Close SHOP (40 shares) at market?', 40.0),
        ('close AMD --quantity 2.5', 'Close AMD (2.5 shares) at market?', 2.5),
    ])
    def test_what_is_confirmed_is_what_is_sent(self, argv, shown, quantity, terminal):
        """The question names the position and the size AFTER the clamp, so a
        yes is a yes to the order that goes out."""
        prompts = terminal('y')
        mmr, rpc = sdk_over(_book())

        run_cli(mmr, argv.split(), json_mode=False)

        assert len(prompts) == 1 and shown in prompts[0]
        assert _order(rpc)['quantity'] == quantity

    def test_the_question_is_asked_of_a_position_only_the_positions_read_lists_too(self, terminal):
        prompts = terminal('n', 'y')
        mmr, rpc = sdk_over(_half_reported_book())

        run_cli(mmr, 'close SHOP --quantity 50'.split(), json_mode=False)
        assert rpc.changes() == []

        run_cli(mmr, 'close SHOP --quantity 50'.split(), json_mode=False)
        assert len(prompts) == 2 and 'Close SHOP (40 shares)' in prompts[1]
        order = _order(rpc)
        assert (order['action'], order['quantity']) == ('BUY', 40.0)

    def test_an_input_that_ends_closes_nothing(self, terminal, capsys):
        """Ctrl-D at the prompt, or a pipe that closes: not an answer."""
        terminal(EOFError())
        mmr, rpc = sdk_over(_book())

        run_cli(mmr, 'close SHOP'.split(), json_mode=False)

        assert rpc.changes() == []
        assert 'confirmation required' in capsys.readouterr().out

    def test_nothing_is_asked_when_yes_was_typed(self, terminal):
        prompts = terminal()
        mmr, rpc = sdk_over(_book())
        run_cli(mmr, 'close SHOP --yes'.split(), json_mode=False)
        assert prompts == [] and _order(rpc)['quantity'] == 40.0

    @pytest.mark.parametrize('argv', ['close AMD --conid 4392', 'close SHOP --conid 4036812 --quantity 4',
                                      'close --conid 4392'])
    def test_nothing_is_asked_about_a_conid_no_open_position_carries(self, argv, terminal, capsys):
        """There is nothing to say yes to. (A handler that falls back to the
        ticker typed beside the conId asks "Close AMD (11 shares) at market?"
        - and a `y` then sells a position the conId did not name.)"""
        prompts = terminal()                                # no answer is ready: a question fails the test
        mmr, rpc = sdk_over(_book())

        run_cli(mmr, argv.split(), json_mode=False)

        assert prompts == [] and rpc.changes() == []
        assert 'nothing to close' in capsys.readouterr().out

    @pytest.mark.parametrize(('book', 'argv'), [
        (_book, 'close AMD --conid 0'),                     # 0, and a conId with a minus sign: no conId of a position
        (_book, 'close SHOP --conid -100003 --quantity 4'),
        (lambda: A_ROW_IS_FLAT['shop'](0.0), 'close AMD --conid 100003'),       # the conId of a flat row
        (lambda: A_ROW_IS_FLAT['asx'](0.0), 'close BHP --conid 4036812'),
        (lambda: A_ROW_IS_FLAT['asx'](0.0), 'close --conid 4036812'),
    ], ids=['conid 0', 'a minus sign', 'shop is flat', 'the asx listing is flat', 'the same, no ticker typed'])
    def test_nothing_is_asked_about_a_conid_that_is_zero_or_whose_row_is_flat(self, book, argv, terminal, capsys):
        """Nor here. (Taken for "no conId", or with the flat row replaced by
        the open row of its ticker, the question is "Close AMD (11 shares) at
        market?" - or, of the ADR, "Close BHP (20 shares) at market?")"""
        prompts = terminal()
        mmr, rpc = sdk_over(book())

        run_cli(mmr, argv.split(), json_mode=False)

        assert prompts == [] and rpc.changes() == []
        assert 'nothing to close' in capsys.readouterr().out

    def test_nothing_is_asked_and_nothing_is_closed_in_json_mode(self, terminal, capsys):
        """A caller that asked for JSON is a program: a prompt would block it.
        It gets a refusal that says what to pass instead."""
        prompts = terminal()
        mmr, rpc = sdk_over(_book())

        run_cli(mmr, 'close SHOP'.split())

        assert prompts == [] and rpc.changes() == []
        assert '--yes' in json.loads(capsys.readouterr().out)['message']

    def test_nothing_is_asked_and_nothing_is_closed_when_stdin_is_not_a_terminal(self, monkeypatch, capsys):
        """A script, cron, a pipe: ``input`` would read whatever comes next on
        stdin as the answer."""
        class _Pipe:
            @staticmethod
            def isatty():
                return False

        def not_asked(prompt=''):
            raise AssertionError(f'asked a pipe: {prompt!r}')
        monkeypatch.setattr(sys, 'stdin', _Pipe())
        monkeypatch.setattr('builtins.input', not_asked)
        mmr, rpc = sdk_over(_book())

        run_cli(mmr, 'close SHOP'.split(), json_mode=False)

        assert rpc.changes() == []
        assert 'confirmation required' in capsys.readouterr().out

    # -- close-all-positions -----------------------------------------------------

    def test_close_all_asks_once_for_everything_and_a_yes_does_it(self, terminal):
        prompts = terminal('y')
        mmr, rpc = sdk_over(_book())

        run_cli(mmr, ['close-all-positions'], json_mode=False)

        assert len(prompts) == 1 and 'Close all 3 positions at market?' in prompts[0]
        assert 'cancel all open orders first' in prompts[0]
        changes = rpc.changes()
        assert changes[0].method == 'cancel_all'
        assert sorted((call.con_id, call['action'], call['quantity']) for call in changes[1:]) == sorted([
            (AMD.con_id, 'SELL', 11.0), (SHOP.con_id, 'BUY', 40.0), (AMD_CALL.con_id, 'SELL', 2.0)])

    @pytest.mark.parametrize('answer', NOT_A_YES + [EOFError()], ids=repr)
    def test_close_all_without_a_yes_cancels_nothing_and_closes_nothing(self, answer, terminal):
        prompts = terminal(answer)
        mmr, rpc = sdk_over(_book())

        run_cli(mmr, ['close-all-positions'], json_mode=False)

        assert len(prompts) == 1 and rpc.changes() == []

    # -- resize-positions --------------------------------------------------------

    def test_resize_shows_the_plan_asks_and_a_yes_sends_it(self, terminal, capsys):
        prompts = terminal('y')
        mmr, rpc = sdk_over(_book())
        plan = mmr.compute_resize_plan(max_bound=2350.0)
        assert plan['adjustments']

        run_cli(mmr, 'resize-positions --max-bound 2350'.split(), json_mode=False)

        assert len(prompts) == 1 and 'Proceed?' in prompts[0]
        sent = sorted((call.con_id, call['target_quantity']) for call in rpc.sent('resize_position'))
        assert sent == sorted((adj['conId'], adj['target_qty']) for adj in plan['adjustments'])
        assert rpc.changes() == rpc.sent('resize_position')

    @pytest.mark.parametrize('answer', NOT_A_YES + [EOFError()], ids=repr)
    def test_resize_without_a_yes_sends_nothing(self, answer, terminal):
        prompts = terminal(answer)
        mmr, rpc = sdk_over(_book())

        run_cli(mmr, 'resize-positions --max-bound 2350'.split(), json_mode=False)

        assert len(prompts) == 1 and rpc.changes() == []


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

    def test_a_book_of_flat_rows_cancels_nothing_and_closes_nothing(self, capsys):
        """Nothing is held, so nothing is to be closed - and the working orders
        are not cancelled on the way to finding that out."""
        desk = _book()
        for holding in desk.holdings:
            holding.position = 0.0
        mmr, rpc = sdk_over(desk)

        run_cli(mmr, 'close-all-positions --yes'.split(), json_mode=False)

        assert rpc.changes() == []
        assert 'already flat' in capsys.readouterr().out

    def test_a_close_that_is_refused_does_not_stop_the_others(self, capsys):
        desk = _book()
        receipt = desk.place_order_simple

        def refuse_shop(contract, **arguments):
            if contract.conId == SHOP.con_id:
                return SuccessFail.fail(error='REJECTED: not today')
            return receipt(contract=contract, **arguments)
        desk.place_order_simple = refuse_shop
        mmr, rpc = sdk_over(desk)

        run_cli(mmr, 'close-all-positions --yes'.split(), json_mode=False)

        assert sorted((call.con_id, call['action'], call['quantity']) for call in rpc.orders()) == sorted([
            (AMD.con_id, 'SELL', 11.0), (SHOP.con_id, 'BUY', 40.0), (AMD_CALL.con_id, 'SELL', 2.0)])
        assert 'Close SHOP: failed' in capsys.readouterr().out             # and the operator is told which

    def test_a_cancel_all_that_is_refused_does_not_hold_the_closes_back(self, capsys):
        """The liquidation goes on, and says that the working orders may still
        be there. (Held back, every position would stay open behind a cancel
        that failed.)"""
        desk = _book()
        desk.cancel_all = lambda: SuccessFail.fail(error='Failed to cancel: [3]')
        mmr, rpc = sdk_over(desk)

        run_cli(mmr, 'close-all-positions --yes'.split(), json_mode=False)

        changes = rpc.changes()
        assert changes[0].method == 'cancel_all'
        assert sorted((call.con_id, call['action'], call['quantity']) for call in changes[1:]) == sorted([
            (AMD.con_id, 'SELL', 11.0), (SHOP.con_id, 'BUY', 40.0), (AMD_CALL.con_id, 'SELL', 2.0)])
        assert 'cancel-all failed' in capsys.readouterr().out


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

    def test_the_sdk_protects_a_derivative_when_it_is_told_the_security_type(self):
        """An option position, its conId and its security type: the stop is for
        the option. (Left at the default type, STK, the SDK sets the cached
        option aside and looks the conId up as a stock.)"""
        mmr, rpc = sdk_over(_book())                        # long 2 of the AMD call
        mmr.portfolio()

        result = mmr.place_protective_order(AMD_CALL.local_symbol, 'SELL', 2, 'STP', aux_price=3.0,
                                            sec_type='OPT', con_id=AMD_CALL.con_id)

        assert result.is_success(), result.error
        order = rpc.only('place_standalone_order')
        assert rpc.changes() == [order]
        assert (order.con_id, order['quantity'], order['aux_price']) == (AMD_CALL.con_id, 2, 3.0)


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

    def test_a_close_never_adds_to_the_position(self, live):
        """Long 100 at the broker, the SDK's row says NaN: `close --quantity 5`
        arrives as BUY 5 and the server places it as an open beside the long."""
        mmr, trader = live(100)
        mmr.strategy_holdings = lambda con_id: []
        mmr.close_position('AUDIT', quantity=5, con_id=100, _pos_size=float('nan'))
        assert [order for order in _at_the_broker(trader) if order[0] == 'BUY'] == []
