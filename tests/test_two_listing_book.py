"""Two positions that share a ticker: which listing does a command act on?

BHP is held twice in this book: 300 shares on the ASX (conId 4036812, AUD)
and 20 of the New York ADR (conId 4165466, USD). A ticker names both; only a
conId (or an exchange / currency that singles one out) names one. A command
that picks for the operator closes, protects or sells the wrong instrument -
and leaves the other one open with its stop already cancelled, which is how
this was found (the comment in ``MMR.close_position``).

Until this file no test anywhere had two positions with one ticker, and eight
wrong implementations of the listing choice passed together (register G54):
the three refusals in ``MMR.close_position`` switched off, the CLI's refusal
switched off, the ambiguity never recorded, the cached-contract check always
true, `protect` ignoring the conId it was given, `close-all` passing none.

`close` is right today and is pinned here. `protect`, `buy` and `sell` are
not (BUG-33): each is stated as it should be and marked ``xfail(strict)``.

One class asks the neighbouring question: one NAME that is several security
types (AMD the stock, an option on it, a CFD on it), where the SDK has one of
them cached under the ticker and the order names another.

The property over all books and all commands is in the spec,
``tests/invariants/test_command_to_order.py``.
"""
import itertools
import json

import pytest

from command_harness import (AMD, AMD_CALL, AMD_CFD, BHP_ADR, BHP_ASX, LISTINGS, SHOP, Desk, Holding,
                             no_role_and_no_key, run_cli, sdk_over)
from trader.sdk import MMR

BUG_33 = ('BUG-33: protect, buy and sell take the symbol-keyed contract cache (or the first matching '
          'row) without an ambiguity check, so they act on one of two listings that share a ticker')

ASX, ADR = BHP_ASX.con_id, BHP_ADR.con_id


@pytest.fixture(autouse=True)
def _an_operators_shell():
    with no_role_and_no_key():
        yield


def _book(first=BHP_ASX, top=BHP_ASX):
    """BHP twice, an unrelated long and a short.

    ``first`` is the listing the trader_service reports first; the other one is
    therefore the listing the SDK's symbol-keyed cache ends up holding. ``top``
    is the listing with the better day, i.e. the BHP row that comes first in
    the portfolio table (rows are ordered by daily P&L)."""
    second = BHP_ADR if first is BHP_ASX else BHP_ASX
    held = {BHP_ASX: Holding(BHP_ASX, 300, 45.0, daily_pnl=10.0 if top is BHP_ASX else 2.0),
            BHP_ADR: Holding(BHP_ADR, 20, 60.0, daily_pnl=10.0 if top is BHP_ADR else 2.0)}
    return Desk(holdings=[held[first], Holding(AMD, 11, 150.0, daily_pnl=5.0), held[second],
                          Holding(SHOP, -40, 90.0, daily_pnl=1.0)])


both_orders = pytest.mark.parametrize('first', [BHP_ASX, BHP_ADR], ids=['asx-reported-first', 'adr-reported-first'])


def _attempt(command):
    """Run a command that may refuse by raising; either way the caller looks at what was sent."""
    try:
        return command()
    except ValueError as refusal:
        return refusal


# --------------------------------------------------------------------------- close: SDK

class TestSdkClose:

    @both_orders
    def test_the_bare_ticker_is_refused_and_both_listings_are_named(self, first):
        mmr, rpc = sdk_over(_book(first))

        refused = mmr.close_position('BHP')

        assert not refused.is_success()
        assert 'names more than one open position' in refused.error
        assert str(ASX) in refused.error and str(ADR) in refused.error
        assert rpc.changes() == []

    @both_orders
    def test_the_bare_ticker_is_refused_when_the_caller_brings_the_size(self, first):
        """`close-all` and the CLI hand the size over: no frame is read on that
        path, so the refusal rests on what the last portfolio read recorded."""
        mmr, rpc = sdk_over(_book(first))
        mmr.portfolio()

        refused = mmr.close_position('BHP', _pos_size=300.0)

        assert not refused.is_success() and 'more than one open position' in refused.error
        assert rpc.changes() == []

    @both_orders
    @pytest.mark.parametrize(('con_id', 'position'), [(ASX, 300.0), (ADR, 20.0)])
    @pytest.mark.parametrize('warm', [False, True], ids=['fresh-sdk', 'after-portfolio'])
    def test_a_conid_closes_that_listing_and_its_size(self, first, con_id, position, warm):
        mmr, rpc = sdk_over(_book(first))
        if warm:
            mmr.portfolio()

        assert mmr.close_position('BHP', con_id=con_id).is_success()

        order = rpc.only('place_order_simple')
        assert (order.con_id, order['quantity'], order['action']) == (con_id, position, 'SELL')
        assert rpc.orders() == [order]

    @both_orders
    @pytest.mark.parametrize('con_id', [ASX, ADR])
    def test_a_conid_and_a_size_from_the_caller_need_no_portfolio_read(self, first, con_id):
        """The contract is resolved by the conId alone, exactly."""
        mmr, rpc = sdk_over(_book(first))

        assert mmr.close_position('BHP', quantity=7, con_id=con_id, _pos_size=20.0).is_success()

        assert rpc.sent('get_portfolio_summary') == []
        order = rpc.only('place_order_simple')
        assert (order.con_id, order['quantity']) == (con_id, 7)

    @pytest.mark.parametrize(('con_id', 'poison'), [(ASX, BHP_ADR), (ADR, BHP_ASX)])
    def test_a_contract_that_is_not_the_position_is_refused(self, con_id, poison):
        """Whatever put the wrong contract under this conId, it is not sent."""
        mmr, rpc = sdk_over(_book())
        mmr._contract_by_conid = {con_id: poison.held_contract()}

        refused = mmr.close_position('BHP', con_id=con_id, _pos_size=300.0)

        assert not refused.is_success() and 'is not the position conId' in refused.error
        assert rpc.changes() == []

    def test_a_conid_that_is_not_held_closes_nothing(self):
        mmr, rpc = sdk_over(_book())
        refused = mmr.close_position('BHP', con_id=AMD.con_id + 1)
        assert not refused.is_success() and rpc.changes() == []

    def test_a_ticker_held_once_is_closed_by_name(self):
        """The refusal is about ambiguity, not about BHP's neighbours."""
        mmr, rpc = sdk_over(_book())
        assert mmr.close_position('AMD').is_success()
        order = rpc.only('place_order_simple')
        assert (order.con_id, order['quantity'], order['action']) == (AMD.con_id, 11.0, 'SELL')

    def test_the_ambiguity_is_forgotten_when_one_listing_is_gone(self):
        desk = _book()
        mmr, rpc = sdk_over(desk)
        mmr.portfolio()
        assert mmr._ambiguous_symbols == {'BHP'}

        desk.holdings = [h for h in desk.holdings if h.listing is not BHP_ADR]
        mmr.portfolio()

        assert mmr._ambiguous_symbols == set()
        assert mmr.close_position('BHP').is_success()
        assert rpc.only('place_order_simple').con_id == ASX


# --------------------------------------------------------------------------- close: command line

class TestCliClose:

    @both_orders
    def test_the_bare_ticker_is_refused_and_both_listings_are_named(self, first, capsys):
        mmr, rpc = sdk_over(_book(first))

        run_cli(mmr, 'close BHP --yes'.split())

        assert rpc.changes() == []
        message = json.loads(capsys.readouterr().out)['message']
        assert 'more than one open position' in message and str(ASX) in message and str(ADR) in message

    @both_orders
    @pytest.mark.parametrize(('argv', 'con_id', 'quantity'), [
        (f'close BHP --conid {ASX} --yes', ASX, 300.0),
        (f'close BHP --conid {ADR} --yes', ADR, 20.0),
        (f'close --conid {ASX} --quantity 25 --yes', ASX, 25.0),
        (f'close --conid {ADR} --quantity 25 --yes', ADR, 20.0),        # clamped to THAT listing's size
    ])
    def test_a_conid_closes_that_listing(self, first, argv, con_id, quantity):
        mmr, rpc = sdk_over(_book(first))

        run_cli(mmr, argv.split())

        order = rpc.only('place_order_simple')
        assert (order.con_id, order['quantity'], order['action']) == (con_id, quantity, 'SELL')
        assert rpc.orders() == [order]

    @both_orders
    def test_close_all_closes_each_listing_under_its_own_conid(self, first):
        mmr, rpc = sdk_over(_book(first))

        run_cli(mmr, 'close-all-positions --yes'.split(), json_mode=False)

        assert sorted((call.con_id, call['action'], call['quantity']) for call in rpc.orders()) == sorted([
            (ASX, 'SELL', 300.0), (ADR, 'SELL', 20.0), (AMD.con_id, 'SELL', 11.0), (SHOP.con_id, 'BUY', 40.0)])


# --------------------------------------------------------------------------- protect

class TestProtect:

    @both_orders
    @pytest.mark.parametrize('con_id', [ASX, ADR])
    def test_a_conid_protects_that_listing_whatever_the_cache_holds(self, first, con_id):
        mmr, rpc = sdk_over(_book(first))
        mmr.portfolio()                       # the symbol cache now holds the listing reported last

        result = mmr.place_protective_order('BHP', 'SELL', 20, 'STP', aux_price=30.0, con_id=con_id)

        assert result.is_success(), result.error
        order = rpc.only('place_standalone_order')
        assert (order.con_id, order['quantity'], order['aux_price']) == (con_id, 20, 30.0)

    def test_a_fresh_sdk_refuses_the_bare_ticker(self):
        """With nothing cached the exact resolver is asked, and it refuses two listings."""
        mmr, rpc = sdk_over(_book())

        result = mmr.place_protective_order('BHP', 'SELL', 20, 'STP', aux_price=30.0)

        assert not result.is_success() and result.not_submitted
        assert 'Ambiguous contract' in result.error
        assert rpc.changes() == []

    @pytest.mark.xfail(strict=True, raises=AssertionError, reason=BUG_33)
    @both_orders
    def test_a_long_lived_sdk_refuses_the_bare_ticker(self, first):
        mmr, rpc = sdk_over(_book(first))
        mmr.portfolio()
        assert mmr._ambiguous_symbols == {'BHP'}            # the SDK knows

        mmr.place_protective_order('BHP', 'SELL', 20, 'STP', aux_price=30.0)

        assert rpc.changes() == [], f'protected conId {rpc.orders()[0].con_id} without being told which'

    @pytest.mark.xfail(strict=True, raises=AssertionError, reason=BUG_33)
    @both_orders
    def test_the_command_line_refuses_the_bare_ticker(self, first):
        """`mmr protect BHP --stop 40`: one stop is placed for one listing, sized
        and judged against that row, and the reply says success."""
        mmr, rpc = sdk_over(_book(first))

        run_cli(mmr, 'protect BHP --stop 40'.split())

        assert rpc.changes() == [], f'protected conId {rpc.orders()[0].con_id} without being told which'

    @both_orders
    def test_control_close_refuses_where_protect_does_not(self, first, capsys):
        """Same book, same ticker, the neighbouring command: refused."""
        mmr, rpc = sdk_over(_book(first))
        run_cli(mmr, 'close BHP --yes'.split())
        assert rpc.changes() == [] and json.loads(capsys.readouterr().out)['success'] is False

    @both_orders
    @pytest.mark.parametrize('top', [BHP_ASX, BHP_ADR], ids=['asx-row-first', 'adr-row-first'])
    @pytest.mark.parametrize(('hints', 'listing', 'held'), [
        ('--exchange ASX', BHP_ASX, 300.0), ('--currency AUD', BHP_ASX, 300.0),
        ('--exchange ASX --currency AUD', BHP_ASX, 300.0),
        ('--exchange NYSE', BHP_ADR, 20.0), ('--currency USD', BHP_ADR, 20.0),
    ])
    def test_a_hint_never_protects_the_other_listing(self, first, top, hints, listing, held):
        """`protect` takes its quantity and conId from the first matching row of
        the table. A hint that agrees with that row protects the named listing
        in full. One that contradicts it places nothing today (part of BUG-33:
        the row is chosen before the hint is read); the fix should protect the
        named listing instead, so what is pinned for that case is the harm
        only - no order for the other listing, none at the other listing's
        size, nothing cancelled."""
        mmr, rpc = sdk_over(_book(first, top))

        run_cli(mmr, f'protect BHP --stop 30 {hints}'.split())

        sent = [(call.method, call.con_id, call.arguments.get('quantity')) for call in rpc.changes()]
        named_listing_in_full = [('place_standalone_order', listing.con_id, held)]
        if top is listing:
            assert sent == named_listing_in_full
        else:
            assert sent in ([], named_listing_in_full), f'{hints} names conId {listing.con_id}; sent {sent}'


# --------------------------------------------------------------------------- buy / sell

class TestBuyAndSell:

    @pytest.mark.parametrize('verb', ['buy', 'sell'])
    def test_a_fresh_sdk_refuses_the_bare_ticker(self, verb):
        mmr, rpc = sdk_over(_book())
        with pytest.raises(ValueError, match='Ambiguous contract'):
            getattr(mmr, verb)('BHP', market=True, quantity=10)
        assert rpc.changes() == []

    @pytest.mark.parametrize('verb', ['buy', 'sell'])
    def test_a_one_shot_command_refuses_the_bare_ticker(self, verb, capsys):
        mmr, rpc = sdk_over(_book())
        run_cli(mmr, [verb, 'BHP', '--market', '--quantity', '10'])
        assert rpc.changes() == []
        assert 'Ambiguous contract' in json.loads(capsys.readouterr().out)['message']

    @pytest.mark.xfail(strict=True, raises=AssertionError, reason=BUG_33)
    @both_orders
    @pytest.mark.parametrize('verb', ['buy', 'sell'])
    def test_a_long_lived_sdk_refuses_the_bare_ticker(self, first, verb):
        """After any portfolio read (the REPL's `portfolio`, an earlier close or
        protect) the SDK knows the ticker is ambiguous and `close` refuses it,
        yet buy / sell go out on whichever listing was reported last."""
        mmr, rpc = sdk_over(_book(first))
        mmr.portfolio()
        assert mmr._ambiguous_symbols == {'BHP'}

        _attempt(lambda: getattr(mmr, verb)('BHP', market=True, quantity=10))

        assert rpc.changes() == [], f'{verb} went to conId {rpc.orders()[0].con_id} without being told which'

    @pytest.mark.xfail(strict=True, raises=AssertionError, reason=BUG_33)
    @both_orders
    def test_the_repl_refuses_the_bare_ticker_after_showing_the_portfolio(self, first):
        mmr, rpc = sdk_over(_book(first))
        run_cli(mmr, ['portfolio'], interactive=True)

        run_cli(mmr, 'sell BHP --market --quantity 10'.split(), interactive=True)

        assert rpc.changes() == [], f'sell went to conId {rpc.orders()[0].con_id} without being told which'

    @both_orders
    @pytest.mark.parametrize('warm', [False, True], ids=['fresh-sdk', 'after-portfolio'])
    @pytest.mark.parametrize(('hints', 'listing'), [
        (dict(exchange='ASX'), BHP_ASX), (dict(currency='AUD'), BHP_ASX),
        (dict(exchange='ASX', currency='AUD'), BHP_ASX),
        (dict(exchange='NYSE'), BHP_ADR), (dict(currency='USD'), BHP_ADR),
        (dict(exchange='NYSE', currency='USD'), BHP_ADR),
    ])
    def test_a_hint_that_singles_out_a_listing_trades_that_listing(self, first, warm, hints, listing):
        """Also when the OTHER listing is the one the SDK has cached."""
        mmr, rpc = sdk_over(_book(first))
        if warm:
            mmr.portfolio()

        assert mmr.sell('BHP', market=True, quantity=10, **hints).is_success()

        order = rpc.only('place_order_simple')
        assert (order.con_id, order['contract'].currency) == (listing.con_id, listing.currency)

    @both_orders
    def test_a_hint_no_listing_satisfies_trades_nothing(self, first):
        mmr, rpc = sdk_over(_book(first))
        mmr.portfolio()
        with pytest.raises(ValueError):
            mmr.sell('BHP', market=True, quantity=10, exchange='ASX', currency='USD')
        assert rpc.changes() == []


# --------------------------------------------------------------------------- one name, two security types

class TestOneNameTwoSecurityTypes:
    """AMD is a stock, an option on it and a CFD on it. The third hint beside
    the exchange and the currency is the security type, and it is part of what
    was typed: the SDK keeps the contracts of its last portfolio read under
    their ticker and uses one in place of a lookup - but only if it IS the
    instrument the order names. The REPL after `portfolio`, and any script
    that has read the book, are in that state.

    With the security type left out of that comparison, `buy AMD --sectype
    OPT` sent the STOCK. The only tests that could notice were two Hypothesis
    properties of the spec, which meet the combination (an SDK that has read
    the portfolio, the AMD stock in the book, an order naming the AMD option)
    in fewer than one example in a hundred: the slip passed every test of this
    package in 4 runs of 53 (review round 2). These are that case, every time.

    The other direction is the worse one, and no generated book held it: a
    position that is not the stock but is shown under the stock's name (the
    CFD) is what the cache has under "AMD", and a plain `buy AMD` - a stock
    order, by default - must still be the stock."""

    CASES = pytest.mark.parametrize(('sec_type', 'cached', 'listing'), [
        ('OPT', AMD, AMD_CALL),         # the stock is what the SDK has cached; the option is typed
        (None, AMD_CFD, AMD),           # the CFD is cached under the stock's name; a stock is typed (the default)
        ('STK', AMD_CFD, AMD),
        ('CFD', AMD, AMD_CFD),          # and the other way about
    ], ids=['the option, stock cached', 'a stock by default, cfd cached', 'the stock, cfd cached',
            'the cfd, stock cached'])

    @staticmethod
    def _sdk(cached):
        """An SDK whose last portfolio read filed ``cached`` under "AMD"."""
        desk = Desk(holdings=[Holding(cached, 11, 150.0, daily_pnl=5.0), Holding(SHOP, -40, 90.0, daily_pnl=3.0)],
                    listings=LISTINGS + (AMD_CFD,))
        mmr, rpc = sdk_over(desk)
        mmr.portfolio()
        assert mmr._contract_map['AMD'].conId == cached.con_id
        return mmr, rpc

    @CASES
    @pytest.mark.parametrize('verb', ['buy', 'sell'])
    def test_buy_and_sell_through_the_sdk(self, sec_type, cached, listing, verb):
        mmr, rpc = self._sdk(cached)

        result = getattr(mmr, verb)('AMD', quantity=3, market=True,
                                    **({} if sec_type is None else {'sec_type': sec_type}))

        assert result.is_success(), result.error
        order = rpc.only('place_order_simple')
        assert rpc.changes() == [order]
        assert (order.con_id, order['contract'].secType) == (listing.con_id, listing.sec_type)
        assert (order['action'], order['quantity'], order['market_order']) == (verb.upper(), 3, True)

    @CASES
    @pytest.mark.parametrize('verb', ['buy', 'sell'])
    def test_buy_and_sell_in_the_repl_after_portfolio(self, sec_type, cached, listing, verb):
        desk = Desk(holdings=[Holding(cached, 11, 150.0, daily_pnl=5.0), Holding(SHOP, -40, 90.0, daily_pnl=3.0)],
                    listings=LISTINGS + (AMD_CFD,))
        mmr, rpc = sdk_over(desk)
        run_cli(mmr, ['portfolio'], interactive=True)
        assert mmr._contract_map['AMD'].conId == cached.con_id

        run_cli(mmr, [verb, 'AMD', '--market', '--quantity', '3']
                + ([] if sec_type is None else ['--sectype', sec_type]), interactive=True)

        order = rpc.only('place_order_simple')
        assert rpc.changes() == [order]
        assert (order.con_id, order['contract'].secType) == (listing.con_id, listing.sec_type)
        assert (order['action'], order['quantity'], order['market_order']) == (verb.upper(), 3.0, True)

    @CASES
    def test_a_protective_order_through_the_sdk(self, sec_type, cached, listing):
        """The same rule at the SDK's other use of that cache."""
        mmr, rpc = self._sdk(cached)

        result = mmr.place_protective_order('AMD', 'SELL', 5, 'STP', aux_price=120.0,
                                            **({} if sec_type is None else {'sec_type': sec_type}))

        assert result.is_success(), result.error
        order = rpc.only('place_standalone_order')
        assert rpc.changes() == [order]
        assert (order.con_id, order['contract'].secType, order['quantity']) == (listing.con_id, listing.sec_type, 5)

    @pytest.mark.parametrize('verb', ['buy', 'sell'])
    def test_control_the_cached_contract_is_what_is_sent_when_it_is_what_was_typed(self, verb):
        """The tests above fail for the security type, not because the cache is
        never used: an order that names what is cached is sent as cached, with
        no lookup."""
        mmr, rpc = self._sdk(AMD_CFD)

        assert getattr(mmr, verb)('AMD', quantity=3, market=True, sec_type='CFD').is_success()

        assert rpc.only('place_order_simple')['contract'] is mmr._contract_map['AMD']
        assert rpc.sent('resolve_symbol', 'resolve_contract') == []


# --------------------------------------------------------------------------- resize

class TestResize:

    @both_orders
    def test_each_adjustment_goes_to_its_own_listing(self, first):
        mmr, rpc = sdk_over(_book(first))
        plan = mmr.compute_resize_plan(max_bound=10_000.0)
        assert {adj['conId'] for adj in plan['adjustments']} >= {ASX, ADR}

        results = mmr.execute_resize_plan(plan)

        assert not results['failures'], results
        sent = {call.con_id: call['target_quantity'] for call in rpc.sent('resize_position')}
        assert sent == {adj['conId']: adj['target_qty'] for adj in plan['adjustments']}
        assert rpc.orders() == rpc.sent('resize_position')

    @pytest.mark.parametrize(('con_id', 'cached'), [(ASX, BHP_ADR), (ADR, BHP_ASX)])
    def test_the_other_listing_in_the_cache_is_not_resized_instead(self, con_id, cached):
        mmr, rpc = sdk_over(_book())
        mmr._contract_map = {'BHP': cached.held_contract()}

        results = mmr.execute_resize_plan({'adjustments': [
            {'symbol': 'BHP', 'conId': con_id, 'target_qty': 15, 'current_qty': 20, 'action': 'SELL'}]})

        assert not results['failures'], results
        call = rpc.only('resize_position')
        assert (call.con_id, call['target_quantity']) == (con_id, 15)


# --------------------------------------------------------------------------- the cache rule itself

class TestWhenACachedContractMayBeUsed:
    """``MMR._cached_contract_matches`` over every combination of hints: a cached
    contract stands in for a resolution only if it IS what the hints name."""

    CACHED = BHP_ADR.held_contract()          # secType STK, exchange SMART, listed NYSE, USD

    @pytest.mark.parametrize(('sec_type', 'exchange', 'currency', 'con_id'), list(itertools.product(
        ['', 'STK', 'stk', 'OPT'], ['', 'NYSE', 'nyse', 'SMART', 'ASX'], ['', 'USD', 'usd', 'AUD'],
        [None, ADR, ASX])))
    def test_exhaustively(self, sec_type, exchange, currency, con_id):
        names_this_contract = (sec_type.upper() in ('', 'STK')
                               and exchange.upper() in ('', 'NYSE', 'SMART')
                               and currency.upper() in ('', 'USD')
                               and con_id in (None, ADR))
        assert MMR._cached_contract_matches(self.CACHED, sec_type, exchange, currency, con_id) is names_this_contract

    def test_nothing_cached_matches_nothing(self):
        assert MMR._cached_contract_matches(None, 'STK', '', '') is False
        assert MMR._cached_contract_matches(None, '', '', '', ADR) is False
