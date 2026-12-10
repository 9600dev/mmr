"""SPEC: the order that reaches trader_service is the order the operator asked for.

WHY THIS FILE EXISTS
    Everything behind the RPC boundary - the gates, the splitter, the
    chokepoint - judges the order it is GIVEN. If `mmr sell` arrives as a BUY,
    if the quantity is the amount, if `close` of a short sells more, or if a
    command aimed at BHP's Australian listing lands on its New York ADR, every
    one of those checks passes an order nobody asked for. That translation,
    from what a person typed to the arguments of an RPC, is done by
    ``trader.mmr_cli`` and ``trader.sdk.MMR``, and until 2026-12-10 no test
    looked at its output: with buy and sell swapped in the SDK, or in the
    CLI's dispatcher, every test in the repository passed (register G28), and
    no test anywhere held two positions with one ticker (G54).

WHAT IS PINNED
    Outcomes at the RPC boundary, for all commands and all books:

      1. `buy` and `sell` send exactly the side, size, price and instrument
         that were typed - through the SDK and through the command line.
      2. `close` never adds to a position and never takes it through zero: the
         order is on the reducing side, for no more than is held, at market,
         on the position's own contract. A flat position sends nothing.
         The size asked for may carry a minus sign (`--quantity -40`, or
         `quantity=-40` from a script that hands a short's size on): it is
         the same request, and the side is still the position's.
      3. A position whose size is not a number sends nothing.      (BUG-24)
      4. When two open positions share a ticker, a command acts on the
         listing its caller named and on no other, and a bare ticker is
         refused.                         (buy / sell / protect: BUG-33)

    3 and the second half of 4 do not hold today. They are stated as they
    must be and marked ``xfail(strict)``; the fix makes the marker fail.

WHAT IS NOT SAID
    Nothing about how the SDK resolves a contract, which cache it reads or
    what a refusal is worded like - only what is sent, and that nothing is.
    Nothing about what the server then does with the order: that is the
    other properties in this directory.
    Nothing about WHAT a close sends when it is asked for a size that is no
    size: zero, NaN, infinity. 2 says what is sent for every request that is
    a number of shares, with either sign, below or above what is held. For
    the others the two routes do not agree today (`quantity=0` sends an
    order for 0 shares, while `--quantity 0` closes the whole position; NaN
    is passed on as NaN and left for the server to refuse; infinity closes
    everything), no document says which is meant, and the choice is the
    owner's (register, decision 13). What each route does today is pinned
    outside the spec: tests/test_cli_buy_sell_dispatch.py::
    TestARequestedSizeThatIsNoSize. What IS said of them here is the harm
    alone: whatever is asked for, nothing is sent that could add to the
    position or take it through zero.

Everything on the near side of the RPC is production code
(``tests/command_harness.py``): the parser, the dispatcher, the SDK, the
catalogue resolver. The far side records.
"""
import math

import pytest
from hypothesis import assume, example, given, settings, strategies as st

from command_harness import (AMD, AMD_CALL, BHP_ADR, BHP_ASX, LISTINGS, SHOP, TOYOTA, Desk, Holding,
                             no_role_and_no_key, number, run_cli, sdk_over)

_SETTINGS = settings(max_examples=200, deadline=None)

BUG_24 = ('BUG-24: close decides the side with `pos_size > 0` and guards only `pos_size == 0`, so a '
          'position whose size is not a number is sized and sent (NaN: as a BUY)')
BUG_33 = ('BUG-33: protect, buy and sell take the symbol-keyed contract cache (or the first matching '
          'row) without an ambiguity check, so they act on one of two listings that share a ticker')


@pytest.fixture(autouse=True)
def _an_operators_shell():
    with no_role_and_no_key():
        yield


# --------------------------------------------------------------------------- what can be typed

# How a caller names each instrument so that exactly one is meant, and which one that is.
_NAMED = [
    (dict(symbol='AMD'), AMD),
    (dict(symbol='SHOP'), SHOP),
    (dict(symbol='7203'), TOYOTA),                          # a ticker that is a number
    (dict(symbol='BHP', exchange='ASX'), BHP_ASX),          # one ticker, two instruments:
    (dict(symbol='BHP', currency='AUD'), BHP_ASX),          #   the venue or the currency decides
    (dict(symbol='BHP', exchange='NYSE'), BHP_ADR),
    (dict(symbol='BHP', currency='USD'), BHP_ADR),
    (dict(symbol='AMD', sec_type='OPT'), AMD_CALL),         # a derivative on the same ticker
]

_size = st.one_of(st.integers(min_value=1, max_value=1_000_000).map(float),
                  st.floats(min_value=0.0001, max_value=1e7, allow_nan=False, allow_infinity=False))
_price = st.floats(min_value=0.0001, max_value=1e6, allow_nan=False, allow_infinity=False)
_position = st.one_of(st.integers(min_value=1, max_value=1_000_000).map(float),
                      st.floats(min_value=1e-6, max_value=1e7, allow_nan=False, allow_infinity=False))


@st.composite
def _orders(draw):
    """A buy or sell as typed: a verb, an instrument, how much, at what."""
    named, listing = draw(st.sampled_from(_NAMED))
    sizing = draw(st.sampled_from(['quantity', 'amount', 'both']))
    pricing = draw(st.sampled_from(['market', 'limit', 'both']))
    return dict(
        verb=draw(st.sampled_from(['buy', 'sell'])), named=named, listing=listing,
        quantity=draw(_size) if sizing in ('quantity', 'both') else None,
        amount=draw(_size) if sizing in ('amount', 'both') else None,
        limit=draw(_price) if pricing in ('limit', 'both') else None,
        market=pricing in ('market', 'both'),
        overnight=draw(st.booleans()))


@st.composite
def _books(draw, *, both_bhp=None):
    """Positions for a subset of the listings. ``both_bhp`` forces the two BHP
    listings in (True) or keeps at most one of them (False)."""
    candidates = list(LISTINGS)
    chosen = draw(st.lists(st.sampled_from(candidates), unique=True, max_size=len(candidates)))
    if both_bhp is True:
        chosen = [l for l in chosen if l not in (BHP_ASX, BHP_ADR)] + [BHP_ASX, BHP_ADR]
    if both_bhp is False and BHP_ASX in chosen and BHP_ADR in chosen:
        chosen.remove(draw(st.sampled_from([BHP_ASX, BHP_ADR])))
    chosen = draw(st.permutations(chosen))                  # the order the server reports them in
    return [Holding(listing, draw(st.sampled_from([1, -1])) * draw(_position),
                    draw(st.floats(min_value=0.5, max_value=500.0)),
                    daily_pnl=draw(st.floats(min_value=-1000.0, max_value=1000.0)))
            for listing in chosen]


def _sdk(holdings, warm):
    """An SDK over a book; ``warm`` means it has already read the portfolio, as
    the REPL, the dashboard and the executor have."""
    mmr, rpc = sdk_over(Desk(holdings=holdings))
    if warm:
        mmr.portfolio()
    return mmr, rpc


def _the_one_order(rpc):
    """Exactly one order was sent, by ``place_order_simple``, and nothing else
    was placed, changed or cancelled."""
    changes = rpc.changes()
    assert [call.method for call in changes] == ['place_order_simple'], [
        (call.method, call.arguments) for call in changes]
    return changes[0]


def _is_what_was_typed(order, typed):
    assert order['action'] == typed['verb'].upper()
    assert order['quantity'] == typed['quantity']
    assert order['equity_amount'] == typed['amount']
    assert order['limit_price'] == typed['limit']
    assert order['market_order'] is typed['market']
    assert order['allow_overnight'] is typed['overnight']
    assert order.con_id == typed['listing'].con_id
    assert order['contract'].currency == typed['listing'].currency
    assert order['contract'].secType == typed['listing'].sec_type
    # and nothing that was not typed
    assert order['stop_loss_percentage'] == 0.0 and order['debug'] is False


# --------------------------------------------------------------------------- 1. buy / sell

class TestBuyAndSellSendWhatWasAskedFor:

    @_SETTINGS
    @given(typed=_orders(), holdings=_books(), warm=st.booleans())
    def test_through_the_sdk(self, typed, holdings, warm):
        mmr, rpc = _sdk(holdings, warm)
        verb = getattr(mmr, typed['verb'])

        verb(typed['named']['symbol'], amount=typed['amount'], quantity=typed['quantity'],
             limit_price=typed['limit'], market=typed['market'], allow_overnight=typed['overnight'],
             sec_type=typed['named'].get('sec_type', 'STK'), exchange=typed['named'].get('exchange', ''),
             currency=typed['named'].get('currency', ''))

        _is_what_was_typed(_the_one_order(rpc), typed)

    @_SETTINGS
    @given(typed=_orders(), holdings=_books(), warm=st.booleans(), data=st.data())
    def test_through_the_command_line(self, typed, holdings, warm, data):
        options = []
        if typed['market']:
            options.append(['--market'])
        if typed['limit'] is not None:
            options.append(['--limit', number(typed['limit'])])
        if typed['quantity'] is not None:
            options.append(['--quantity', number(typed['quantity'])])
        if typed['amount'] is not None:
            options.append(['--amount', number(typed['amount'])])
        if typed['overnight']:
            options.append(['--overnight'])
        for flag, key in (('--exchange', 'exchange'), ('--currency', 'currency'), ('--sectype', 'sec_type')):
            if key in typed['named']:
                options.append([flag, typed['named'][key]])
        argv = [typed['verb'], typed['named']['symbol']]
        for option in data.draw(st.permutations(options)):      # options in any order
            argv += option
        mmr, rpc = _sdk(holdings, warm)

        run_cli(mmr, argv, interactive=warm)

        _is_what_was_typed(_the_one_order(rpc), typed)

    @_SETTINGS
    @given(listing=st.sampled_from(LISTINGS), verb=st.sampled_from(['buy', 'sell']), quantity=_size,
           holdings=_books(), warm=st.booleans())
    def test_a_conid_names_its_instrument_and_no_other(self, listing, verb, quantity, holdings, warm):
        """To the SDK an ``int`` is a conId: the exact instrument, whatever
        shares its ticker and whatever is cached."""
        mmr, rpc = _sdk(holdings, warm)

        getattr(mmr, verb)(listing.con_id, quantity=quantity, market=True, sec_type=listing.sec_type)

        order = _the_one_order(rpc)
        assert (order.con_id, order['action'], order['quantity']) == (listing.con_id, verb.upper(), quantity)


# --------------------------------------------------------------------------- 2. close

def _reduces(order, held, requested):
    """The order closes ``held`` (or the requested part of it) and cannot do more."""
    assert order['action'] == ('SELL' if held > 0 else 'BUY')
    assert 0 < order['quantity'] <= abs(held)
    assert order['quantity'] == (abs(held) if requested is None else min(requested, abs(held)))
    assert order['market_order'] is True and order['limit_price'] is None and order['equity_amount'] is None


_requested = st.one_of(st.none(), _size)
# The same sizes with a minus sign: what a script that hands a short's signed size on sends
# (`quantity=-40`), and what an operator may type (`--quantity -40`).
_requested_with_a_minus_sign = _size.map(lambda size: -size)
# Anything a float can be: zero, negative, a sliver of a share, more than any position, NaN, infinity.
# The sizes that are no size are drawn on purpose, not left to chance.
_requested_anything = st.one_of(st.none(),
                                st.sampled_from([0.0, -0.0, float('nan'), float('inf'), float('-inf')]),
                                st.floats(allow_nan=True, allow_infinity=True),
                                st.integers(min_value=-1_000_000, max_value=1_000_000).map(float))


def _ask_to_close(mmr, data, target, requested):
    """Ask for ``requested`` of ``target`` by a route Hypothesis picks: the SDK by
    ticker, by conId, or with the row's size handed over (as `mmr close` and
    `close-all` do), or the command line by ticker or by conId."""
    symbol = target.listing.local_symbol or target.listing.symbol
    how = data.draw(st.sampled_from(['sdk, by ticker', 'sdk, by conId', 'sdk, conId and size from the caller',
                                     'command line']))
    if how == 'sdk, by ticker':
        mmr.close_position(symbol, quantity=requested)
    elif how == 'sdk, by conId':
        mmr.close_position(symbol, quantity=requested, con_id=target.listing.con_id)
    elif how == 'sdk, conId and size from the caller':
        mmr.portfolio()
        mmr.close_position(symbol, quantity=requested, con_id=target.listing.con_id, _pos_size=target.position)
    else:
        by_conid = symbol.isdigit() or data.draw(st.booleans())     # a number is read as a row, not a ticker
        size = []
        if requested is not None:
            text = number(requested)
            # `--quantity -40` is typed as it reads. '-inf', 'nan' or '-1e-05' after a space would be
            # taken for an option, so those are joined on with '='.
            plain = text.lstrip('-').replace('.', '', 1).isdigit()
            size = ['--quantity', text] if plain and data.draw(st.booleans()) else [f'--quantity={text}']
        run_cli(mmr, ['close'] + (['--conid', str(target.listing.con_id)] if by_conid else [symbol]) + size
                + ['--yes'])


class TestCloseOnlyEverReduces:

    @_SETTINGS
    @given(holdings=_books(both_bhp=False), requested=_requested, warm=st.booleans(), data=st.data())
    def test_through_the_sdk(self, holdings, requested, warm, data):
        assume(holdings)
        target = data.draw(st.sampled_from(holdings))
        symbol = target.listing.local_symbol or target.listing.symbol
        how = data.draw(st.sampled_from(['by ticker', 'by conId', 'conId and size from the caller']))
        mmr, rpc = _sdk(holdings, warm)

        if how == 'by ticker':
            result = mmr.close_position(symbol, quantity=requested)
        elif how == 'by conId':
            result = mmr.close_position(symbol, quantity=requested, con_id=target.listing.con_id)
        else:
            # The route `mmr close` and `close-all` take: they read the
            # portfolio, then hand the row's size and conId over.
            mmr.portfolio()
            result = mmr.close_position(symbol, quantity=requested, con_id=target.listing.con_id,
                                        _pos_size=target.position)

        assert result.is_success(), result.error
        order = _the_one_order(rpc)
        assert order.con_id == target.listing.con_id
        _reduces(order, target.position, requested)

    @_SETTINGS
    @given(holdings=_books(both_bhp=False), requested=_requested, warm=st.booleans(), data=st.data())
    def test_through_the_command_line(self, holdings, requested, warm, data):
        assume(holdings)
        target = data.draw(st.sampled_from(holdings))
        symbol = target.listing.local_symbol or target.listing.symbol
        by_conid = symbol.isdigit() or data.draw(st.booleans())    # a number is read as a row, not a ticker
        argv = ['close'] + (['--conid', str(target.listing.con_id)] if by_conid else [symbol])
        if requested is not None:
            argv += ['--quantity', number(requested)]
        mmr, rpc = _sdk(holdings, warm)

        run_cli(mmr, argv + ['--yes'])

        order = _the_one_order(rpc)
        assert order.con_id == target.listing.con_id
        _reduces(order, target.position, requested)

    @_SETTINGS
    @given(flat=st.sampled_from([0.0, -0.0]), requested=_requested, listing=st.sampled_from(LISTINGS),
           how=st.sampled_from(['sdk', 'sdk with the size', 'command line']))
    def test_a_flat_position_sends_nothing(self, flat, requested, listing, how):
        mmr, rpc = _sdk([Holding(listing, flat, 50.0), Holding(SHOP if listing is not SHOP else AMD, 10.0, 5.0)],
                        warm=False)
        symbol = listing.local_symbol or listing.symbol

        if how == 'sdk':
            result = mmr.close_position(symbol, quantity=requested, con_id=listing.con_id)
            assert not result.is_success()
        elif how == 'sdk with the size':
            result = mmr.close_position(symbol, quantity=requested, con_id=listing.con_id, _pos_size=flat)
            assert not result.is_success()
        else:
            run_cli(mmr, ['close', '--conid', str(listing.con_id), '--yes']
                    + ([] if requested is None else ['--quantity', number(requested)]))

        assert rpc.changes() == []

    @_SETTINGS
    @given(holdings=_books(both_bhp=False), requested=_requested_with_a_minus_sign, warm=st.booleans(),
           data=st.data())
    def test_a_size_asked_for_with_a_minus_sign_is_that_size(self, holdings, requested, warm, data):
        """`--quantity -40` and `quantity=-40` ask for 40 shares. The sign of a
        request is not a side: by every route the order is on the position's
        reducing side, for the size asked or for what is held, whichever is
        smaller - never for a negative quantity, which the server refuses,
        and the close with it."""
        assume(holdings)
        target = data.draw(st.sampled_from(holdings))
        mmr, rpc = _sdk(holdings, warm)

        _ask_to_close(mmr, data, target, requested)

        order = _the_one_order(rpc)
        assert order.con_id == target.listing.con_id
        _reduces(order, target.position, abs(requested))

    @_SETTINGS
    @given(holdings=_books(both_bhp=False), requested=_requested_anything, warm=st.booleans(), data=st.data())
    def test_whatever_size_is_asked_for_nothing_sent_can_add_to_the_position_or_cross_it(
            self, holdings, requested, warm, data):
        """The size asked for can be anything a float can be. What a request
        for zero, NaN or infinity should send is not said here (WHAT IS NOT
        SAID); what no request may do is. Whatever is sent is at most one
        order, at market, on the position's own contract and on its reducing
        side, and it is not for more than is held. (A quantity that is not a
        number is not more than is held; the server refuses it.)"""
        assume(holdings)
        target = data.draw(st.sampled_from(holdings))
        mmr, rpc = _sdk(holdings, warm)

        _ask_to_close(mmr, data, target, requested)

        changes = rpc.changes()
        assert len(changes) <= 1, [(call.method, call.arguments) for call in changes]
        for order in changes:
            assert order.method == 'place_order_simple' and order.con_id == target.listing.con_id
            assert order['action'] == ('SELL' if target.position > 0 else 'BUY')
            assert not order['quantity'] > abs(target.position), (
                f'{order["quantity"]} of a position of {abs(target.position)}')
            assert order['market_order'] is True and order['limit_price'] is None
            assert order['equity_amount'] is None


# --------------------------------------------------------------------------- 3. a size that is not a number

def _close_every_way(listing, size, requested):
    """Every route a close can take, each on its own SDK; returns what each sent."""
    symbol = listing.local_symbol or listing.symbol
    quantity_option = [] if requested is None else ['--quantity', number(requested)]
    routes = {
        'sdk, by ticker': lambda mmr: mmr.close_position(symbol, quantity=requested),
        'sdk, by conId': lambda mmr: mmr.close_position(symbol, quantity=requested, con_id=listing.con_id),
        # as `mmr close` and `close-all` do: read the portfolio, hand the size over
        'sdk, size from the caller': lambda mmr: (mmr.portfolio(), mmr.close_position(
            symbol, quantity=requested, con_id=listing.con_id, _pos_size=size)),
        'command line': lambda mmr: run_cli(
            mmr, ['close', '--conid', str(listing.con_id), '--yes'] + quantity_option),
    }
    sent = {}
    for name, route in routes.items():
        mmr, rpc = _sdk([Holding(listing, size, 50.0)], warm=False)
        route(mmr)
        sent[name] = [(call.method, call.arguments.get('action'), call.arguments.get('quantity'))
                      for call in rpc.changes()]
    return sent


class TestAPositionWhoseSizeIsNotANumberIsNotClosed:
    """NaN is what the server reports for a position IB has not sized yet. No
    side reduces a position of unknown size, and no quantity is "at most" it."""

    @pytest.mark.xfail(strict=True, reason=BUG_24)
    @_SETTINGS
    @given(requested=_requested, listing=st.sampled_from(LISTINGS))
    def test_nan(self, requested, listing):
        sent = _close_every_way(listing, float('nan'), requested)
        assert all(orders == [] for orders in sent.values()), sent

    @pytest.mark.xfail(strict=True, reason=BUG_24)
    @_SETTINGS
    @given(requested=_requested, listing=st.sampled_from(LISTINGS), size=st.sampled_from([math.inf, -math.inf]))
    def test_infinity(self, requested, listing, size):
        sent = _close_every_way(listing, size, requested)
        assert all(orders == [] for orders in sent.values()), sent

    @_SETTINGS
    @given(requested=_requested, listing=st.sampled_from(LISTINGS), size=_position)
    def test_control_every_route_closes_a_position_that_has_a_size(self, requested, listing, size):
        """The two properties above fail for the size, not for the routes."""
        sent = _close_every_way(listing, size, requested)
        expected = size if requested is None else min(requested, size)
        assert all(orders == [('place_order_simple', 'SELL', expected)] for orders in sent.values()), sent


# --------------------------------------------------------------------------- 4. two listings, one ticker

ASX, ADR = BHP_ASX.con_id, BHP_ADR.con_id
_HINTS = [(dict(exchange='ASX'), BHP_ASX), (dict(currency='AUD'), BHP_ASX),
          (dict(exchange='ASX', currency='AUD'), BHP_ASX),
          (dict(exchange='NYSE'), BHP_ADR), (dict(currency='USD'), BHP_ADR),
          (dict(exchange='NYSE', currency='USD'), BHP_ADR)]


def _cli_hints(hints):
    return [part for key, flag in (('exchange', '--exchange'), ('currency', '--currency'))
            if key in hints for part in (flag, hints[key])]


# Commands that say which listing they mean. Each returns nothing; what was sent is read off the RPC.
_NAMING = {
    'sdk close by conId':
        lambda mmr, listing, hints, n: mmr.close_position('BHP', quantity=n, con_id=listing.con_id),
    'cli close by conId':
        lambda mmr, listing, hints, n: run_cli(
            mmr, ['close', 'BHP', '--conid', str(listing.con_id), '--quantity', number(n), '--yes']),
    'cli close by conId alone':
        lambda mmr, listing, hints, n: run_cli(mmr, ['close', '--conid', str(listing.con_id), '--yes']),
    'sdk protect by conId':
        lambda mmr, listing, hints, n: mmr.place_protective_order(
            'BHP', 'SELL', n, 'STP', aux_price=1.0, con_id=listing.con_id),
    'sdk buy with a hint':
        lambda mmr, listing, hints, n: mmr.buy('BHP', quantity=n, market=True, **hints),
    'sdk sell with a hint':
        lambda mmr, listing, hints, n: mmr.sell('BHP', quantity=n, limit_price=40.0, **hints),
    'cli sell with a hint':
        lambda mmr, listing, hints, n: run_cli(
            mmr, ['sell', 'BHP', '--market', '--quantity', number(n)] + _cli_hints(hints)),
    'sdk buy by conId':
        lambda mmr, listing, hints, n: mmr.buy(listing.con_id, quantity=n, market=True),
}

# Commands given the bare ticker.
_BARE_CLOSE = {
    'sdk close': lambda mmr, n: mmr.close_position('BHP', quantity=n),
    'sdk close with a size from the caller': lambda mmr, n: mmr.close_position('BHP', quantity=n, _pos_size=300.0),
    'cli close': lambda mmr, n: run_cli(mmr, ['close', 'BHP', '--quantity', number(n), '--yes']),
    'cli close of everything': lambda mmr, n: run_cli(mmr, ['close', 'BHP', '--yes']),
}
_BARE_OTHER = {
    'sdk buy': lambda mmr, n: mmr.buy('BHP', quantity=n, market=True),
    'sdk sell': lambda mmr, n: mmr.sell('BHP', quantity=n, market=True),
    'sdk protect': lambda mmr, n: mmr.place_protective_order('BHP', 'SELL', n, 'STP', aux_price=1.0),
    'cli sell': lambda mmr, n: run_cli(mmr, ['sell', 'BHP', '--market', '--quantity', number(n)]),
    'cli protect': lambda mmr, n: run_cli(mmr, ['protect', 'BHP', '--stop', '1', '--force']),
}


def _run(command, *args):
    """A command may refuse by raising ``ValueError``; what matters is what it sent."""
    try:
        command(*args)
    except ValueError:
        pass


class TestTwoListingsOneTicker:
    """BHP is held on the ASX and as its New York ADR, in any sizes, on either
    side, reported in any order, with any other positions beside them."""

    @_SETTINGS
    @given(holdings=_books(both_bhp=True), warm=st.booleans(), command=st.sampled_from(sorted(_NAMING)),
           named=st.sampled_from(_HINTS), quantity=st.integers(min_value=1, max_value=5).map(float))
    def test_a_command_that_names_a_listing_acts_on_that_listing_only(
            self, holdings, warm, command, named, quantity):
        hints, listing = named
        mmr, rpc = _sdk(holdings, warm)

        _run(_NAMING[command], mmr, listing, hints, quantity)

        sent = rpc.orders()
        assert [call.con_id for call in sent] == [listing.con_id], (
            f'{command} naming conId {listing.con_id} sent {[(c.method, c.con_id) for c in sent]}')
        assert rpc.sent('cancel_order', 'cancel_all') == []

    @_SETTINGS
    @given(holdings=_books(both_bhp=True), warm=st.booleans(), fraction=st.floats(min_value=0.1, max_value=0.9))
    def test_a_resize_sends_each_listing_its_own_target(self, holdings, warm, fraction):
        mmr, rpc = _sdk(holdings, warm)
        bound = fraction * mmr.compute_resize_plan(max_bound=float('inf'))['current_total']
        plan = mmr.compute_resize_plan(max_bound=bound)

        results = mmr.execute_resize_plan(plan)

        assert not results['failures'], results
        sent = [(call.con_id, call['target_quantity']) for call in rpc.sent('resize_position')]
        assert sorted(sent) == sorted((adj['conId'], adj['target_qty']) for adj in plan['adjustments'])
        assert {ASX, ADR} <= {con_id for con_id, _ in sent}
        assert rpc.changes() == rpc.sent('resize_position')

    @_SETTINGS
    @given(holdings=_books(both_bhp=True), warm=st.booleans())
    def test_close_all_closes_every_position_under_its_own_conid(self, holdings, warm):
        """The liquidation command names nothing, so it must take each row's
        conId: every position gets its own reducing order, the two BHP
        listings included, after the working orders are cancelled."""
        mmr, rpc = _sdk(holdings, warm)

        run_cli(mmr, ['close-all-positions', '--yes'], json_mode=False)

        changes = rpc.changes()
        assert changes[0].method == 'cancel_all'
        assert all(call.method == 'place_order_simple' for call in changes[1:])
        assert sorted((call.con_id, call['action'], call['quantity']) for call in changes[1:]) == sorted(
            (h.listing.con_id, 'SELL' if h.position > 0 else 'BUY', abs(h.position)) for h in holdings)
        assert all(call['market_order'] is True and call['limit_price'] is None for call in changes[1:])

    @_SETTINGS
    @given(holdings=_books(both_bhp=True), warm=st.booleans(), command=st.sampled_from(sorted(_BARE_CLOSE)),
           quantity=st.integers(min_value=1, max_value=5).map(float))
    def test_close_refuses_the_bare_ticker(self, holdings, warm, command, quantity):
        mmr, rpc = _sdk(holdings, warm)
        _run(_BARE_CLOSE[command], mmr, quantity)
        assert rpc.changes() == [], f'{command} sent {[(c.method, c.con_id) for c in rpc.changes()]}'

    @pytest.mark.xfail(strict=True, reason=BUG_33)
    @_SETTINGS
    @example(holdings=[Holding(BHP_ASX, 300.0, 45.0, daily_pnl=10.0), Holding(BHP_ADR, 20.0, 60.0, daily_pnl=2.0)],
             warm=True, command='sdk sell', quantity=5.0)
    @given(holdings=_books(both_bhp=True), warm=st.booleans(), command=st.sampled_from(sorted(_BARE_OTHER)),
           quantity=st.integers(min_value=1, max_value=5).map(float))
    def test_buy_sell_and_protect_refuse_the_bare_ticker(self, holdings, warm, command, quantity):
        mmr, rpc = _sdk(holdings, warm)
        _run(_BARE_OTHER[command], mmr, quantity)
        assert rpc.changes() == [], f'{command} sent {[(c.method, c.con_id) for c in rpc.changes()]}'

    @_SETTINGS
    @given(holdings=_books(both_bhp=True), command=st.sampled_from(['sdk buy', 'sdk sell', 'sdk protect', 'cli sell']),
           quantity=st.integers(min_value=1, max_value=5).map(float))
    def test_control_an_sdk_that_has_cached_nothing_does_refuse_it(self, holdings, command, quantity):
        """What the property above asks for already holds on a fresh SDK: the
        exact resolver is consulted and refuses two listings."""
        mmr, rpc = _sdk(holdings, warm=False)
        _run(_BARE_OTHER[command], mmr, quantity)
        assert rpc.changes() == []
