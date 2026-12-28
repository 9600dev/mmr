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
         The security type is part of the instrument: an order typed for a
         derivative is not sent for the stock of the same name, nor a stock
         order for whatever else the SDK has cached under that name.
      2. `close` never adds to a position and never takes it through zero: the
         order is on the reducing side, for no more than is held, at market,
         on the position's own contract. A flat position sends nothing.
         The size asked for may carry a minus sign (`--quantity -40`, or
         `quantity=-40` from a script that hands a short's size on): it is
         the same request, and the side is still the position's.
         Nor does it matter which of the server's two reads lists the
         position. `mmr close` looks in the portfolio summary and, when that
         has no row for what was typed, in the positions read; a position
         IB has reported and not yet valued is only in the second.
      3. A position whose size is not a number sends nothing.      (BUG-24)
      4. When two open positions share a ticker, a command acts on the
         listing its caller named and on no other, and a bare ticker is
         refused.                         (buy / sell / protect: BUG-33)
         The conId is the name. A close that names a conId which no open
         position carries sends nothing, whatever ticker is typed beside
         it and whether the number is another instrument or none at all.
      5. At the REPL, `close N` names a row of the numbered table that was
         shown last (`portfolio`, `positions`). What it sends, if
         anything, is the one reducing order, in full, for the position
         that row shows - in whatever order trader_service reported the
         positions and whichever read lists them. A number the table does
         not have sends nothing.           (NEW-WP-10-1, -2 and -3)

    The second half of 4 does not hold today. It is stated as it must be and
    marked ``xfail(strict)``; the fix makes the marker fail. (3 did not hold
    either, and was marked so, until BUG-24 was repaired: close decided the
    side with `pos_size > 0` and guarded only `pos_size == 0`, so a position
    whose size is not a number was sized and sent - NaN: as a BUY.)
    Nor does 5, in three situations: a position of the book is flat (the
    `portfolio` table leaves the row out and the row map counts it:
    NEW-WP-10-1); something that reads the book was typed between the
    table and the `close N` (every such read numbers the rows again:
    NEW-WP-10-2); the row is in the positions read alone and its ticker is
    also that of a position in the portfolio summary (the row map keeps
    the ticker, not the conId: NEW-WP-10-3). 5 is held over the books and
    sequences that have none of the three, and stated for each of the
    three with the same marker.

WHAT IS NOT SAID
    Nothing about how the SDK resolves a contract, which cache it reads or
    what a refusal is worded like - only what is sent, and that nothing is.
    Nothing about what the server then does with the order: that is the
    other properties in this directory.
    Nothing about WHAT a close sends when it is asked for a size that is no
    size: zero, NaN, infinity. 2 says what is sent for every request that is
    a number of shares, with either sign, below or above what is held. For
    the others the two routes do not agree today (`quantity=0` sends an
    order for 0 shares, which the server refuses, while `--quantity 0` is
    refused at once, by the owner's decision of 2026-12-28: it closed the
    whole position; NaN is passed on as NaN and left for the server to
    refuse; infinity closes everything), and for NaN and infinity the choice
    is the owner's (register, decision 13). What each route does today is pinned
    outside the spec: tests/test_cli_buy_sell_dispatch.py::
    TestARequestedSizeThatIsNoSize. What IS said of them here is the harm
    alone: whatever is asked for, nothing is sent that could add to the
    position or take it through zero.
    Nothing, yet, about three things that came to light when the books here
    were given positions that only the positions read lists (2026-12-10;
    none is in the register, each is in the package report and pinned as it
    stands in tests/test_cli_buy_sell_dispatch.py::
    TestWhatElseHappensTodayToAPositionOnlyThePositionsReadLists). Whether
    such a position is closed when it is a DERIVATIVE: it is refused today,
    and nothing is sent. Whether a bare ticker is refused when one of its
    two listings is in the summary and the other only in the positions
    read: today the listed one is closed. Whether `close-all-positions`,
    `protect` or ``MMR.close_position`` by itself sees such a position at
    all: they do not. For every one of them the harm is still said: what a
    close sends is one reducing order for a position the command named, for
    no more than that position holds.
    Nothing, in 5, about what a row number should MEAN once its table is
    no longer the last thing on the screen - keep the numbers of that
    table, or refuse a number that has gone stale. That is the owner's to
    decide. Under either answer no order goes out for a position another
    row shows, and that is what 5 says of it. Nor does 5 say that a row is
    closed when its ticker is the ticker of two positions (the number is
    then refused like the bare ticker of 4, or meets the case set aside
    just above), or when it is a derivative only the positions read lists.
    Nothing about the cards `portfolio` draws for a person, which show no
    numbers at all. Read as JSON, the same command lists numbered rows,
    and 5 reads those; the table as it is DRAWN is read outside the spec
    (tests/test_cli_buy_sell_dispatch.py::TestCloseSendsTheReducingOrder::
    test_the_number_typed_is_the_number_on_the_screen).

Everything on the near side of the RPC is production code
(``tests/command_harness.py``): the parser, the dispatcher, the SDK, the
catalogue resolver. The far side records.
"""
import contextlib
import io
import json
import math

import pytest
from hypothesis import assume, example, given, settings, strategies as st

from command_harness import (AMD, AMD_CALL, BHP_ADR, BHP_ASX, LISTINGS, SHOP, TOYOTA, Desk, Holding,
                             no_role_and_no_key, number, run_cli, sdk_over)
from command_harness import AMD_CFD, book_of
from command_harness import Listing

_SETTINGS = settings(max_examples=200, deadline=None)

BUG_33 = ('BUG-33: protect, buy and sell take the symbol-keyed contract cache (or the first matching '
          'row) without an ambiguity check, so they act on one of two listings that share a ticker')
NEW_WP_10_1 = ('NEW-WP-10-1: the `portfolio` table leaves a flat row out and numbers the rows it shows, while '
               'the map `close N` reads numbers every row, so `close N` closes the position ANOTHER row shows')
NEW_WP_10_2 = ('NEW-WP-10-2: every read of the portfolio or of the positions renumbers the rows `close N` '
               'reads, also a read that shows no numbered table (the second read of a `close`, a close itself, '
               'the card view), so a number read off the table on the screen closes another position')
NEW_WP_10_3 = ('NEW-WP-10-3: the row map keeps a row\'s TICKER, not its conId, so `close N` of a `positions` '
               'row whose ticker a second position shares closes that second position when the portfolio '
               'summary lists it alone')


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
    # The case the generators reach in fewer than one example in a hundred (see the pinned test below):
    # the AMD option is typed while the AMD stock is what the SDK has cached under that ticker.
    @example(typed=dict(verb='buy', named=dict(symbol='AMD', sec_type='OPT'), listing=AMD_CALL, quantity=1.0,
                        amount=None, limit=None, market=True, overnight=False),
             holdings=[Holding(AMD, 11.0, 150.0)], warm=True)
    @example(typed=dict(verb='sell', named=dict(symbol='AMD', sec_type='OPT'), listing=AMD_CALL, quantity=None,
                        amount=2500.0, limit=4.5, market=False, overnight=True),
             holdings=[Holding(SHOP, -40.0, 90.0), Holding(AMD, 11.0, 150.0)], warm=True)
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

    @pytest.mark.parametrize('route', ['sdk', 'command line'])
    @pytest.mark.parametrize('verb', ['buy', 'sell'])
    @pytest.mark.parametrize(('sec_type', 'cached', 'listing'), [
        ('OPT', AMD, AMD_CALL),         # the stock is cached; the option is typed
        (None, AMD_CFD, AMD),           # something that is not the stock is cached under its name; a stock is typed
        ('CFD', AMD, AMD_CFD),          # and the other way about
    ], ids=['the option, stock cached', 'a stock, cfd cached', 'the cfd, stock cached'])
    def test_pinned_the_security_type_is_part_of_the_instrument(self, sec_type, cached, listing, verb, route):
        """Pinned from the two properties above (policy 3). They can meet this
        only when one example has an SDK that has read the portfolio, the AMD
        stock in the book and an order naming the AMD option - fewer than one
        example in a hundred - so an SDK that ignored the security type
        whenever it had a contract cached under the ticker, and sent the
        STOCK for `buy AMD --sectype OPT`, passed this file in 4 runs of 53.

        The second case is one no generated book holds: a position that is
        not the stock and is filed under the stock's name (a CFD on it). The
        slip then turns a plain stock order into an order for that."""
        mmr, rpc = sdk_over(Desk(holdings=[Holding(cached, 11.0, 150.0), Holding(SHOP, -40.0, 90.0)],
                                 listings=LISTINGS + (AMD_CFD,)))
        mmr.portfolio()             # the REPL after `portfolio`; any script that has read the book
        typed = dict(verb=verb, listing=listing, quantity=3.0, amount=None, limit=None, market=True,
                     overnight=False)

        if route == 'sdk':
            hint = {} if sec_type is None else {'sec_type': sec_type}      # none typed: a stock, the default
            getattr(mmr, verb)('AMD', quantity=3.0, market=True, **hint)
        else:
            run_cli(mmr, [verb, 'AMD', '--market', '--quantity', '3']
                    + ([] if sec_type is None else ['--sectype', sec_type]), interactive=True)

        _is_what_was_typed(_the_one_order(rpc), typed)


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
    if listing.sec_type == 'STK':
        # The command line's second read: the row comes from the positions, because the summary has none.
        # (A derivative on this route is refused whatever its size - see WHAT IS NOT SAID - so it could not
        # tell a position with a size from one without.)
        routes['command line, the position only in the positions read'] = lambda mmr: (
            _only_the_positions_read_lists_them(mmr),
            run_cli(mmr, ['close', '--conid', str(listing.con_id), '--yes'] + quantity_option))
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

    @_SETTINGS
    @given(requested=_requested, listing=st.sampled_from(LISTINGS))
    def test_nan(self, requested, listing):
        sent = _close_every_way(listing, float('nan'), requested)
        assert all(orders == [] for orders in sent.values()), sent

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


# --------------------------------------------------------------------------- 2 and 4, whichever read lists the position
#
# Added 2026-12-10 (review round 2). `mmr close` reads the position from the
# portfolio summary and, when that has no row for what was typed, from the
# positions read. Every book above answers the two reads with the same
# holdings, so no property took the second route: with it deleted from the
# handler, or with the sign of a position read through it lost (a short closed
# by SELLING), every test in this file passed. The books below answer the
# positions read with every holding and the summary with only some - what the
# server reports between IB's position and the portfolio item that values it.

def _only_the_positions_read_lists_them(mmr):
    """IB has reported every position of this SDK's book and valued none of them."""
    for holding in book_of(mmr):
        holding.in_summary = False


@st.composite
def _books_ib_has_partly_valued(draw, *, both_bhp=None, bhp_in_summary=None):
    """``_books`` in which the portfolio summary lists only some of the holdings
    (drawn for each one; ``bhp_in_summary`` fixes it for the BHP listings).
    The positions read lists them all."""
    holdings = draw(_books(both_bhp=both_bhp))
    for holding in holdings:
        fixed = bhp_in_summary is not None and holding.listing in (BHP_ASX, BHP_ADR)
        holding.in_summary = bhp_in_summary if fixed else draw(st.booleans())
    return holdings


@st.composite
def _a_book_and_a_stock_in_it_that_the_summary_does_not_list(draw):
    holdings = draw(_books_ib_has_partly_valued(both_bhp=False))
    stocks = [holding for holding in holdings if holding.listing.sec_type == 'STK']
    assume(stocks)
    target = draw(st.sampled_from(stocks))
    target.in_summary = False
    return holdings, target


def _type_a_close(mmr, data, target, requested):
    """`mmr close` of ``target``, by ticker or by conId, the size typed either
    way the command line takes one."""
    symbol = target.listing.local_symbol or target.listing.symbol
    by_conid = symbol.isdigit() or data.draw(st.booleans())         # a number is read as a row, not a ticker
    size = []
    if requested is not None:
        text = number(requested)
        plain = text.lstrip('-').replace('.', '', 1).isdigit()      # '-inf', 'nan' or '1e-05' need the '='
        size = ['--quantity', text] if plain and data.draw(st.booleans()) else [f'--quantity={text}']
    run_cli(mmr, ['close'] + (['--conid', str(target.listing.con_id)] if by_conid else [symbol]) + size + ['--yes'])


class TestCloseWhicheverReadListsThePosition:
    """Statement 2 is about the position, not about which of the server's two
    reads reported it."""

    @_SETTINGS
    @given(book=_a_book_and_a_stock_in_it_that_the_summary_does_not_list(),
           requested=st.one_of(_requested, _requested_with_a_minus_sign), warm=st.booleans(), data=st.data())
    def test_a_position_only_the_positions_read_lists_is_closed_like_any_other(self, book, requested, warm, data):
        """Any book, any of its stocks, any size asked for with either sign, by
        ticker or by conId: one order, at market, on that position's contract
        and reducing side, for the size asked or for what is held, whichever
        is smaller."""
        holdings, target = book
        mmr, rpc = _sdk(holdings, warm)

        _type_a_close(mmr, data, target, requested)

        order = _the_one_order(rpc)
        assert order.con_id == target.listing.con_id
        _reduces(order, target.position, None if requested is None else abs(requested))

    @_SETTINGS
    @given(flat=st.sampled_from([0.0, -0.0]), requested=st.one_of(_requested, _requested_with_a_minus_sign),
           listing=st.sampled_from(LISTINGS), beside_it_in_the_summary=st.booleans(), data=st.data())
    def test_a_flat_position_only_the_positions_read_lists_sends_nothing(
            self, flat, requested, listing, beside_it_in_the_summary, data):
        target = Holding(listing, flat, 50.0, in_summary=False)
        beside_it = Holding(SHOP if listing is not SHOP else AMD, 10.0, 5.0, in_summary=beside_it_in_the_summary)
        mmr, rpc = _sdk([target, beside_it], warm=False)

        _type_a_close(mmr, data, target, requested)

        assert rpc.changes() == []

    @_SETTINGS
    @given(holdings=_books_ib_has_partly_valued(), requested=_requested_anything, warm=st.booleans(), data=st.data())
    def test_whatever_is_asked_of_whatever_book_nothing_sent_can_add_to_a_position_or_cross_it(
            self, holdings, requested, warm, data):
        """Any book at all: one BHP listing or both, each holding in the summary
        or only in the positions read, the derivative included. Any position
        in it, any route, any size a float can be. What a close sends is at
        most one order, at market, for a position the command named - by its
        conId or, failing that, one that carries the ticker - on that
        position's reducing side and for no more than that position holds."""
        assume(holdings)
        target = data.draw(st.sampled_from(holdings))
        symbol = target.listing.local_symbol or target.listing.symbol
        named = {holding.listing.con_id: holding.position for holding in holdings
                 if (holding.listing.local_symbol or holding.listing.symbol) == symbol}
        mmr, rpc = _sdk(holdings, warm)

        _ask_to_close(mmr, data, target, requested)

        changes = rpc.changes()
        assert len(changes) <= 1, [(call.method, call.arguments) for call in changes]
        for order in changes:
            assert order.method == 'place_order_simple' and order.con_id in named
            held = named[order.con_id]
            assert order['action'] == ('SELL' if held > 0 else 'BUY')
            assert not order['quantity'] > abs(held), f'{order["quantity"]} of a position of {abs(held)}'
            assert order['market_order'] is True and order['limit_price'] is None
            assert order['equity_amount'] is None

    @_SETTINGS
    @given(holdings=_books(both_bhp=False), requested=st.one_of(_requested, _requested_with_a_minus_sign),
           data=st.data())
    def test_a_caller_that_hands_over_the_size_and_no_conid_closes_the_position_it_names(
            self, holdings, requested, data):
        """A caller that has read the portfolio and passes a row's size on
        without its conId. The contract is then the SDK's to find, and it is
        the one the ticker names in the book - not whichever contract the SDK
        happens to hold."""
        assume(holdings)
        target = data.draw(st.sampled_from(holdings))
        mmr, rpc = _sdk(holdings, warm=True)

        result = mmr.close_position(target.listing.local_symbol or target.listing.symbol, quantity=requested,
                                    _pos_size=target.position)

        assert result.is_success(), result.error
        order = _the_one_order(rpc)
        assert order.con_id == target.listing.con_id
        _reduces(order, target.position, None if requested is None else abs(requested))


class TestTwoListingsOneTickerWhicheverReadListsThem:
    """Statement 4 for the same books. (A bare ticker with one listing in each
    read is the case WHAT IS NOT SAID sets aside.)"""

    @_SETTINGS
    @given(holdings=_books_ib_has_partly_valued(both_bhp=True, bhp_in_summary=False), warm=st.booleans(),
           command=st.sampled_from(sorted(_BARE_CLOSE)), quantity=st.integers(min_value=1, max_value=5).map(float))
    def test_close_refuses_the_bare_ticker_when_only_the_positions_read_lists_the_two(
            self, holdings, warm, command, quantity):
        mmr, rpc = _sdk(holdings, warm)
        _run(_BARE_CLOSE[command], mmr, quantity)
        assert rpc.changes() == [], f'{command} sent {[(c.method, c.con_id) for c in rpc.changes()]}'

    @_SETTINGS
    @given(holdings=_books_ib_has_partly_valued(both_bhp=True), warm=st.booleans(),
           command=st.sampled_from(['cli close by conId', 'cli close by conId alone']),
           listing=st.sampled_from([BHP_ASX, BHP_ADR]), quantity=st.integers(min_value=1, max_value=5).map(float))
    def test_a_close_by_conid_closes_that_listing_whichever_read_lists_it(
            self, holdings, warm, command, listing, quantity):
        held = next(holding.position for holding in holdings if holding.listing is listing)
        mmr, rpc = _sdk(holdings, warm)

        _NAMING[command](mmr, listing, {}, quantity)

        order = _the_one_order(rpc)
        assert order.con_id == listing.con_id
        _reduces(order, held, quantity if command == 'cli close by conId' else None)

    @_SETTINGS
    # The one case in which this property can see an SDK that closes by TICKER when the conId it was given is not
    # in the summary: `MMR.close_position('BHP', con_id=...)`, the named listing in the positions read alone and
    # the other one in the summary. The generators meet it in some runs and not in others (with that fallback
    # in the SDK every test of the package passed in 4 fresh-database runs of 7 at the third review, and in 8
    # of 10 when the item was closed), so it is given: in both directions, the other listing long and short.
    @example(holdings=[Holding(BHP_ADR, 20.0, 60.0), Holding(BHP_ASX, 300.0, 45.0, in_summary=False)],
             warm=False, command='sdk close by conId', named=(dict(exchange='ASX'), BHP_ASX), quantity=5.0)
    @example(holdings=[Holding(BHP_ASX, 300.0, 45.0, daily_pnl=10.0), Holding(AMD, 11.0, 150.0, daily_pnl=5.0),
                       Holding(BHP_ADR, -20.0, 60.0, in_summary=False)],
             warm=True, command='sdk close by conId', named=(dict(currency='USD'), BHP_ADR), quantity=1.0)
    @example(holdings=[Holding(BHP_ASX, 300.0, 45.0, in_summary=False), Holding(BHP_ADR, -20.0, 60.0)],
             warm=True, command='sdk close by conId', named=(dict(exchange='ASX', currency='AUD'), BHP_ASX),
             quantity=3.0)
    @given(holdings=_books_ib_has_partly_valued(both_bhp=True), warm=st.booleans(),
           command=st.sampled_from(sorted(_NAMING)), named=st.sampled_from(_HINTS),
           quantity=st.integers(min_value=1, max_value=5).map(float))
    def test_a_command_that_names_a_listing_never_acts_on_the_other_one(
            self, holdings, warm, command, named, quantity):
        """Whichever read lists either of them. (Whether the named listing is
        acted on at all is said above for `close` on the command line; the
        SDK's own close does not see a position the summary does not list.)"""
        hints, listing = named
        mmr, rpc = _sdk(holdings, warm)

        _run(_NAMING[command], mmr, listing, hints, quantity)

        sent = rpc.orders()
        assert len(sent) <= 1 and {call.con_id for call in sent} <= {listing.con_id}, (
            f'{command} naming conId {listing.con_id} sent {[(c.method, c.con_id) for c in sent]}')
        assert rpc.sent('cancel_order', 'cancel_all') == []

    @pytest.mark.parametrize('warm', [False, True], ids=['fresh-sdk', 'after-portfolio'])
    @pytest.mark.parametrize('other_is', [20.0, -20.0], ids=['the other one long', 'the other one short'])
    @pytest.mark.parametrize(('named', 'other'), [(BHP_ASX, BHP_ADR), (BHP_ADR, BHP_ASX)],
                             ids=['the asx listing is named', 'the adr is named'])
    def test_pinned_the_sdk_asked_for_a_listing_the_summary_does_not_list_does_not_close_the_one_it_does(
            self, named, other, other_is, warm):
        """Pinned from the property above (policy 3), which finds it in some
        runs only. The SDK's own close reads the portfolio summary. Asked for
        one BHP listing by its conId while IB has valued only the OTHER one,
        it finds no row under that conId - and the row it does have under
        the ticker is not what was named. Whatever it then does, no order
        goes out for the listing in the summary: with a fallback to the
        ticker it sold (or, of a short, bought) that one in full."""
        holdings = [Holding(other, other_is, 60.0, daily_pnl=2.0), Holding(AMD, 11.0, 150.0, daily_pnl=5.0),
                    Holding(named, 300.0, 45.0, in_summary=False)]
        mmr, rpc = _sdk(holdings, warm)

        mmr.close_position('BHP', con_id=named.con_id)

        sent = rpc.changes()
        assert {call.con_id for call in sent} <= {named.con_id} and len(sent) <= 1, (
            f'asked for conId {named.con_id}; sent {[(c.method, c.con_id) for c in sent]}')


# --------------------------------------------------------------------------- 4, by conId: a conId no position carries
#
# Added 2026-12-13 (the two items the third review left open). Every command
# above that names a conId names one that IS held: `_NAMING` takes it from a
# BHP listing of the book. An SDK, or a command line, that closed by TICKER
# whenever the conId it was given found no position - an order for a position
# the conId did not name - therefore passed this file: in every run, when the
# fallback was the command line's; in most runs, when it was the SDK's (in
# the others the property above happened on the case now given on it).

_NO_INSTRUMENT = st.integers(min_value=1, max_value=2_000_000_000).filter(
    lambda con_id: con_id not in {listing.con_id for listing in LISTINGS + (AMD_CFD,)})


@st.composite
def _a_book_and_a_conid_none_of_its_positions_carries(draw):
    """Any book - each holding in the summary or only in the positions read -
    and a conId that is not the conId of any of its positions: an instrument
    of the catalogue that is not held (the other BHP listing while one is
    held; the option on a stock that is), a number one off a conId that is
    held (a slip of the finger), or a number that is no instrument at all.
    Beside it: the ticker of a position of the book, the ticker of any
    instrument, a ticker nobody has, or none."""
    holdings = draw(_books_ib_has_partly_valued())
    held = {holding.listing.con_id for holding in holdings}
    numbers = [_NO_INSTRUMENT.filter(lambda con_id: con_id not in held)]
    not_held = [listing.con_id for listing in LISTINGS if listing.con_id not in held]
    if not_held:
        numbers.append(st.sampled_from(not_held))
    one_off = sorted({con_id + slip for con_id in held for slip in (1, -1)} - held)
    if one_off:
        numbers.append(st.sampled_from(one_off))
    # Added 2026-12-14 (second round of the follow-up). "No OPEN position carries it" is true of three more
    # kinds of number, none of which the lines above can draw. The conId of a position of the book that is
    # FLAT: closed earlier, the row still reported, at zero - in half of the books one or more of the
    # positions are. The number 0, the one number that "was a conId given?", asked as a test for truth, tells
    # apart from every other. And the conId of a position of the book with a minus sign: the sign of a size
    # is dropped (statement 2), a conId's is not.
    if holdings and draw(st.booleans()):
        closed_earlier = sorted(draw(st.sets(st.sampled_from(range(len(holdings))), min_size=1)))
        for at in closed_earlier:
            holdings[at].position = draw(st.sampled_from([0.0, -0.0]))
        numbers.append(st.sampled_from(sorted(holdings[at].listing.con_id for at in closed_earlier)))
    numbers.append(st.just(0))
    if held:
        numbers.append(st.sampled_from(sorted(-con_id for con_id in held)))
    tickers = sorted({holding.listing.local_symbol or holding.listing.symbol for holding in holdings}
                     | {listing.local_symbol or listing.symbol for listing in LISTINGS} | {'NOSUCH'})
    # Added 2026-12-14: or, beside it, a ROW NUMBER. Typed alone at the REPL a number names a row of the last
    # table (statement 5); beside a conId it is no more a second name than a ticker is.
    tickers += ['1', '2', '3']
    return holdings, draw(st.one_of(numbers)), draw(st.one_of(st.none(), st.sampled_from(tickers)))


def _typed_size(requested, joined):
    """`--quantity` as the command line takes it; nothing when the whole position is meant."""
    if requested is None:
        return []
    text = number(requested)
    plain = text.lstrip('-').replace('.', '', 1).isdigit()          # '-inf', 'nan' or '1e-05' need the '='
    return ['--quantity', text] if plain and not joined else [f'--quantity={text}']


class TestAConIdThatNoOpenPositionCarries:
    """4: the conId is the name, and a name that finds nothing is not replaced
    by the ticker beside it."""

    @_SETTINGS
    # The review's cases, every run. A ticker that is held ONCE, beside a number that is no instrument and
    # beside a real listing that is not held: the SDK with the fallback sold the 11 AMD and bought the 40 SHOP,
    # the command line with it sold the 11 AMD.
    @example(case=([Holding(AMD, 11.0, 150.0), Holding(SHOP, -40.0, 90.0)], AMD.con_id + 1, 'AMD'),
             requested=None, warm=False, route='sdk', joined=False)
    @example(case=([Holding(AMD, 11.0, 150.0), Holding(SHOP, -40.0, 90.0)], AMD_CALL.con_id, 'SHOP'),
             requested=None, warm=True, route='sdk', joined=False)
    @example(case=([Holding(AMD, 11.0, 150.0), Holding(SHOP, -40.0, 90.0)], BHP_ASX.con_id, 'AMD'),
             requested=None, warm=False, route='command line', joined=False)
    # The same through the command line's second read: the ticker is that of a position only the positions
    # read lists.
    @example(case=([Holding(AMD, 11.0, 150.0), Holding(SHOP, -40.0, 90.0, in_summary=False)], AMD.con_id + 1,
                   'SHOP'), requested=4.0, warm=True, route='repl', joined=True)
    # And the listing that is NOT held of a ticker whose other listing is: the ticker and the conId agree on
    # the name, and the position under that name is not the one the conId names.
    @example(case=([Holding(BHP_ADR, -20.0, 60.0), Holding(AMD, 11.0, 150.0)], BHP_ASX.con_id, 'BHP'),
             requested=None, warm=True, route='sdk', joined=False)
    @example(case=([Holding(BHP_ASX, 300.0, 45.0, in_summary=False)], BHP_ADR.con_id, 'BHP'),
             requested=None, warm=False, route='command line', joined=False)
    # Added 2026-12-14 (second round of the follow-up): the numbers the book of this property did not have.
    # With the ticker's open row taken whenever the row the conId found was FLAT, or whenever the conId was 0,
    # every test passed, and `close AMD --conid <SHOP's, flat>` and `close AMD --conid 0` each sold the 11 AMD.
    #
    # SHOP was closed earlier - its row is still reported, at zero - and AMD is long 11:
    @example(case=([Holding(AMD, 11.0, 150.0), Holding(SHOP, 0.0, 90.0)], SHOP.con_id, 'AMD'),
             requested=None, warm=False, route='sdk', joined=False)
    @example(case=([Holding(AMD, 11.0, 150.0), Holding(SHOP, 0.0, 90.0)], SHOP.con_id, 'AMD'),
             requested=None, warm=True, route='command line', joined=False)
    @example(case=([Holding(AMD, 11.0, 150.0), Holding(SHOP, -0.0, 90.0)], SHOP.con_id, 'AMD'),
             requested=5.0, warm=True, route='repl', joined=True)
    # One ticker, two listings, one of them flat: BHP on the ASX was closed earlier and the ADR is short 20.
    # The ticker beside the conId is right, and the position under it is not the one the conId names ...
    @example(case=([Holding(BHP_ASX, 0.0, 45.0), Holding(BHP_ADR, -20.0, 60.0), Holding(AMD, 11.0, 150.0)],
                   BHP_ASX.con_id, 'BHP'), requested=None, warm=False, route='sdk', joined=False)
    @example(case=([Holding(BHP_ASX, 0.0, 45.0), Holding(BHP_ADR, -20.0, 60.0), Holding(AMD, 11.0, 150.0)],
                   BHP_ASX.con_id, 'BHP'), requested=None, warm=True, route='command line', joined=False)
    # ... nor is it with no ticker beside the conId at all: the flat row's own ticker is the ADR's as well.
    @example(case=([Holding(BHP_ASX, 0.0, 45.0), Holding(BHP_ADR, -20.0, 60.0), Holding(AMD, 11.0, 150.0)],
                   BHP_ASX.con_id, None), requested=None, warm=True, route='sdk', joined=False)
    @example(case=([Holding(BHP_ASX, 0.0, 45.0), Holding(BHP_ADR, -20.0, 60.0), Holding(AMD, 11.0, 150.0)],
                   BHP_ASX.con_id, None), requested=None, warm=False, route='command line', joined=False)
    # The same when the flat row is one that only the positions read still lists.
    @example(case=([Holding(BHP_ASX, 0.0, 45.0, in_summary=False), Holding(BHP_ADR, -20.0, 60.0)], BHP_ASX.con_id,
                   'BHP'), requested=None, warm=False, route='command line', joined=False)
    @example(case=([Holding(BHP_ASX, -0.0, 45.0, in_summary=False), Holding(BHP_ADR, -20.0, 60.0)], BHP_ASX.con_id,
                   None), requested=3.0, warm=True, route='repl', joined=False)
    # 0 beside a ticker that is held once: long, and short.
    @example(case=([Holding(AMD, 11.0, 150.0), Holding(SHOP, -40.0, 90.0)], 0, 'AMD'),
             requested=None, warm=False, route='sdk', joined=False)
    @example(case=([Holding(AMD, 11.0, 150.0), Holding(SHOP, -40.0, 90.0)], 0, 'AMD'),
             requested=None, warm=False, route='command line', joined=False)
    @example(case=([Holding(AMD, 11.0, 150.0), Holding(SHOP, -40.0, 90.0)], 0, 'SHOP'),
             requested=4.0, warm=True, route='repl', joined=True)
    # AMD's own conId with a minus sign.
    @example(case=([Holding(AMD, 11.0, 150.0), Holding(SHOP, -40.0, 90.0)], -AMD.con_id, 'AMD'),
             requested=None, warm=True, route='sdk', joined=False)
    @example(case=([Holding(AMD, 11.0, 150.0), Holding(SHOP, -40.0, 90.0)], -AMD.con_id, 'AMD'),
             requested=None, warm=False, route='command line', joined=False)
    # A row number beside the conId, at a REPL whose last table numbered AMD 1 and SHOP 2: beside 0, beside a
    # number one off AMD's conId, and beside the conId of a flat row. (With a conId that closes nothing
    # replaced by the row typed beside it, each of the three closed a position and every test passed; with
    # `--conid 0` taken for no conId from the handler's first line on, the first buys back the SHOP short.)
    @example(case=([Holding(AMD, 11.0, 150.0), Holding(SHOP, -40.0, 90.0)], 0, '2'),
             requested=None, warm=True, route='repl', joined=False)
    @example(case=([Holding(AMD, 11.0, 150.0), Holding(SHOP, -40.0, 90.0)], AMD.con_id + 1, '1'),
             requested=None, warm=True, route='repl', joined=False)
    @example(case=([Holding(AMD, 11.0, 150.0), Holding(SHOP, -40.0, 90.0), Holding(TOYOTA, 0.0, 2500.0)],
                   TOYOTA.con_id, '2'), requested=None, warm=True, route='repl', joined=False)
    @given(case=_a_book_and_a_conid_none_of_its_positions_carries(), requested=_requested_anything,
           warm=st.booleans(), route=st.sampled_from(['sdk', 'command line', 'repl']), joined=st.booleans())
    def test_a_close_that_names_it_sends_nothing_whatever_ticker_is_beside_it(
            self, case, requested, warm, route, joined):
        """Any book, any conId that none of its positions carries, any ticker
        beside it or none, any size asked for, through the SDK and through
        the command line: nothing is placed, changed or cancelled."""
        holdings, con_id, beside = case
        mmr, rpc = _sdk(holdings, warm)

        if route == 'sdk':
            answer = mmr.close_position(beside or '', quantity=requested, con_id=con_id)
        else:
            answer = None                                   # the command line's answer is words: not said here
            run_cli(mmr, ['close'] + ([beside] if beside else []) + ['--conid', str(con_id)]
                    + _typed_size(requested, joined) + ['--yes'], interactive=(route == 'repl'))

        assert rpc.changes() == [], (
            f'no position carries conId {con_id}; beside {beside!r} the {route} sent '
            f'{[(call.method, call.con_id, call.arguments.get("action")) for call in rpc.changes()]}')
        assert answer is None or not answer.is_success()


# --------------------------------------------------------------------------- 5. a row number
#
# Added 2026-12-13 (the same two items). The numbers on a table and the row
# map `close N` reads are written in two places. The one test that read a
# number off the `portfolio` table and typed it had a book that trader_service
# reported in the table's own order, and every close above names a ticker or
# a conId: a row map numbered in order of ARRIVAL passed everything, and
# `close 1` bought back a short where row 1 showed a long.

_TABLES = (('portfolio', '--table'), ('portfolio',), ('positions',))
_pnl = st.floats(min_value=-5000.0, max_value=5000.0)
# Something else typed at the REPL after the table: a close that is refused, or one that is carried out.
_TYPED_SINCE = ([('close', 'NOSUCH', '--yes'), ('close', '--conid', '1', '--yes')]
                + [('close', '--conid', str(listing.con_id), '--quantity', '1', '--yes') for listing in LISTINGS])


@st.composite
def _books_on_a_table(draw, *, flat_rows=False, both_bhp=None):
    """``_books_ib_has_partly_valued`` as a table shows them. The two P&L
    columns every other book here leaves at zero are drawn, so that no column
    a table could be ordered by is the same for every row. Two positions with
    one ticker are listed by the SAME read (one in each read is NEW-WP-10-3,
    which has its own property). ``flat_rows``: any of the positions may be
    flat - closed earlier, and the row still reported."""
    holdings = draw(_books_ib_has_partly_valued(both_bhp=both_bhp))
    read_of = {}
    for holding in holdings:
        holding.unrealized_pnl, holding.realized_pnl = draw(_pnl), draw(_pnl)
        ticker = holding.listing.local_symbol or holding.listing.symbol
        holding.in_summary = read_of.setdefault(ticker, holding.in_summary)
        if flat_rows and draw(st.booleans()):
            holding.position = 0.0
    return holdings


def _rows_shown(mmr, table):
    """Show a numbered table at the REPL: ``{number: row}``, as it was printed."""
    printed = io.StringIO()
    with contextlib.redirect_stdout(printed):
        run_cli(mmr, list(table), interactive=True)
    return {row['#']: row for row in json.loads(printed.getvalue())['data']}


def _close_by_number(holdings, tables, pick, warm, typed_since=()):
    """At the REPL: show ``tables`` one after the other, type whatever
    ``typed_since`` holds, then `close N` - N picked off the last table that
    listed anything, or beside it (0, and one past its end). Returns the row
    that table shows under N (None when it has none) and what `close N` sent
    - or nothing at all when no table listed a row: there is no number to type."""
    mmr, rpc = _sdk(holdings, warm)
    shown = {}
    for table in tables:
        shown = _rows_shown(mmr, table) or shown            # a table without rows numbers nothing
    if not shown:
        return None
    for argv in typed_since:
        run_cli(mmr, list(argv), interactive=True)
    already = len(rpc.changes())
    n = pick % (len(shown) + 2)

    run_cli(mmr, ['close', str(n), '--yes'], interactive=True)

    return shown.get(n), rpc.changes()[already:]


def _nothing_but_the_close_of(row, sent, holdings):
    """5 as the harm: what `close N` sent is nothing, or the one reducing
    order, in full, for the position the row shows. Returns that position
    (None when the table has no open row under the number)."""
    if row is None or row['position'] == 0:
        assert sent == [], f'no open row under that number; sent {[(call.method, call.con_id) for call in sent]}'
        return None
    held = next(holding for holding in holdings if holding.listing.con_id == row['conId'])
    assert len(sent) <= 1, [(call.method, call.con_id) for call in sent]
    for order in sent:
        assert order.method == 'place_order_simple' and order.con_id == row['conId'], (
            f'row {row["#"]} shows conId {row["conId"]}; sent {order.method} for conId {order.con_id}')
        _reduces(order, held.position, None)
    return held


def _is_closed_by_its_number(held, holdings):
    """Where 5 also says that the order DOES go out: the row's ticker is the
    ticker of that position alone, and the position is in the summary or is a
    stock (the two cases WHAT IS NOT SAID leaves to a refusal)."""
    ticker = held.listing.local_symbol or held.listing.symbol
    named = [holding for holding in holdings if (holding.listing.local_symbol or holding.listing.symbol) == ticker]
    return len(named) == 1 and (held.in_summary or held.listing.sec_type == 'STK')


# Added 2026-12-14 (second round of the follow-up). Every book above has a P&L of its own for every position:
# the floats `_books` draws are equal only by chance and are never NaN, and the examples of the first property
# below were written with three different figures. So the key the `portfolio` table is ordered by decided the
# order of every pair of rows, and a row map that ranked the rows by that key THROUGH A SORT OF ITS OWN -
# ties broken by ticker, or a P&L that is not known counted as zero - numbered them exactly as the table did
# and passed every test. Where the key does not decide, the two part: the table shows such rows as they were
# reported, and `close 1` sold the 11 AMD where row 1 showed the SHOP short.
# (As they were reported in a book of up to sixteen positions; how a bigger one is shown is the twenty below.)
#
# That is no corner. trader_service reports NaN as the day's P&L of a position its P&L feed has not answered
# for - of every position, after a connect - and 0.0 for one that has not moved. And the `positions` table is
# ordered by currency: every row of a one-currency account shares that key.

_NOT_KNOWN = float('nan')
# What the day's P&L can be across a book in which it tells little: the figures its positions have between them.
_DAYS_THAT_TELL_LITTLE = (
    (_NOT_KNOWN,),                      # the P&L feed has answered for none of them
    (0.0,),                             # for all of them, and nothing has moved
    (_NOT_KNOWN, 0.0),                  # for some of them ...
    (_NOT_KNOWN, -2.5),                 # ... which lost
    (_NOT_KNOWN, 4.0),                  # ... or made
    (0.0, -0.0),                        # nothing, with either sign
    (_NOT_KNOWN, -0.0, 0.0),
    (4.0, -2.5),                        # two figures: every row shares its own with some other
    (_NOT_KNOWN, 4.0, -2.5),
)


def _row(listing, position, price, cost, realized, day):
    """A position with a size, a price, a cost and a realized P&L of its own -
    and with them a value, a return and an unrealized P&L of its own. In a
    book of these no column of a table is the same for two rows but the one
    a case is about, so no other column put the rows in the order they are
    shown in."""
    unrealized = (price - cost) * position * float(listing.multiplier or 1)
    return Holding(listing, position, price, daily_pnl=day, avg_cost=cost, unrealized_pnl=unrealized,
                   realized_pnl=realized)


def _one_pnl_for_all_three(pnl):
    """SHOP, AMD and the call, reported in that order - which is not the order
    of their tickers, of their conIds or of their signed sizes - with one
    day's P&L for all three, or with none."""
    return [_row(SHOP, -40.0, 90.0, 104.0, 75.0, pnl), _row(AMD, 11.0, 150.0, 120.0, -15.0, pnl),
            _row(AMD_CALL, 2.0, 5.0, 6.5, 30.0, pnl)]


def _a_pnl_that_is_not_known_beside_a_loss():
    """AMD made 5.0 today and SHOP lost 2.0; for Toyota the P&L feed has not
    answered. Not known is neither more nor less than a loss: the table puts
    it last, where a row map that counted it as zero had it second."""
    return [_row(AMD, 11.0, 150.0, 120.0, -15.0, 5.0), _row(SHOP, -40.0, 90.0, 104.0, 75.0, -2.0),
            _row(TOYOTA, 300.0, 2500.0, 2380.0, -1200.0, _NOT_KNOWN)]


def _two_dollar_rows_reported_out_of_ticker_order():
    """The BHP ADR is reported before AMD, and both are in dollars: the
    `positions` table, which is ordered by currency, shows them as they came."""
    return [_row(BHP_ADR, -20.0, 60.0, 55.5, 12.5, 2.0), _row(AMD, 11.0, 150.0, 120.0, -15.0, 5.0),
            _row(SHOP, -40.0, 90.0, 104.0, 75.0, 3.0)]


# Twenty stocks, for a book with more rows than pandas' default sort keeps in their order: it is stable up to
# sixteen rows and not beyond. Twenty positions with one P&L are SHOWN in an order of the sort's own, which a
# row map ranked by another sort of the same rows - a stable one, say - does not come to, although for every
# book of sixteen it does. No generated book has more than six positions, so this one is given.
_TWENTY = tuple(Listing(910003 + 37 * n, f'T{(n * 7) % 20:02d}', 'SMART', 'NYSE', 'USD') for n in range(20))


def _twenty_positions(day):
    """Twenty positions, long and short, reported in the order of ``_TWENTY``
    (which is not the order of their tickers); ``day(n)`` is the day's P&L
    of the n-th."""
    return [_row(listing, float((n % 4 + 2) * 15 * (-1 if n % 3 == 1 else 1)), 12.5 + 3.25 * ((n * 11) % 20),
                 9.75 + 2.5 * ((n * 13) % 20), 4.0 * ((n * 3) % 20) - 30.0, day(n))
            for n, listing in enumerate(_TWENTY)]


@st.composite
def _books_whose_rows_the_sort_key_does_not_tell_apart(draw):
    """``_books_on_a_table`` with at most one BHP listing and two positions or
    more, in which the day's P&L of every position is one of the one, two or
    three figures of a day that tells little: rows share the key of the
    `portfolio` table, or have none. Three positions in four are in the
    summary, so that the `portfolio` table has rows to show, and each has a
    cost of its own, so that no other column is the same for all of them.
    (Rows of one currency share the key of the `positions` table in most
    books as they are: three of the six listings are in dollars.)"""
    holdings = draw(_books_on_a_table(both_bhp=False))
    assume(len(holdings) >= 2)
    the_day = draw(st.sampled_from(_DAYS_THAT_TELL_LITTLE))
    for holding in holdings:
        holding.daily_pnl = draw(st.sampled_from(the_day))
        holding.in_summary = holding.in_summary or draw(st.booleans())
        holding.avg_cost = draw(st.floats(min_value=0.5, max_value=500.0))
    return holdings


class TestARowNumberNamesTheRowThatWasShown:
    """5. Each property is the same sentence over a wider set of books or of
    things typed; the first holds today."""

    @_SETTINGS
    # The review's book: the table reads AMD, SHOP, the call, and trader_service reported SHOP, the call, AMD.
    @example(holdings=[Holding(SHOP, -40.0, 90.0, daily_pnl=3.0), Holding(AMD_CALL, 2.0, 5.0, daily_pnl=1.0),
                       Holding(AMD, 11.0, 150.0, daily_pnl=5.0)],
             tables=[('portfolio', '--table')], pick=1, warm=False)
    # The `positions` table, which is in currency order, shown after the other one: SHOP, Toyota, AMD.
    @example(holdings=[Holding(AMD, 11.0, 150.0, daily_pnl=5.0), Holding(TOYOTA, 300.0, 2500.0, daily_pnl=-7.0),
                       Holding(SHOP, -40.0, 90.0, daily_pnl=3.0)],
             tables=[('portfolio', '--table'), ('positions',)], pick=1, warm=True)
    # The same three on the portfolio table. Toyota lost more today than either of the others made: the table is
    # in order of the day's P&L, not of its size, and the loss is last.
    @example(holdings=[Holding(AMD, 11.0, 150.0, daily_pnl=5.0), Holding(TOYOTA, 300.0, 2500.0, daily_pnl=-7.0),
                       Holding(SHOP, -40.0, 90.0, daily_pnl=3.0)],
             tables=[('portfolio', '--table')], pick=1, warm=False)
    # A book in which no column of the portfolio table but the day's P&L puts the rows in the table's order (the
    # call, AMD, SHOP), up or down: conId, ticker, size, price, value, unrealized and realized P&L all differ
    # from it in the first row or in the second.
    @example(holdings=[Holding(AMD, 11.0, 150.0, daily_pnl=3.0, unrealized_pnl=640.0, realized_pnl=-15.0),
                       Holding(SHOP, -40.0, 90.0, daily_pnl=1.0, unrealized_pnl=-200.0, realized_pnl=75.0),
                       Holding(AMD_CALL, 2.0, 5.0, daily_pnl=5.0, unrealized_pnl=120.0, realized_pnl=30.0)],
             tables=[('portfolio',)], pick=1, warm=False)
    @example(holdings=[Holding(AMD, 11.0, 150.0, daily_pnl=3.0, unrealized_pnl=640.0, realized_pnl=-15.0),
                       Holding(SHOP, -40.0, 90.0, daily_pnl=1.0, unrealized_pnl=-200.0, realized_pnl=75.0),
                       Holding(AMD_CALL, 2.0, 5.0, daily_pnl=5.0, unrealized_pnl=120.0, realized_pnl=30.0)],
             tables=[('positions',), ('portfolio', '--table')], pick=2, warm=True)
    # The same book, one table after the other on an SDK that had read nothing: the numbers are those of the
    # table shown LAST, whichever was shown first.
    @example(holdings=[Holding(AMD, 11.0, 150.0, daily_pnl=3.0, unrealized_pnl=640.0, realized_pnl=-15.0),
                       Holding(SHOP, -40.0, 90.0, daily_pnl=1.0, unrealized_pnl=-200.0, realized_pnl=75.0),
                       Holding(AMD_CALL, 2.0, 5.0, daily_pnl=5.0, unrealized_pnl=120.0, realized_pnl=30.0)],
             tables=[('positions',), ('portfolio', '--table')], pick=1, warm=False)
    @example(holdings=[Holding(AMD, 11.0, 150.0, daily_pnl=3.0, unrealized_pnl=640.0, realized_pnl=-15.0),
                       Holding(SHOP, -40.0, 90.0, daily_pnl=1.0, unrealized_pnl=-200.0, realized_pnl=75.0),
                       Holding(AMD_CALL, 2.0, 5.0, daily_pnl=5.0, unrealized_pnl=120.0, realized_pnl=30.0)],
             tables=[('portfolio',), ('positions',)], pick=1, warm=False)
    # Added 2026-12-14 (second round of the follow-up): books in which the sort key of the table does not
    # tell the rows apart (see above the class). Every row of each, by its number.
    # One P&L for all three - a day on which nothing has moved. The table reads SHOP, AMD, the call.
    @example(holdings=_one_pnl_for_all_three(0.0), tables=[('portfolio', '--table')], pick=1, warm=False)
    @example(holdings=_one_pnl_for_all_three(0.0), tables=[('portfolio', '--table')], pick=2, warm=False)
    @example(holdings=_one_pnl_for_all_three(0.0), tables=[('portfolio', '--table')], pick=3, warm=True)
    # No P&L known for any of them: the book as trader_service reports it until its P&L feed answers.
    @example(holdings=_one_pnl_for_all_three(_NOT_KNOWN), tables=[('portfolio', '--table')], pick=1, warm=False)
    @example(holdings=_one_pnl_for_all_three(_NOT_KNOWN), tables=[('portfolio',)], pick=2, warm=True)
    @example(holdings=_one_pnl_for_all_three(_NOT_KNOWN), tables=[('portfolio', '--table')], pick=3, warm=False)
    # The same three reported the other way round - the call, AMD, SHOP - and shown that way round: nothing
    # that a row carries puts them in both orders, so a row map ordered by any of it is wrong in one.
    @example(holdings=_one_pnl_for_all_three(_NOT_KNOWN)[::-1], tables=[('portfolio', '--table')], pick=1,
             warm=False)
    @example(holdings=_one_pnl_for_all_three(0.0)[::-1], tables=[('positions',), ('portfolio',)], pick=3, warm=True)
    # One P&L not known, beside a loss: the table reads AMD, SHOP, Toyota.
    @example(holdings=_a_pnl_that_is_not_known_beside_a_loss(), tables=[('portfolio', '--table')], pick=1,
             warm=False)
    @example(holdings=_a_pnl_that_is_not_known_beside_a_loss(), tables=[('portfolio', '--table')], pick=2,
             warm=False)
    @example(holdings=_a_pnl_that_is_not_known_beside_a_loss(), tables=[('portfolio',)], pick=3, warm=True)
    # `positions`: SHOP, then the two dollar rows as they were reported - the BHP ADR, AMD.
    @example(holdings=_two_dollar_rows_reported_out_of_ticker_order(), tables=[('positions',)], pick=1, warm=False)
    @example(holdings=_two_dollar_rows_reported_out_of_ticker_order(), tables=[('positions',)], pick=2, warm=False)
    @example(holdings=_two_dollar_rows_reported_out_of_ticker_order(),
             tables=[('portfolio', '--table'), ('positions',)], pick=3, warm=True)
    @given(holdings=_books_on_a_table(), tables=st.lists(st.sampled_from(_TABLES), min_size=1, max_size=3),
           pick=st.integers(min_value=0, max_value=20), warm=st.booleans())
    def test_close_n_closes_the_position_row_n_of_the_last_table_shows(self, holdings, tables, pick, warm):
        """Any book of open positions, reported in any order, each of them in
        the summary or only in the positions read; one to three tables shown,
        of which the last that listed anything counts; any number on it, and
        the two beside it. What `close N` sends is the reducing order, in
        full, for the position that row shows and for no other; where the
        row's ticker names that position alone, it is sent."""
        typed = _close_by_number(holdings, tables, pick, warm)
        assume(typed is not None)
        row, sent = typed

        held = _nothing_but_the_close_of(row, sent, holdings)
        if held is not None and _is_closed_by_its_number(held, holdings):
            assert len(sent) == 1, f'`close {row["#"]}`, the row of {row["symbol"]}, sent nothing'

    @_SETTINGS
    # A book of twenty (see above the class): every one of its numbers, the ones of two digits among them.
    # One P&L for all twenty; two figures, ten positions each; a P&L known for every other position.
    @example(holdings=_twenty_positions(lambda n: 0.0), tables=[('portfolio', '--table')], warm=False)
    @example(holdings=_twenty_positions(lambda n: 4.0 if n % 2 else -2.5), tables=[('positions',), ('portfolio',)],
             warm=True)
    @example(holdings=_twenty_positions(lambda n: _NOT_KNOWN if n % 2 else 0.0), tables=[('portfolio', '--table')],
             warm=False)
    @given(holdings=_books_whose_rows_the_sort_key_does_not_tell_apart(),
           tables=st.lists(st.sampled_from(_TABLES), min_size=1, max_size=3), warm=st.booleans())
    def test_the_same_where_the_sort_key_of_the_table_does_not_tell_the_rows_apart(self, holdings, tables, warm):
        """The sentence above over the books it met only by chance: positions
        that share the day's P&L, or for which it is not known. In whatever
        order a table shows rows its key does not tell apart, the number
        beside a row is that row's - for EVERY number on the table, each
        typed at a REPL of its own, and for the two beside them: what `close
        N` sends is the reducing order, in full, for the position row N
        shows and for no other, and where the row's ticker names that
        position alone, it is sent."""
        for pick in range(len(holdings) + 2):                   # 0, every number the table can have, one more
            typed = _close_by_number(holdings, tables, pick, warm)
            assume(typed is not None)
            row, sent = typed

            held = _nothing_but_the_close_of(row, sent, holdings)
            if held is not None and _is_closed_by_its_number(held, holdings):
                assert len(sent) == 1, f'`close {row["#"]}`, the row of {row["symbol"]}, sent nothing'
            if pick and row is None:                            # one past the last row: the table is done
                break

    @pytest.mark.xfail(strict=True, reason=NEW_WP_10_1)
    @_SETTINGS
    # AMD was closed earlier today and made the most: its row sorts first and the table leaves it out. The table
    # reads 1: SHOP, 2: the call - and `close 2` buys back the SHOP short.
    @example(holdings=[Holding(AMD, 0.0, 150.0, daily_pnl=5.0), Holding(SHOP, -40.0, 90.0, daily_pnl=3.0),
                       Holding(AMD_CALL, 2.0, 5.0, daily_pnl=1.0)], table=('portfolio', '--table'), pick=2, warm=False)
    @given(holdings=_books_on_a_table(flat_rows=True), table=st.sampled_from(_TABLES),
           pick=st.integers(min_value=0, max_value=20), warm=st.booleans())
    def test_the_same_when_positions_of_the_book_are_flat(self, holdings, table, pick, warm):
        """A flat row is no position: a table may leave it out, and `close N`
        of one sends nothing. It does not move the numbers of the others."""
        typed = _close_by_number(holdings, [table], pick, warm)
        assume(typed is not None)
        row, sent = typed

        held = _nothing_but_the_close_of(row, sent, holdings)
        if held is not None and _is_closed_by_its_number(held, holdings):
            assert len(sent) == 1, f'`close {row["#"]}`, the row of {row["symbol"]}, sent nothing'

    @pytest.mark.xfail(strict=True, reason=NEW_WP_10_2)
    @_SETTINGS
    # The table reads 1: AMD, 2: SHOP, 3: the call. `close NOSUCH` is refused - and has read the positions, in
    # currency order, on its way to finding nothing. `close 1` then buys back the SHOP short.
    @example(holdings=[Holding(AMD, 11.0, 150.0, daily_pnl=5.0), Holding(SHOP, -40.0, 90.0, daily_pnl=3.0),
                       Holding(AMD_CALL, 2.0, 5.0, daily_pnl=1.0)],
             tables=[('portfolio', '--table')], typed_since=[('close', 'NOSUCH', '--yes')], pick=1, warm=False)
    @given(holdings=_books_on_a_table(), tables=st.lists(st.sampled_from(_TABLES), min_size=1, max_size=3),
           typed_since=st.lists(st.sampled_from(_TYPED_SINCE), min_size=1, max_size=2),
           pick=st.integers(min_value=0, max_value=20), warm=st.booleans())
    def test_the_same_when_something_else_was_typed_since_the_table(self, holdings, tables, typed_since, pick, warm):
        """A close of something else, carried out or refused, shows no table:
        the numbers on the screen are still those of the table before it.
        (Whether the number is then honoured or refused is not said; that no
        other row's position is closed is.)"""
        typed = _close_by_number(holdings, tables, pick, warm, typed_since)
        assume(typed is not None)
        row, sent = typed

        _nothing_but_the_close_of(row, sent, holdings)

    @pytest.mark.xfail(strict=True, reason=NEW_WP_10_3)
    @_SETTINGS
    # BHP on the ASX (long 300) is valued; the ADR (short 20) is so far a position only. The `positions` table
    # shows both, and the number beside the ADR sells the 300 on the ASX.
    @example(holdings=[Holding(BHP_ASX, 300.0, 45.0, daily_pnl=10.0), Holding(AMD, 11.0, 150.0, daily_pnl=5.0),
                       Holding(BHP_ADR, -20.0, 60.0, daily_pnl=2.0)], valued=BHP_ASX, warm=False)
    @given(holdings=_books_on_a_table(both_bhp=True), valued=st.sampled_from([BHP_ASX, BHP_ADR]), warm=st.booleans())
    def test_the_same_for_a_row_whose_ticker_is_also_that_of_a_position_in_the_summary(self, holdings, valued, warm):
        """Two positions with one ticker, one of them valued and the other in
        the positions read alone: the row of the second names the second."""
        for holding in holdings:
            if holding.listing in (BHP_ASX, BHP_ADR):
                holding.in_summary = holding.listing is valued
        mmr, rpc = _sdk(holdings, warm)
        row = next(row for row in _rows_shown(mmr, ('positions',)).values()
                   if row['symbol'] == 'BHP' and row['conId'] != valued.con_id)

        run_cli(mmr, ['close', str(row['#']), '--yes'], interactive=True)

        _nothing_but_the_close_of(row, rpc.changes(), holdings)

    def test_control_the_three_examples_fail_for_what_each_of_them_is_about(self):
        """Not for their books, their tables or their numbers."""
        # The first two: the same three positions, all of them open and nothing typed since the table - every
        # number closes the row it is beside, after any of the tables.
        for table in _TABLES:
            for pick in (1, 2, 3):
                holdings = [Holding(AMD, 11.0, 150.0, daily_pnl=5.0), Holding(SHOP, -40.0, 90.0, daily_pnl=3.0),
                            Holding(AMD_CALL, 2.0, 5.0, daily_pnl=1.0)]
                row, sent = _close_by_number(holdings, [table], pick, warm=False)
                assert _nothing_but_the_close_of(row, sent, holdings) is not None and len(sent) == 1, (table, pick)

        # The third: the same two BHP positions - the number beside the one that IS valued closes that one.
        holdings = [Holding(BHP_ASX, 300.0, 45.0, daily_pnl=10.0), Holding(AMD, 11.0, 150.0, daily_pnl=5.0),
                    Holding(BHP_ADR, -20.0, 60.0, daily_pnl=2.0, in_summary=False)]
        mmr, rpc = _sdk(holdings, warm=False)
        row = next(row for row in _rows_shown(mmr, ('positions',)).values() if row['conId'] == BHP_ASX.con_id)
        run_cli(mmr, ['close', str(row['#']), '--yes'], interactive=True)
        assert _nothing_but_the_close_of(row, rpc.changes(), holdings) is not None and len(rpc.changes()) == 1


# --------------------------------------------------------------------------- 6. which read `close` believes
#
# ADDED 2026-12-15 - the owner's decision 11 of 2026-12-13 (fix unit D64): "`close` takes side and size
# from the positions read when the cached row has no size or reads zero". A pure addition: nothing above
# is changed, and everything above still holds - its books put the same size in both reads, so "a flat
# position sends nothing" (2) and "a position whose size is not a number sends nothing" (3) are the case
# of this property in which NEITHER read states a size.
#
# The server's portfolio summary and its positions read are two reads, and they can disagree: the summary
# is answered from a cache that keeps the last mark of a position closed earlier - zero, or no size - for
# good (BUG-23), while the positions read reports what IB reports now. `close` believes ONE size:
#
#   a. the portfolio row's, when it is a finite number other than zero - whatever the positions read
#      says, and without asking it ("exits keep the cache");
#   b. otherwise the positions read's size for the same instrument, when that is such a number;
#   c. otherwise none: nothing is sent.
#
# and what it sends is the one reducing order for THAT size - SELL a long, BUY a short, for the size
# asked or for all of it, never for more - on the instrument's own conId. By every route: the SDK by
# ticker, by conId and with the size handed over, the command line by ticker and by conId.
#
# NOT SAID: ``MMR.close_position`` asked for an instrument the summary has NO row for answers "No
# position" without asking the positions read (the command line does ask); a derivative that only the
# positions read lists is refused (WHAT IS NOT SAID, above). Both are as they were and are left out of
# the routes below. Nothing about `close-all-positions` or `protect`, which do not ask the positions
# read. Nothing about which read is RIGHT when both state a size and disagree: (a) is the owner's answer.

from ib_async import Position                                                       # noqa: E402

from trader.trading.close_order import close_order, close_source, finite_size       # noqa: E402

_NO_ROW, _READ_FAILS = 'no row', 'the read fails'
_signed_size = st.builds(lambda sign, size: sign * size, st.sampled_from([1, -1]), _position)
_no_size = st.sampled_from([0.0, -0.0, float('nan'), math.inf, -math.inf])
_the_summary_says = st.one_of(st.just(_NO_ROW), _no_size, _signed_size)
_the_positions_say = st.one_of(st.sampled_from([_NO_ROW, _READ_FAILS]), _no_size, _signed_size)
_CLOSE_ROUTES = ('sdk, by ticker', 'sdk, by conId', 'sdk, size from the caller',
                 'command line, by ticker', 'command line, by conId')


def _states_a_size(said) -> bool:
    return isinstance(said, float) and math.isfinite(said) and said != 0


def _a_desk_whose_two_reads_say(listing, summary, positions):
    """``listing`` as the portfolio summary reports it (``summary``: a size, or
    no row) and as the positions read does (``positions``: a size, no row, or
    a read that fails). A second holding stands beside it in both reads."""
    other = SHOP if listing is not SHOP else AMD
    held = Holding(listing, 0.0 if isinstance(summary, str) else summary, 50.0, in_summary=summary != _NO_ROW)
    beside = Holding(other, 10.0, 5.0)
    desk = Desk(holdings=[held, beside])

    def get_positions():
        if positions == _READ_FAILS:
            raise ConnectionError('positions unavailable')
        rows = [Position(beside.account, other.held_contract(), 10.0, 5.0)]
        if positions != _NO_ROW:
            rows.append(Position(held.account, listing.held_contract(), positions, 50.0))
        return rows

    desk.get_positions = get_positions
    return desk


def _close_by(route, mmr, listing, summary, requested):
    symbol = listing.local_symbol or listing.symbol
    if route == 'sdk, by ticker':
        mmr.close_position(symbol, quantity=requested)
    elif route == 'sdk, by conId':
        mmr.close_position(symbol, quantity=requested, con_id=listing.con_id)
    elif route == 'sdk, size from the caller':
        mmr.portfolio()
        mmr.close_position(symbol, quantity=requested, con_id=listing.con_id, _pos_size=summary)
    else:
        by_conid = route.endswith('by conId') or symbol.isdigit()       # a number is read as a row, not a ticker
        run_cli(mmr, ['close'] + (['--conid', str(listing.con_id)] if by_conid else [symbol])
                + ([] if requested is None else [f'--quantity={number(requested)}']) + ['--yes'])


class TestWhichReadCloseBelieves:

    @_SETTINGS
    @given(listing=st.sampled_from(LISTINGS), summary=_the_summary_says, positions=_the_positions_say,
           requested=_requested, route=st.sampled_from(_CLOSE_ROUTES), warm=st.booleans())
    @example(listing=AMD, summary=0.0, positions=11.0, requested=None, route='command line, by ticker',
             warm=False)                                    # BUG-23, from the other side: "no open position"
    @example(listing=AMD, summary=float('nan'), positions=11.0, requested=5.0, route='sdk, by ticker',
             warm=False)                                    # BUG-24: it was BUY 5, beside the long
    @example(listing=AMD, summary=11.0, positions=-11.0, requested=None, route='sdk, by conId', warm=True)
    @example(listing=SHOP, summary=0.0, positions=0.0, requested=5.0, route='sdk, size from the caller',
             warm=False)
    def test_the_order_is_the_close_of_the_one_size_believed_or_nothing(
            self, listing, summary, positions, requested, route, warm):
        no_row = summary == _NO_ROW
        # Left out (NOT SAID): a caller with no row has no size to hand over; the SDK by itself does not
        # look past the summary for a row it does not list; a derivative only the positions read lists.
        assume(not (no_row and route.startswith('sdk')))
        assume(not (no_row and listing.sec_type != 'STK'))
        mmr, rpc = sdk_over(_a_desk_whose_two_reads_say(listing, summary, positions))
        if warm:
            mmr.portfolio()

        _close_by(route, mmr, listing, summary, requested)

        believed = summary if _states_a_size(summary) else positions if _states_a_size(positions) else None
        sent = [(call.method, call.con_id, call['action'], call['quantity'], call['market_order'],
                 call['limit_price'], call['equity_amount']) for call in rpc.changes()]
        if believed is None:
            assert sent == [], (summary, positions, sent)
            return
        size = abs(believed) if requested is None else min(requested, abs(believed))
        assert sent == [('place_order_simple', listing.con_id, 'SELL' if believed > 0 else 'BUY', size,
                         True, None, None)], (summary, positions, sent)
        # ... which is what the two rules say, each stated once in trader/trading/close_order.py
        stated = finite_size(positions) if isinstance(positions, float) else None
        source = close_source(None if no_row else finite_size(summary), stated)
        plan = close_order(source[0], requested)
        assert (plan.action, plan.quantity) == (sent[0][2], sent[0][3])
        assert source[1] == ('portfolio' if _states_a_size(summary) else 'positions')

    @_SETTINGS
    @given(listing=st.sampled_from(LISTINGS), held=_signed_size, positions=_the_positions_say,
           requested=_requested, route=st.sampled_from(_CLOSE_ROUTES))
    def test_a_row_that_states_a_size_is_believed_alone_and_the_positions_read_is_not_asked(
            self, listing, held, positions, requested, route):
        """(a), and its cost: a close of a row that states its size makes no
        second read - whatever that read would say, and also when it would
        fail."""
        mmr, rpc = sdk_over(_a_desk_whose_two_reads_say(listing, held, positions))

        _close_by(route, mmr, listing, held, requested)

        order = _the_one_order(rpc)
        assert order.con_id == listing.con_id
        _reduces(order, held, requested)
        assert rpc.sent('get_positions') == []
