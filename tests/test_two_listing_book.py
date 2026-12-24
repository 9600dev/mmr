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
from types import SimpleNamespace

import pytest

from command_harness import (AMD, AMD_CALL, AMD_CFD, BHP_ADR, BHP_ASX, LISTINGS, SHOP, Desk, Holding,
                             no_role_and_no_key, run_cli, sdk_over)
from command_harness import TOYOTA
from command_harness import names_the_number
from trader.sdk import MMR

BUG_33 = ('BUG-33: protect, buy and sell take the symbol-keyed contract cache (or the first matching '
          'row) without an ambiguity check, so they act on one of two listings that share a ticker')
# Found in the second round of the WP-10 follow-up (2026-12-14) and not in the register: stated as it must be
# and marked xfail(strict), with a control beside it.
NEW_WP_10_4_SDK = ('NEW-WP-10-4: (the same defect in the SDK) ``MMR.close_position("AMD", con_id=<the conId of a '
                   'flat row, or 0>)`` answers "Position for AMD is zero" / "No position for AMD" although AMD is '
                   'open: the refusal names the ticker passed beside the conId, not the conId')
NEW_WP_10_5 = ('NEW-WP-10-5: `mmr protect BHP` takes the FIRST row of the portfolio table that carries the ticker '
               '(the root of BUG-33) also when that row is FLAT - the other listing, closed earlier and still '
               'reported: with --quantity the stop is sent for the flat listing, and the listing that is open '
               'gets no stop (without --quantity nothing is placed either; the answer was "no open position '
               'found" until fix unit C72 made it say what the positions read lists, BUG-288)')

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
# One BHP listing is a position and the other is not: the ids of the two ways round.
ONE_BHP_LISTING = ['the adr is held, the asx listing is named', 'the asx listing is held, the adr is named']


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
        # ... and for THAT reason. BHP is two positions in this book, so an SDK that falls back to the ticker
        # when the conId is not held is refused here as well - for the ambiguity (third review).
        assert 'No position for' in refused.error and str(AMD.con_id + 1) in refused.error

    # A conId that no open position carries, beside a ticker that exactly one does. In this book AMD is
    # long 11 and SHOP is short 40; Toyota and the AMD call are instruments of the catalogue that are not held.
    NOT_HELD = [
        ('AMD', AMD.con_id + 1, 'no such instrument: one off the conId of AMD itself'),
        ('SHOP', AMD.con_id + 1, 'the same, beside a short: a fallback to the ticker would BUY'),
        ('SHOP', SHOP.con_id * 10, 'no such instrument: a digit too many'),
        ('AMD', TOYOTA.con_id, 'a real listing that is not held'),
        ('SHOP', TOYOTA.con_id, 'the same, beside the short'),
        ('AMD', AMD_CALL.con_id, 'a real listing of the same NAME, the call on AMD, that is not held'),
        # A conId with a minus sign. The sign of a SIZE is dropped (quantity=-40 asks for 40 shares); a conId's
        # is not: -4391 is not AMD, and it is not "no conId" either.
        ('AMD', -AMD.con_id, 'the conId of AMD itself with a minus sign'),
        ('SHOP', -SHOP.con_id, 'the conId of SHOP with a minus sign, beside the short'),
        ('SHOP', -1, 'a negative number that is no instrument'),
    ]

    @pytest.mark.parametrize('requested', [None, 5, -5], ids=['all of it', 'five', 'minus five'])
    @pytest.mark.parametrize('warm', [False, True], ids=['fresh-sdk', 'after-portfolio'])
    @pytest.mark.parametrize(('ticker', 'con_id'), [case[:2] for case in NOT_HELD], ids=[case[2] for case in NOT_HELD])
    def test_a_conid_that_is_not_held_closes_nothing_beside_a_ticker_that_is_held_once(
            self, ticker, con_id, warm, requested):
        """The conId is the name (the comment in ``MMR.close_position``: "The
        contract must be the one for THIS position"). When no position carries
        it, the ticker passed beside it is not a second name to try: closing
        that position is an order for a conId the caller did not name.

        The test above could not tell: its ticker is BHP, which is refused
        whichever way it is looked up. With a fallback to the ticker in the
        SDK every test passed in most runs (in the others one property of
        the spec happened on it), ``close_position('AMD', con_id=4392)`` sold
        the 11 AMD and ``close_position('SHOP', con_id=<an instrument that
        is not held>)`` bought 40 SHOP (third review).

        The refusal is the one about the conId. That is asserted, because a
        fallback that keeps the conId for the CONTRACT and takes the ticker's
        row for the size sends nothing either when the number is no
        instrument - it fails to resolve it - and for a real listing places
        an order in an instrument that is not held at all."""
        mmr, rpc = sdk_over(_book())
        if warm:
            mmr.portfolio()

        refused = mmr.close_position(ticker, quantity=requested, con_id=con_id)

        assert rpc.changes() == []
        assert not refused.is_success()
        assert 'No position for' in refused.error and str(con_id) in refused.error

    @pytest.mark.parametrize('warm', [False, True], ids=['fresh-sdk', 'after-portfolio'])
    @pytest.mark.parametrize(('held', 'named'), [(BHP_ADR, BHP_ASX), (BHP_ASX, BHP_ADR)], ids=ONE_BHP_LISTING)
    def test_the_other_listing_of_a_ticker_that_is_held_once_is_not_closed_in_its_place(self, held, named, warm):
        """The slip this file is about, with one listing gone: BHP is ONE
        position here, and the caller names the conId of the listing that is
        not held. The ticker and the conId agree on the name, which is what
        makes a fallback to the ticker look harmless - and it closes the
        listing the caller did not name."""
        desk = _book()
        desk.holdings = [holding for holding in desk.holdings if holding.listing is not named]
        mmr, rpc = sdk_over(desk)
        if warm:
            mmr.portfolio()

        refused = mmr.close_position('BHP', con_id=named.con_id)

        assert rpc.changes() == []
        assert not refused.is_success()
        assert 'No position for' in refused.error and str(named.con_id) in refused.error

        closed = mmr.close_position('BHP', con_id=held.con_id)     # control: the listing that is held, by ITS conId
        assert closed.is_success() and rpc.only('place_order_simple').con_id == held.con_id

    @pytest.mark.parametrize('requested', [None, 5, -5], ids=['all of it', 'five', 'minus five'])
    @pytest.mark.parametrize('warm', [False, True], ids=['fresh-sdk', 'after-portfolio'])
    @pytest.mark.parametrize('ticker', ['AMD', 'SHOP', 'BHP', 'NOSUCH', ''])
    def test_conid_zero_is_a_conid_that_no_position_carries(self, ticker, warm, requested):
        """0 is the one number that a test for truth - "was a conId given?" -
        tells apart from every other. It is a conId no position carries, like
        4392 in the test above: AMD is long 11 and SHOP short 40, and neither
        is closed because 0 was passed beside its ticker. (Read as "no
        conId", ``close_position('AMD', con_id=0)`` sold the 11 AMD and every
        test passed: no test passed 0. Second round of the follow-up,
        2026-12-14.)

        What the refusal SAYS is not asserted here: it is "No position for
        AMD", of a ticker that is open - NEW-WP-10-4 in the SDK, below."""
        mmr, rpc = sdk_over(_book())
        if warm:
            mmr.portfolio()

        refused = mmr.close_position(ticker, quantity=requested, con_id=0)

        assert rpc.changes() == [], [(call.method, call.con_id, call.arguments.get('action')) for call in rpc.changes()]
        assert not refused.is_success()

    @pytest.mark.parametrize('warm', [False, True], ids=['fresh-sdk', 'after-portfolio'])
    @pytest.mark.parametrize(('ticker', 'size'), [('AMD', 11.0), ('SHOP', -40.0)])
    @pytest.mark.parametrize('con_id', [0, -AMD.con_id, AMD.con_id + 1],
                             ids=['zero', 'the conId of AMD with a minus sign', 'one off the conId of AMD'])
    def test_a_number_that_is_no_instrument_closes_nothing_when_the_caller_brings_the_size(
            self, con_id, ticker, size, warm):
        """The route the command line takes once it has found its row: the
        size is handed over and the SDK reads no book. The contract is then
        resolved by the conId, exactly, or not at all - also when the number
        is 0. (An SDK that read ``con_id=0`` as "no conId" at the point where
        it chooses the CONTRACT took the ticker's, and sold the 11 AMD.)"""
        mmr, rpc = sdk_over(_book())
        if warm:
            mmr.portfolio()

        refused = mmr.close_position(ticker, con_id=con_id, _pos_size=size)

        assert rpc.changes() == [] and not refused.is_success()

    # The conId of a row that is FLAT - a position closed earlier and still reported, at zero - passed beside
    # the ticker of a position that is open, or beside none where the row's own ticker is also an open one's.
    # In this book BHP on the ASX is long 300, AMD long 11, the BHP ADR long 20 and SHOP short 40.
    FLAT_ROW_BESIDE_A_TICKER = [
        (SHOP, 'AMD'),          # SHOP was closed earlier; AMD is long 11
        (SHOP, 'SHOP'),         # beside its own ticker
        (SHOP, 'NOSUCH'),
        (SHOP, ''),
        (AMD, 'SHOP'),          # AMD was closed earlier; SHOP is SHORT 40: taking the ticker's row would buy
        (BHP_ASX, 'BHP'),       # the ASX listing was closed earlier; the ticker is right - and is the open ADR's
        (BHP_ASX, ''),          # no ticker: the flat row's own is the ADR's as well
        (BHP_ASX, 'AMD'),
        (BHP_ADR, 'BHP'),       # the other way round: the ADR was closed earlier, the ASX listing is long 300
        (BHP_ADR, 'SHOP'),
    ]

    @pytest.mark.parametrize('requested', [None, 5], ids=['all of it', 'five'])
    @pytest.mark.parametrize('warm', [False, True], ids=['fresh-sdk', 'after-portfolio'])
    @pytest.mark.parametrize('valued', [True, False], ids=['in the summary', 'in the positions read alone'])
    @pytest.mark.parametrize('flat', [0.0, -0.0])
    @pytest.mark.parametrize(('closed_earlier', 'ticker'), FLAT_ROW_BESIDE_A_TICKER)
    def test_the_conid_of_a_flat_row_closes_nothing_whatever_ticker_is_passed_beside_it(
            self, closed_earlier, ticker, flat, valued, warm, requested):
        """The conId is the name, and what it names is no open position: the
        row is there, at zero. The ticker passed beside it is not a second
        name to try, and neither is the row's own ticker when another, open
        position shares it. Until the second round of the follow-up every
        conId "that no open position carries" was one that is not in the
        book at all; with the open row of the ticker taken whenever the
        conId's row was flat, ``close_position('AMD', con_id=<SHOP's>)``
        sold the 11 AMD, ``close_position('BHP', con_id=<the flat
        listing's>)`` closed the other listing, and every test passed.

        Wherever the flat row is still reported: in the portfolio summary,
        or - IB's last word on it - in the positions read alone, where the
        SDK's own close does not look and the conId finds nothing at all.

        Asked twice: an SDK is long-lived, and what it answers must not
        depend on what it was asked before.

        What the refusal SAYS is not asserted here: it is "Position for AMD
        is zero", of a ticker that is long 11 - NEW-WP-10-4 in the SDK,
        below."""
        desk = _book()
        closed = next(holding for holding in desk.holdings if holding.listing is closed_earlier)
        closed.position, closed.in_summary = flat, valued
        mmr, rpc = sdk_over(desk)
        if warm:
            mmr.portfolio()

        for _ in range(2):
            refused = mmr.close_position(ticker, quantity=requested, con_id=closed_earlier.con_id)

            assert rpc.changes() == [], [(call.method, call.con_id, call.arguments.get('action'))
                                         for call in rpc.changes()]
            assert not refused.is_success()

    @pytest.mark.parametrize(('closed_earlier', 'kwargs', 'expected'), [
        (SHOP, dict(symbol='AMD'), (AMD.con_id, 'SELL', 11.0)),
        (AMD, dict(symbol='SHOP'), (SHOP.con_id, 'BUY', 40.0)),
        (BHP_ASX, dict(symbol='BHP', con_id=ADR), (ADR, 'SELL', 20.0)),
        (BHP_ADR, dict(symbol='BHP', con_id=ASX, quantity=25), (ASX, 'SELL', 25)),
    ], ids=['amd beside the flat shop', 'shop beside the flat amd', 'the adr beside the flat asx listing',
            'the asx listing beside the flat adr'])
    def test_control_the_positions_beside_a_flat_row_are_open(self, closed_earlier, kwargs, expected):
        """The test above fails for the flat row, not because nothing was
        there to close in its place: named for themselves, the positions
        beside it are closed."""
        desk = _book()
        next(holding for holding in desk.holdings if holding.listing is closed_earlier).position = 0.0
        mmr, rpc = sdk_over(desk)

        assert mmr.close_position(**kwargs).is_success()

        order = rpc.only('place_order_simple')
        assert rpc.changes() == [order]
        assert (order.con_id, order['action'], order['quantity']) == expected

    @pytest.mark.parametrize('warm', [False, True], ids=['fresh-sdk', 'after-portfolio'])
    @pytest.mark.parametrize('closed_earlier', [BHP_ASX, BHP_ADR], ids=['the asx listing is flat', 'the adr is flat'])
    def test_today_a_flat_listing_still_makes_the_bare_ticker_two_listings(self, closed_earlier, warm):
        """Why the control above names the open BHP listing by its conId.
        ``close_position('BHP')`` finds two rows under the ticker - the flat
        one and the open one - and is refused as two listings are: nothing
        is sent, and both conIds are named. Recorded for the owner and
        pinned as it stands (the command line does the same:
        tests/test_cli_buy_sell_dispatch.py). Whether a ticker that names
        ONE open position and one flat row should be closed is not decided
        anywhere; the refusal is the side that sends nothing."""
        desk = _book()
        next(holding for holding in desk.holdings if holding.listing is closed_earlier).position = 0.0
        mmr, rpc = sdk_over(desk)
        if warm:
            mmr.portfolio()

        refused = mmr.close_position('BHP')

        assert rpc.changes() == [] and not refused.is_success()
        assert names_the_number(refused.error, ASX) and names_the_number(refused.error, ADR), refused.error

    @pytest.mark.xfail(strict=True, raises=AssertionError, reason=NEW_WP_10_4_SDK)
    @pytest.mark.parametrize(('closed_earlier', 'ticker', 'con_id'), [
        (SHOP, 'AMD', SHOP.con_id),         # today: "Position for AMD is zero" - and AMD is long 11
        (AMD, 'SHOP', AMD.con_id),          # "Position for SHOP is zero" - and SHOP is short 40
        (BHP_ASX, 'BHP', ASX),              # "Position for BHP is zero" - and the BHP ADR is long 20
        (None, 'AMD', 0),                   # "No position for AMD"
        (None, 'SHOP', 0),                  # "No position for SHOP"
    ], ids=['shop is flat, amd passed', 'amd is flat, shop passed', 'the asx listing is flat, bhp passed',
            'conid 0 beside amd', 'conid 0 beside shop'])
    def test_the_refusal_is_about_the_conid_not_about_the_ticker_passed_beside_it(self, closed_earlier, ticker, con_id):
        """What the refusal SAYS. The command line's refusal for a conId that
        is not held names the ticker typed beside it (NEW-WP-10-4); the
        SDK's does the same where the conId's row is flat and where the
        conId is 0. A caller that reads the error - the dashboard, a script,
        the loop - is told that AMD's position is zero, or that there is
        none for AMD, while AMD is long 11. What was looked up is the conId:
        the refusal must name it. (That nothing is SENT in these cases is
        the tests above; here only what is said is read.)"""
        desk = _book()
        if closed_earlier is not None:
            next(holding for holding in desk.holdings if holding.listing is closed_earlier).position = 0.0
        mmr, _ = sdk_over(desk)

        refused = mmr.close_position(ticker, con_id=con_id)

        assert not refused.is_success() and names_the_number(refused.error, con_id), refused.error

    @pytest.mark.parametrize(('closed_earlier', 'ticker', 'con_id'), [
        (SHOP, 'SHOP', SHOP.con_id),            # the flat row's own ticker: "Position for SHOP is zero"
        (None, 'AMD', AMD.con_id + 1),          # a number that is not 0: "No position for 4392"
        (None, 'SHOP', -SHOP.con_id),
    ], ids=['the flat row by its own ticker', 'a conid that is not held', 'a conid with a minus sign'])
    def test_control_where_the_words_are_right_today(self, closed_earlier, ticker, con_id):
        """The xfail above fails for a ticker that is not the flat row's, and
        for the number 0, not for every refusal by conId: with the flat
        row's own ticker passed the words are true (the conId would name the
        row as well), and a number other than 0 that finds nothing is
        named."""
        desk = _book()
        if closed_earlier is not None:
            next(holding for holding in desk.holdings if holding.listing is closed_earlier).position = 0.0
        mmr, rpc = sdk_over(desk)

        refused = mmr.close_position(ticker, con_id=con_id)

        assert rpc.changes() == [] and not refused.is_success()
        assert names_the_number(refused.error, con_id) or (
            closed_earlier is not None and closed_earlier.symbol in refused.error), refused.error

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
    @pytest.mark.parametrize('argv', [
        f'close AMD --conid {AMD.con_id + 1} --yes',            # no such instrument, beside a ticker held once
        f'close SHOP --conid {AMD.con_id + 1} --quantity 5 --yes',
        f'close AMD --conid {TOYOTA.con_id} --yes',             # a real listing that is not held
        f'close SHOP --conid {AMD_CALL.con_id} --yes',
        f'close BHP --conid {AMD.con_id + 1} --yes',            # beside the ticker that is two positions
        f'close BHP --conid {TOYOTA.con_id} --yes',
    ])
    def test_a_conid_that_is_not_held_closes_nothing_whatever_ticker_is_beside_it(self, first, argv, capsys):
        """`close AMD --conid <not held>` does not close AMD, and `close BHP
        --conid <not held>` is not the ambiguity either: the conId was looked
        up, found no position, and that is the whole answer."""
        mmr, rpc = sdk_over(_book(first))

        run_cli(mmr, argv.split())

        assert rpc.changes() == []
        reply = json.loads(capsys.readouterr().out)
        assert reply['success'] is False and 'nothing to close' in reply['message']
        assert 'more than one open position' not in reply['message']

    @pytest.mark.parametrize(('held', 'named'), [(BHP_ADR, BHP_ASX), (BHP_ASX, BHP_ADR)], ids=ONE_BHP_LISTING)
    @pytest.mark.parametrize('typed', ['close BHP --conid {} --yes', 'close --conid {} --yes',
                                       'close bhp --conid {} --quantity 7 --yes'])
    def test_the_other_listing_of_a_ticker_that_is_held_once_is_not_closed_in_its_place(
            self, typed, held, named, capsys):
        """One BHP listing is held and the conId typed is the other one's. The
        ticker beside it is right and the conId is not held: nothing is sent.
        (The held listing by its own conId is closed: the control.)"""
        desk = _book()
        desk.holdings = [holding for holding in desk.holdings if holding.listing is not named]
        mmr, rpc = sdk_over(desk)

        run_cli(mmr, typed.format(named.con_id).split())

        assert rpc.changes() == []
        reply = json.loads(capsys.readouterr().out)
        assert reply['success'] is False and 'nothing to close' in reply['message']

        run_cli(mmr, f'close BHP --conid {held.con_id} --yes'.split())
        assert rpc.only('place_order_simple').con_id == held.con_id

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

    @both_orders
    def test_the_command_line_refuses_the_bare_ticker(self, first):
        """`mmr protect BHP --stop 40`: one stop was placed for one listing, sized
        and judged against that row, and the reply said success (a strict xfail
        of BUG-33 until 2026-12-23; the SDK's own call above still is one)."""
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

    @both_orders
    @pytest.mark.parametrize('top', [BHP_ASX, BHP_ADR], ids=['asx-row-first', 'adr-row-first'])
    @pytest.mark.parametrize('hints', ['--exchange SMART', '--exchange LSE', '--currency GBP'])
    def test_a_hint_that_names_both_or_neither_is_no_hint(self, first, top, hints, monkeypatch, capsys):
        """SMART is the route of both listings: the stop went to whichever stood first, so that the day's P&L decided between 300 shares in
        Sydney and 20 in New York (the twentieth review). One that is held nowhere named the first row as well."""
        mmr, rpc = sdk_over(_book(first, top))
        both = [SimpleNamespace(conId=listing.con_id) for listing in (BHP_ASX, BHP_ADR)]
        monkeypatch.setattr(mmr, 'resolve', lambda *_, exchange='', **__: both if exchange == 'SMART' else [])

        run_cli(mmr, f'protect BHP --stop 30 {hints}'.split())

        said = json.loads(capsys.readouterr().out)
        assert rpc.changes() == [] and said['success'] is False and '--conid' in said['message']

    # -- one BHP position, and a flat row of the other listing ---------------------
    #
    # Found while the flat rows of `close` were written (second round of the follow-up). BUG-33 is stated for
    # two OPEN positions that share a ticker. Its root - `protect` takes the first row of the table that
    # carries the ticker - reaches a book with ONE open BHP position as well, when the other listing was closed
    # earlier and its row is still reported.

    @staticmethod
    def _the_adr_is_short_and_the_asx_listing_was_closed_earlier(its_day):
        """BHP's New York ADR is SHORT 20 (a 60 dollar stock, +2.0 on the
        day). BHP on the ASX was closed earlier today: its row is still
        reported, at zero, with the day's P&L it made. The portfolio table is
        ordered by the day's P&L, so ``its_day`` decides which BHP row is
        first."""
        return Desk(holdings=[Holding(BHP_ADR, -20, 60.0, daily_pnl=2.0), Holding(AMD, 11, 150.0, daily_pnl=5.0),
                              Holding(BHP_ASX, 0.0, 45.0, daily_pnl=its_day)])

    @pytest.mark.xfail(strict=True, raises=AssertionError, reason=NEW_WP_10_5)
    @pytest.mark.parametrize('argv', ['protect BHP --stop 70 --action BUY --quantity 20',
                                      'protect BHP --stop 70 --action BUY --quantity 5',
                                      'protect BHP --trail 4 --action BUY --quantity 20'])
    def test_no_stop_is_sent_for_a_listing_that_is_flat(self, argv):
        """The flat ASX row made the most today and is the first BHP row. With
        a size typed, the stop goes out - BUY 20, stop 70 - on conId 4036812:
        the ASX listing, in which there is no position, while the short it
        was typed for gets no stop. (trader_service's standalone-order
        endpoint is exit-class only and refuses an order that reduces no
        position, so nothing should rest at the broker; the order that
        crosses the RPC is still one nobody asked for.)"""
        mmr, rpc = sdk_over(self._the_adr_is_short_and_the_asx_listing_was_closed_earlier(its_day=10.0))

        run_cli(mmr, argv.split())

        sent = [(call.method, call.con_id, call.arguments.get('quantity')) for call in rpc.changes()]
        assert ASX not in [con_id for _, con_id, _ in sent], f'a stop for the flat listing: {sent}'

    @pytest.mark.parametrize('argv', ['protect BHP --stop 70 --action BUY',
                                      'protect BHP --stop 70 --action BUY --force',
                                      'protect BHP --stop 70 --action BUY --currency USD'])
    def test_a_flat_row_does_not_make_protect_say_that_there_is_no_position(self, argv, capsys):
        """Without a size the same row answers for the ticker, and the answer
        was "BHP: no open position found — protect only applies to existing
        positions". The position is there - short 20 of the ADR - and gets no
        stop. Whether the answer should be that stop (BHP names one open
        position) or a refusal that names both listings, as `close` gives, is
        the owner's; that BHP has no open position is neither.

        (A strict xfail of NEW-WP-10-5 until fix unit C72, BUG-288: with no
        size from the summary `protect` now asks the positions once and says
        what they list - here the short of 20 and the conId of the flat
        listing. It still places nothing, and the owner's question stands.)"""
        mmr, rpc = sdk_over(self._the_adr_is_short_and_the_asx_listing_was_closed_earlier(its_day=10.0))

        run_cli(mmr, argv.split())

        assert 'no open position' not in json.loads(capsys.readouterr().out)['message']
        assert rpc.changes() == []

    PROTECT_THE_SHORT = [('protect BHP --stop 70 --action BUY', 20.0),
                         ('protect BHP --stop 70 --action BUY --quantity 5', 5.0),
                         ('protect BHP --stop 70 --action BUY --currency USD', 20.0)]

    @pytest.mark.parametrize(('argv', 'quantity'), PROTECT_THE_SHORT)
    def test_control_without_the_flat_row_the_same_command_places_the_adrs_stop(self, argv, quantity):
        """The two xfails above fail for the flat row of the other listing,
        not for the short, the stop or the command: with the ADR the only
        BHP row, the stop is placed, for the ADR."""
        desk = self._the_adr_is_short_and_the_asx_listing_was_closed_earlier(its_day=10.0)
        desk.holdings = [holding for holding in desk.holdings if holding.listing is not BHP_ASX]
        mmr, rpc = sdk_over(desk)

        run_cli(mmr, argv.split())

        order = rpc.only('place_standalone_order')
        assert rpc.changes() == [order]
        assert (order.con_id, order['action'], order['quantity'], order['aux_price']) == (ADR, 'BUY', quantity, 70.0)

    @pytest.mark.parametrize(('argv', 'quantity'), PROTECT_THE_SHORT)
    def test_today_the_same_command_places_the_adrs_stop_when_the_flat_row_is_below_it(self, argv, quantity):
        """... and for WHERE the flat row is: with the worse day it sorts
        below the ADR's row, the ADR's is the first that carries the ticker,
        and the stop is placed for the ADR. That the first row decides is
        the defect, so this is how it stands, not how it must be: a fix that
        refuses a ticker two rows carry, as `close` does, changes this on
        purpose. What must hold either way is asserted - no stop for the
        flat listing."""
        mmr, rpc = sdk_over(self._the_adr_is_short_and_the_asx_listing_was_closed_earlier(its_day=1.0))

        run_cli(mmr, argv.split())

        sent = [(call.method, call.con_id, call['action'], call['quantity'], call['aux_price'])
                for call in rpc.changes()]
        assert ASX not in [con_id for _, con_id, _, _, _ in sent]
        assert sent == [('place_standalone_order', ADR, 'BUY', quantity, 70.0)]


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
