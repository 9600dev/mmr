"""`mmr protect` says what the positions read lists, and a `protect` that placed nothing exits non-zero (BUG-288).

`protect X --stop P` takes its size from the portfolio summary. IB reports a holding on two
feeds - as a position, and as the portfolio item that values it - and the two do not arrive
together: a position that has been reported and not yet valued is in the positions read and has
no row in the summary. In that state, and whenever the summary's row was flat, the command
answered

    X: no open position found - protect only applies to existing positions

and, without --json, exited with status 0, as for a success. The sentence was false, it did not
name the form of the command that works (`protect X --stop P --quantity N --force` places the
stop), and a script could not tell the reply from a placed order.

Now, on that path only - no usable row and no --quantity - the handler asks the positions ONCE
(the raw read: ``MMR.positions()`` rewrites the row numbers the REPL's `close N` reads) and the
reply says what that read LISTS (not "what the broker holds": before a connection's first
positions read that list is MMR's memory). Nothing is sized from it and nothing is placed:

    1. the read lists X      how many, long or short, the conId, what the portfolio has for it,
                             that nothing was placed, and the command that places the stop
    2. two listings of X     both are named; nothing was placed, and no command is named:
                             `protect` finds a position by its ticker, and beside a second
                             listing - held, or a flat row of either read - the command could act
                             on the other one
    3. the read lists none   the old sentence
    4. the read fails        the position could not be checked
    5. every one of them     exit status 1, with and without --json, as for `close`
    6. a row that answers    one read, as before; so with --quantity

It also carries the words (only) of BUG-366: `protect amd` beside a held AMD says "no position
is called amd; AMD is held". Whether `protect` should match a ticker whatever its case is the
owner's (decision 209), and whether it should take its size from the positions read is too
(decision 178).

Real: the CLI parser and dispatcher and ``trader.sdk.MMR``; every RPC call is bound against the
real ``TraderServiceApi`` signature and recorded (tests/command_harness.py).
"""
import json
import re

import pytest

import trader.mmr_cli as cli
from command_harness import (AMD, BHP_ADR, BHP_ASX, SHOP, TOYOTA, Desk, Holding, no_role_and_no_key,
                             sdk_over)

OLD_SENTENCE = 'no open position found — protect only applies to existing positions'
READS = ('get_portfolio_summary', 'get_positions')
# The words by which a caller files a reply (rule R9 of the fix plan): none of the new sentences has one.
FILING_WORDS = ('UNKNOWN:', 'DEFERRED:', 'PARTIAL:', 'unknown', 'timeout', 'timed out', 'connection', 'reject',
                'refus', 'risk gate', 'margin', 'leverage')


@pytest.fixture(autouse=True)
def _an_operators_shell():
    with no_role_and_no_key():
        yield


def _valued_amd_only():
    """IB has reported three positions and valued AMD alone: the summary has one row; the
    positions read lists the SHOP short and the Toyota long as well."""
    return Desk(holdings=[Holding(AMD, 11, 150.0, daily_pnl=5.0),
                          Holding(SHOP, -40, 90.0, in_summary=False),
                          Holding(TOYOTA, 300, 2500.0, in_summary=False)])


def _a_flat_row_of_shop(price=90.0):
    """The summary's SHOP row is flat (the last mark of a position closed earlier); the positions
    read lists the 40 sold short since."""
    return Desk(holdings=[Holding(AMD, 11, 150.0, daily_pnl=5.0),
                          Holding(SHOP, 0, price),
                          Holding(SHOP, -40, 90.0, in_summary=False)])


def _nothing_of_shop():
    return Desk(holdings=[Holding(AMD, 11, 150.0, daily_pnl=5.0)])


class Said:
    def __init__(self, message, exit_code, rpc):
        self.message, self.exit_code, self.rpc = message, exit_code, rpc
        self.reads = [call.method for call in rpc.calls if call.method in READS]
        self.changes = [(call.method, call.arguments.get('action'), call.arguments.get('quantity'))
                        for call in rpc.changes()]

    @property
    def command(self):
        """The `mmr ...` command the reply names, as argv; None when it names none."""
        found = re.findall(r'`mmr ([^`]*)`', self.message)
        assert len(found) <= 1, self.message
        import shlex
        return shlex.split(found[0]) if found else None


def protect(desk, argv, capsys, monkeypatch, *, json_mode) -> Said:
    """Run `mmr [--json] <argv>` as a one-shot command; what it said, its exit status, its calls."""
    mmr, rpc = desk if isinstance(desk, tuple) else sdk_over(desk)
    monkeypatch.setattr(cli, '_json_mode', cli._json_mode)
    monkeypatch.setattr(cli, '_exit_code', 0)
    args = cli.build_parser().parse_args((['--json'] if json_mode else []) + argv.split())
    capsys.readouterr()
    with_a_wide_console = (cli.console._width, cli.console._height)
    cli.console._width, cli.console._height = 2000, 50
    try:
        cli.dispatch(mmr, args)
    finally:
        cli.console._width, cli.console._height = with_a_wide_console
    out = capsys.readouterr().out
    if json_mode:
        document = json.loads(out.strip().splitlines()[-1])
        assert document['success'] is False or 'order_id' in document, document
        message = document['message']
    else:
        message = ' '.join(out.split())
    return Said(message, cli._exit_code, rpc)


BOTH_MODES = pytest.mark.parametrize('json_mode', [False, True], ids=['text', 'json'])


# --------------------------------------------------------------------------
# 1. The positions read lists it
# --------------------------------------------------------------------------

class TestThePositionsReadListsIt:
    @BOTH_MODES
    def test_no_row_and_the_positions_read_lists_it(self, capsys, monkeypatch, json_mode):
        said = protect(_valued_amd_only(), 'protect SHOP --stop 99 --action BUY', capsys, monkeypatch,
                       json_mode=json_mode)

        assert said.changes == []                                   # nothing is placed, changed or cancelled
        assert said.reads == ['get_portfolio_summary', 'get_positions']     # one more read, and only one
        assert OLD_SENTENCE not in said.message and 'no open position' not in said.message
        assert 'the positions read lists 40 SHOP short (conId 100003)' in said.message
        assert 'the portfolio has no row for SHOP yet' in said.message
        assert 'Nothing was placed' in said.message
        assert said.command == 'protect SHOP --stop 99 --action BUY --quantity 40 --force'.split()
        assert said.exit_code == 1

    @BOTH_MODES
    def test_a_flat_row_and_the_positions_read_lists_it(self, capsys, monkeypatch, json_mode):
        said = protect(_a_flat_row_of_shop(), 'protect SHOP --stop 99 --action BUY', capsys, monkeypatch,
                       json_mode=json_mode)

        assert said.changes == [] and said.reads == ['get_portfolio_summary', 'get_positions']
        assert 'the positions read lists 40 SHOP short (conId 100003)' in said.message
        assert "the portfolio's row for SHOP (conId 100003) shows a size of 0" in said.message
        assert 'no row for' not in said.message and 'no open position' not in said.message
        assert 'Nothing was placed' in said.message
        # the flat row carries a price (90) to judge the trigger against: no --force is needed
        assert said.command == 'protect SHOP --stop 99 --action BUY --quantity 40'.split()
        assert said.exit_code == 1

    def test_a_long_is_named_long_and_its_command_sells(self, capsys, monkeypatch):
        said = protect(_valued_amd_only(), 'protect 7203 --trail 8 --tif DAY --exchange TSEJ --currency JPY',
                       capsys, monkeypatch, json_mode=True)

        assert said.changes == []
        assert 'the positions read lists 300 7203 long (conId 27270915)' in said.message
        # a trailing stop is not judged against a price: no --force; what was typed is kept
        assert said.command == ('protect 7203 --trail 8 --quantity 300 --tif DAY --exchange TSEJ '
                                '--currency JPY').split()

    def test_the_force_it_names_is_explained(self, capsys, monkeypatch):
        """--force switches the wrong-side check off. A reply that tells the operator to type it
        says what it switches off, and for which price."""
        said = protect(_valued_amd_only(), 'protect SHOP --stop 99 --action BUY', capsys, monkeypatch,
                       json_mode=True)
        assert ('--force: there is no portfolio price to judge the trigger against, so which side of the '
                'market 99 is on is not checked') in said.message

        priced = protect(_a_flat_row_of_shop(), 'protect SHOP --stop 99 --action BUY', capsys, monkeypatch,
                         json_mode=True)
        assert '--force' not in priced.message

    @pytest.mark.parametrize('book, typed', [
        (_valued_amd_only, 'protect SHOP --stop 99 --action BUY'),
        (_a_flat_row_of_shop, 'protect SHOP --stop 99 --action BUY'),
        (_valued_amd_only, 'protect SHOP --take-profit 70 --action BUY'),
        (_valued_amd_only, 'protect SHOP --trail 6.5 --action BUY'),
        (_valued_amd_only, 'protect SHOP --stop 99'),               # typed for a long; the listed one is short
        (_valued_amd_only, 'protect 7203 --stop 2100.5'),
    ], ids=['stop', 'stop beside a flat row', 'take-profit', 'trail', 'the side was not typed', 'a long'])
    def test_the_command_it_names_places_the_order_for_the_listed_position(self, book, typed, capsys, monkeypatch):
        """The instruction can be typed as written: given to the real parser and the real handler
        over the same book, it sends ONE protective order - for the size the positions read
        lists, on the side that reduces it, on that contract, at the price that was typed."""
        desk = book()
        first = protect(desk, typed, capsys, monkeypatch, json_mode=True)
        assert first.changes == [] and first.command is not None

        again = protect(desk, ' '.join(first.command), capsys, monkeypatch, json_mode=True)

        listing, size = (SHOP, -40) if 'SHOP' in typed else (TOYOTA, 300)
        order = again.rpc.only('place_standalone_order')
        assert again.changes == [('place_standalone_order', 'SELL' if size > 0 else 'BUY', float(abs(size)))]
        assert order.con_id == listing.con_id
        typed_flag, typed_value = typed.split()[2], float(typed.split()[3])
        kind, field = {'--stop': ('STP', 'aux_price'), '--take-profit': ('LMT', 'limit_price'),
                       '--trail': ('TRAIL', 'trailing_percent')}[typed_flag]
        assert order['order_type'] == kind and order[field] == typed_value
        assert again.exit_code == 0

    def test_it_is_worded_as_what_the_read_lists_not_as_what_the_broker_holds(self, capsys, monkeypatch):
        """Before a connection's first positions read the server answers that read from its
        memory: "the broker reports 40" would then be a second false sentence."""
        for book in (_valued_amd_only, _a_flat_row_of_shop):
            said = protect(book(), 'protect SHOP --stop 99 --action BUY', capsys, monkeypatch, json_mode=True)
            assert 'the positions read lists' in said.message
            assert 'broker' not in said.message.lower() and 'IB ' not in said.message
            assert not [word for word in FILING_WORDS if word.lower() in said.message.lower()]

    def test_the_row_numbers_of_the_repl_are_not_rewritten(self, capsys, monkeypatch):
        """``MMR.positions()`` writes the map `close N` reads, in its own order. The extra read is
        the raw one: after the reply the map is what the portfolio read made it."""
        mmr, rpc = sdk_over(_valued_amd_only())
        mmr.portfolio()
        as_the_portfolio_numbers_them = dict(mmr._position_map)
        assert as_the_portfolio_numbers_them == {1: 'AMD'}

        said = protect((mmr, rpc), 'protect SHOP --stop 99 --action BUY', capsys, monkeypatch, json_mode=False)

        assert 'the positions read lists 40 SHOP short' in said.message
        assert mmr._position_map == as_the_portfolio_numbers_them
        assert mmr.positions()['symbol'].tolist() != ['AMD']        # control: that read would have renumbered


# --------------------------------------------------------------------------
# 2. Two listings under the ticker
# --------------------------------------------------------------------------

class TestTwoListingsUnderTheTicker:
    @BOTH_MODES
    def test_both_are_named_and_no_command_is(self, capsys, monkeypatch, json_mode):
        desk = Desk(holdings=[Holding(AMD, 11, 150.0), Holding(BHP_ASX, 300, 45.0, in_summary=False),
                              Holding(BHP_ADR, -20, 60.0, in_summary=False)])

        said = protect(desk, 'protect BHP --stop 40', capsys, monkeypatch, json_mode=json_mode)

        assert said.changes == [] and said.reads == ['get_portfolio_summary', 'get_positions']
        assert 'the positions read lists more than one position under BHP' in said.message
        assert 'conId 4036812 (AUD, 300)' in said.message and 'conId 4165466 (USD, -20)' in said.message
        assert 'Nothing was placed' in said.message and said.command is None
        assert said.exit_code == 1

    @pytest.mark.parametrize('the_flat_listing_is_in', ['the positions read', 'the summary', 'both'])
    def test_beside_a_flat_row_of_the_other_listing_the_held_one_is_named_and_no_command_is(
            self, the_flat_listing_is_in, capsys, monkeypatch):
        """The ADR is short 20 and BHP on the ASX is flat (closed earlier, still reported). The
        reply says what is held - and names no command: see the next test for what the command
        would do."""
        flat = {'the positions read': [Holding(BHP_ASX, 0, 45.0, in_summary=False)],
                'both': [Holding(BHP_ASX, 0, 45.0)],
                # in the summary alone: the positions read does not list the flat listing at all
                'the summary': [Holding(BHP_ASX, 0, 45.0)]}[the_flat_listing_is_in]
        desk = Desk(holdings=[Holding(AMD, 11, 150.0), Holding(BHP_ADR, -20, 60.0, in_summary=False)] + flat)
        if the_flat_listing_is_in == 'the summary':
            listed = desk.get_positions
            desk.get_positions = lambda: [row for row in listed() if row.contract.conId != BHP_ASX.con_id]

        said = protect(desk, 'protect BHP --trail 5 --action BUY', capsys, monkeypatch, json_mode=True)

        assert said.changes == [] and said.exit_code == 1
        assert 'the positions read lists 20 BHP short (conId 4165466)' in said.message
        assert 'Nothing was placed: BHP is also the ticker of conId 4036812, and protect finds a position ' \
               'by its ticker.' in said.message
        assert said.command is None and 'no open position' not in said.message

    def test_why_no_command_is_named_there_it_would_be_sent_for_the_flat_listing(self, capsys, monkeypatch):
        """The command the reply would otherwise name, typed while the summary has the flat listing alone: with a size
        typed the stop goes out on ITS contract. (Where the summary has the held one too, that is the one: tests/test_two_listing_book.py.)"""
        desk = Desk(holdings=[Holding(BHP_ADR, -20, 60.0, daily_pnl=2.0, in_summary=False), Holding(AMD, 11, 150.0, daily_pnl=5.0),
                              Holding(BHP_ASX, 0.0, 45.0, daily_pnl=10.0)])

        said = protect(desk, 'protect BHP --stop 70 --action BUY', capsys, monkeypatch, json_mode=True)
        assert said.command is None and 'conId 4036812' in said.message

        typed = protect(desk, 'protect BHP --stop 70 --action BUY --quantity 20', capsys, monkeypatch,
                        json_mode=True)
        assert typed.rpc.only('place_standalone_order').con_id == BHP_ASX.con_id


# --------------------------------------------------------------------------
# 3 and 4. The read lists nothing; the read cannot be made
# --------------------------------------------------------------------------

class TestThePositionsReadDoesNotListIt:
    @BOTH_MODES
    @pytest.mark.parametrize('book', [_nothing_of_shop,
                                      lambda: Desk(holdings=[Holding(AMD, 11, 150.0), Holding(SHOP, 0, 90.0)]),
                                      lambda: Desk(holdings=[])],
                             ids=['in neither read', 'flat in both', 'an empty book'])
    def test_the_old_sentence_stays_and_the_exit_status_is_1(self, book, capsys, monkeypatch, json_mode):
        said = protect(book(), 'protect SHOP --stop 99 --action BUY', capsys, monkeypatch, json_mode=json_mode)

        assert said.changes == [] and said.reads == ['get_portfolio_summary', 'get_positions']
        assert said.message == f'SHOP: {OLD_SENTENCE}'
        assert said.command is None
        assert said.exit_code == 1

    @BOTH_MODES
    def test_a_read_that_cannot_be_made_is_said_to_be_that(self, capsys, monkeypatch, json_mode):
        desk = _valued_amd_only()

        def no_answer():
            raise RuntimeError('the service did not answer get_positions')
        desk.get_positions = no_answer

        said = protect(desk, 'protect SHOP --stop 99 --action BUY', capsys, monkeypatch, json_mode=json_mode)

        assert said.changes == [] and said.reads == ['get_portfolio_summary', 'get_positions']
        assert OLD_SENTENCE not in said.message
        assert said.message == (
            'SHOP: no open position found in the portfolio summary, and whether the positions read lists one '
            'could not be checked - the positions read could not be made (RuntimeError: the service did not '
            'answer get_positions). Nothing was placed.')
        assert said.command is None and said.exit_code == 1

    def test_a_size_that_is_no_number_is_not_a_position_and_not_none(self, capsys, monkeypatch):
        desk = Desk(holdings=[Holding(AMD, 11, 150.0), Holding(SHOP, float('nan'), 90.0, in_summary=False)])

        said = protect(desk, 'protect SHOP --stop 99 --action BUY', capsys, monkeypatch, json_mode=True)

        assert said.changes == [] and said.command is None and said.exit_code == 1
        assert OLD_SENTENCE not in said.message
        assert 'could not be checked' in said.message
        assert 'the positions read lists conId 100003 with a size that is not a number (nan)' in said.message


# --------------------------------------------------------------------------
# 6. The path that places an order is as it was: one read
# --------------------------------------------------------------------------

class TestAProtectThatHasItsSizeAsksNothingMore:
    @BOTH_MODES
    def test_a_row_that_answers_is_the_only_read(self, capsys, monkeypatch, json_mode):
        said = protect(_valued_amd_only(), 'protect AMD --stop 120', capsys, monkeypatch, json_mode=json_mode)

        assert said.reads == ['get_portfolio_summary']
        assert said.changes == [('place_standalone_order', 'SELL', 11.0)]
        order = said.rpc.only('place_standalone_order')
        assert (order.con_id, order['order_type'], order['aux_price']) == (AMD.con_id, 'STP', 120.0)
        assert said.exit_code == 0

    @pytest.mark.parametrize('book', [_valued_amd_only, _a_flat_row_of_shop, _nothing_of_shop],
                             ids=['no row', 'a flat row', 'in neither read'])
    def test_with_a_quantity_typed_the_positions_are_not_asked(self, book, capsys, monkeypatch):
        """`--quantity` is a size: the handler goes on as it always did (here to the SDK, which
        places the stop it was asked for), and the extra read is not made."""
        said = protect(book(), 'protect SHOP --stop 99 --action BUY --quantity 40 --force', capsys, monkeypatch,
                       json_mode=True)

        assert said.reads == ['get_portfolio_summary']
        assert said.changes == [('place_standalone_order', 'BUY', 40.0)]


# --------------------------------------------------------------------------
# The words of BUG-366: a ticker typed in another case
# --------------------------------------------------------------------------

class TestATickerThatDiffersOnlyInCase:
    @BOTH_MODES
    @pytest.mark.parametrize('typed, held', [('amd', 'AMD'), ('Amd', 'AMD'), ('shop', 'SHOP')],
                             ids=['amd', 'Amd', 'held in the positions read alone'])
    def test_the_reply_names_the_held_one(self, typed, held, capsys, monkeypatch, json_mode):
        said = protect(_valued_amd_only(), f'protect {typed} --stop 120', capsys, monkeypatch, json_mode=json_mode)

        assert said.changes == []                                   # words only: nothing is matched or placed
        assert said.message == f'{typed}: no position is called {typed}; {held} is held. Nothing was placed.'
        assert said.exit_code == 1

    def test_a_flat_row_in_another_case_is_not_called_held(self, capsys, monkeypatch):
        desk = Desk(holdings=[Holding(AMD, 0, 150.0), Holding(SHOP, -40, 90.0)])
        said = protect(desk, 'protect amd --stop 120', capsys, monkeypatch, json_mode=True)
        assert said.message == f'amd: {OLD_SENTENCE}' and said.exit_code == 1

    def test_the_held_one_is_named_when_the_positions_read_fails(self, capsys, monkeypatch):
        desk = _valued_amd_only()
        desk.get_positions = lambda: (_ for _ in ()).throw(RuntimeError('no answer'))
        said = protect(desk, 'protect amd --stop 120', capsys, monkeypatch, json_mode=True)
        assert said.message == 'amd: no position is called amd; AMD is held. Nothing was placed.'

    def test_the_ticker_as_it_is_held_is_still_protected(self, capsys, monkeypatch):
        said = protect(_valued_amd_only(), 'protect AMD --stop 120', capsys, monkeypatch, json_mode=True)
        assert said.changes == [('place_standalone_order', 'SELL', 11.0)]


def test_none_of_the_new_sentences_has_a_word_a_caller_files_replies_by(capsys, monkeypatch):
    """Rule R9. (The reason a read failed is the service's own text and is quoted as it is.)"""
    two = Desk(holdings=[Holding(BHP_ASX, 300, 45.0, in_summary=False), Holding(BHP_ADR, -20, 60.0, in_summary=False)])
    unreadable = Desk(holdings=[Holding(SHOP, float('nan'), 90.0, in_summary=False)])
    for desk, argv in ((_valued_amd_only(), 'protect SHOP --stop 99 --action BUY'),
                       (_a_flat_row_of_shop(), 'protect SHOP --take-profit 70 --action BUY'),
                       (two, 'protect BHP --stop 40'),
                       (unreadable, 'protect SHOP --stop 99'),
                       (_valued_amd_only(), 'protect amd --stop 120')):
        said = protect(desk, argv, capsys, monkeypatch, json_mode=True)
        assert said.exit_code == 1 and OLD_SENTENCE not in said.message
        assert not [word for word in FILING_WORDS if word.lower() in said.message.lower()], said.message
