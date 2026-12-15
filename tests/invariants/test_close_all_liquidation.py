"""Closing everything closes everything.

Invariant of record (G79): ``close-all-positions`` is the liquidation command. For
every book it can meet -

1. *Consent first.* Without ``--yes`` (or a typed ``y`` on a terminal), and under
   ``--dry-run``, nothing is cancelled and nothing is sent.
2. *The right orders.* With consent, the working orders are cancelled ONCE, before
   any close, and then exactly one market order goes out for every non-zero
   position: on that position's own conId, on the side that reduces it (SELL a
   long, BUY a short), for the size held. A flat row gets nothing. A sign error
   here doubles the book instead of flattening it.
3. *One failure never strands the rest.* Whatever happens to one close - refused,
   or never answered - every other position is still closed, and the caller is
   told (a non-zero exit status, and for a refusal the server's own reason). The
   stops were cancelled in step 2: a position that is skipped after that is open
   AND unprotected.
4. *Never twice.* Whatever is not answered - the cancel-all, any of the closes;
   the client's own timeout, a dropped connection, a reply that cannot be read -
   no position is sent a second order, through the direct order entry or any
   other; what IS sent is still nothing but the book's own closing orders, after
   the one cancel-all; and the exit status says the liquidation is incomplete. A
   close that was not answered may be working all the same: a second one, sent
   when the first has filled, opens the opposite position.

   "Not answered" is every way the client under the SDK ends a call in an
   exception, and that is not something written down here: each ending is MADE
   by that client, over a scripted wire (``UNANSWERED`` in the harness) - its
   own verdicts for a request that never left and for one that got no reply,
   every class it rebuilds by name from a failure on the far side, and its
   RPCError for a failure of a type it does not know.

   There is a third way for a call to end, between "answered" and "not
   answered": it RETURNS, and what it returns is not an answer. The client
   reads a reply's result only when it is a list; whatever else the reply
   carries it hands on unread - None when the handler returned nothing, a
   mapping, a word, a number (``NOT_AN_ANSWER`` in the harness, each made by
   that client). The request was received, so the order may be working:
   statement 4 holds of such a call as of one that raised - nothing is sent
   twice, nothing else is sent, the exit status is 1
   (TestACallThatComesBackWithNoAnswer). Statement 3 does not hold of it: the
   last finding of this docstring.
5. *An answer is final.* Whatever a close is ANSWERED with - placed; refused with
   nothing sent; the reduction placed and the opening refused; UNKNOWN, in the
   server's own words (the order may be working); a failure with no reason, or
   in any words at all - the liquidation does not send that close again, and
   does not cancel again: every position's own closing order goes out exactly
   once, after the one cancel-all, and nothing else is asked of trader_service.
   The same holds for the cancel-all, whatever IT is answered with. (Statement 3
   says a refused close does not stop the others. This one says the refusal -
   or the UNKNOWN - is not tried a second time.)

   "Any words" is drawn without one character, "[". Words the console reads as
   markup end the command where they are printed: nothing is sent twice then
   either, but the positions after that close are not sent at all, which is
   statement 3 failing - the finding at the end of this docstring, pinned there.

   (The finding it points to is NEW-WP-29-1, which was the last of this
   docstring when that was written; NEW-WP-29-3 has been added after it.)

   That paragraph speaks of the two properties it was written beside, and of
   words drawn at random. Random words do not hold "any words" - a second
   attempt keyed on 'Broken pipe' never meets it in forty random characters -
   so "any words", here and in statement 4 (a far-side failure "with any
   words"), is three things more, in TestTheWordsOfTheFarSide:

   * the far side's OWN sentences for a link that broke under the order, around
     what the operating system says of the failed call - walked for every errno
     it has, as the words of an answer, as the words of a far-side failure, and
     as the error itself (the client rebuilds a class of its own for many);
   * words WITH brackets, through whatever the console does with them: where it
     raises on them the command ends, and still nothing was sent twice;
   * words that ANSWER FOR THEMSELVES whatever they are asked - yes to
     everything, no to everything, or by a coin for each question - so that a
     second attempt keyed on the presence, or on the absence, of any word at
     all meets words that have it, or lack it, without the word being known
     here.

   What is NOT excluded, and is not claimed by "any words": a second attempt
   keyed on the characters by something that does not ASK the words - a
   regular expression matched against them, a digest of them, a copy of them
   inside another sentence - for a word that is in none of the sentences
   above. Words are walked, drawn and made to answer; they are not all words.

   And the far side says what it says in more than one PLACE. The answer the
   real order entry gives a placement that failed has the words twice: in
   its error, and in the exception it carries beside it. An answer also
   carries warnings, the outcome of each half of an order, and the trade,
   which says what the broker's status is. And for a far-side failure of a
   class the client does not know, the client's RPCError keeps the far
   side's NAME and ARGUMENTS beside a sentence of its own that has no more
   than the first of them. A second attempt that asked the answer's
   exception, or what the RPCError kept, the very question the three things
   above answer for an error's words passed every test here. "Any words" is
   any words in ANY of those places (TestEveryPlaceTheWordsAreIn):

   * the answers of the real order entry for a link that broke - the words in
     the error AND the exception itself (``as_the_order_entry_answers`` in
     the harness; tests/test_sdk_direct_order_unknown.py holds it to the
     service's own order entry, run as it is) - walked for every errno, for
     each thing a placement ends in then;
   * what the far side's handler RAISED, sent as the real server sends it -
     the name of the exception's own class and its arguments: the class a
     socket really raises (BrokenPipeError, not OSError), and the service's
     own exception around it - walked for every errno;
   * words that answer for themselves in every one of those places;
   * and, because a NAME is more often looked up than asked: the far side's
     failure under the name of every exception class there is to raise.

   Not excluded by that either: a name that is no loaded class's, looked up
   or matched without being asked.

   "Whatever IT is answered with" is, for the cancel-all, also what the real
   one answers: a success that carries the ids of the orders it cancelled - a
   liquidation of positions that have stops finds some - and its own failure,
   which names the ones it could not cancel (``CANCEL_ALL_ANSWERS`` in the
   harness: trader_service's own cancel-all, over a book of working orders).

HOW the command words its report is not part of this: the lines it prints today
are pinned in tests/test_helper_argv_contract.py, where rewording them is not a
revision of the spec.

Everything below the command line is real: the parser, ``main()``, the handler,
``MMR.portfolio()``, ``MMR.cancel_all()`` and ``MMR.close_position()``. The fake is
the RPC client, which reports the account and records the orders it is asked for.

Scope: the books here are ones NO STRATEGY OWNS (the fake answers
``list_strategy_holdings`` with none). A holding a strategy attributes to itself
is closed through that strategy's executor, not by a direct market order, so
"exactly one market order for the size held" (statement 2) is a statement about
operator-owned positions; the hand-over to the executor is not this file's.

BUG-76, repaired since: the loop over positions had no isolation, and
``MMR.close_position`` let an RPC timeout out as an exception - the first close
that did not answer ended the liquidation. Statement 3 was xfail(strict) for a
close that raises until then.

Statement 4 held before that repair, and has to go on holding after it:
it does not say HOW MANY of the other positions are attempted (that is statement
3), only that nothing is sent twice and nothing else is sent. Until it was
written, the only tests in which a close's RPC raised were the strict xfails -
which fail today whatever is sent - so a ``close_position`` that tried again
after a timeout passed every test.

Found while writing this file, and xfail(strict) under its own marker: the
cancel-all in step 2 has no isolation either. One that does not answer ends the
command before any close is sent, although the handler carries on after a
cancel-all that is REFUSED.

Found while writing statement 5 (NEW-WP-29-1, registered as BUG-126), and
repaired since - its tests were xfail(strict) under a marker of their own until
then: statement 3 was false for a refusal whose WORDS the console reads as
markup. The report lines put the server's words between console tags without
escaping them. Words that contain a closing tag - "[/stop 1090]", a path in
brackets - raised inside the loop and ended the liquidation there, with the
positions after it never attempted (the outcome of BUG-76, reached by a close
that WAS answered); in the cancel-all's refusal they ended it before any close.
And words in [lower-case brackets] were dropped from the reason the caller
read. The properties of statements 4 and 5 draw their words without "[" for
that reason, and say so where they do.

Found while writing statement 4 for a call that comes back with no answer
(NEW-WP-29-3): ``MMR.close_position`` and the handler take whatever the client
hands back for an answer. A close that came back with something that is not
one ended the liquidation where it is read (AttributeError), and the positions
after it were never attempted although their stops were cancelled - the
outcome of BUG-76, reached by a call that RETURNED. That half was repaired
with BUG-76 (the loop reports such a close and goes on) and its test runs as a
plain test. The other half stands, xfail(strict) under the marker: a
cancel-all that comes back so ends the command before any close is sent.

Added since (BUG-354): statement 3 for a close that RAISES in words the console
reads as a closing tag. The cases of NEW-WP-29-1 are closes that were ANSWERED
in such words, and the words a raising close is drawn with leave out "[". The
repair of BUG-76 reports a close that raised and goes on - and that report
carries the exception's words, so it is one more line that can end the
liquidation part-way on them, or lose them. The console library's own error is
such an exception: its message quotes the tag it could not read.
"""
from __future__ import annotations

from collections import Counter
from types import SimpleNamespace

import pytest
from hypothesis import assume, given, settings
from hypothesis import strategies as st

from agent_surface_harness import (AccountRpc, Holding, SentOrder, no_role_from_the_shell,  # noqa: F401 (fixture)
                                   run_mmr, sdk_over)
from agent_surface_harness import nothing_leaves_the_process  # noqa: F401 (fixture: a test starts no process)
from agent_surface_harness import REBUILT_BY_NAME, UNANSWERED, far_side
from agent_surface_harness import ANSWERS
from agent_surface_harness import (OS_SAYS, WordsThatAnswer, a_receipt_that_never_came, in_words_that_answer,
                                   the_answer_to_an_intent)
from agent_surface_harness import NOT_AN_ANSWER, Replied
from agent_surface_harness import CANCEL_ALL_ANSWERS, WorkingOrders
from agent_surface_harness import (THE_LINK_BROKE, answer_in_words_that_answer, as_the_order_entry_answers,
                                   every_exception_class_there_is, raised_on_the_far_side, the_os_error,
                                   the_services_own_exception)
import errno
import os
from hypothesis import event
from rich.errors import MarkupError
from trader.common.reactivex import SuccessFail

_SETTINGS = settings(max_examples=150, deadline=None)

NO_ANSWER_OBJECT = pytest.mark.xfail(strict=True, reason=(
    "NEW-WP-29-3: close-all-positions takes whatever the RPC client hands back for an answer - a cancel-all that "
    "comes back with no answer object (None when the handler returned nothing, a mapping, a word) raises "
    "AttributeError where the handler reads it and ends the command before any close is sent. (A CLOSE that comes "
    "back so no longer ends the liquidation: repaired with BUG-76.)"))

# Words of a refusal that the console reads as a closing tag.
_READ_AS_A_CLOSING_TAG = {
    'the stop that holds the shares': (
        'DEFERRED: SELL 100 of conId 9599491 not placed: all held are reserved by working reductions [/stop 1090]'),
    'the path of a log file': (
        'REJECTED: the order journal is not writable - see [/home/trader/.local/share/mmr/logs/trader_service.log]'),
    'a bare one': 'REJECTED: [/]',
}


def _the_console_librarys_own_error() -> MarkupError:
    """What the console library raises on words it read as a closing tag: made by
    the library, from a report line as it was once printed. Its message QUOTES
    the tag - so a report that failed on such words, and is then reported
    itself, meets the same words again."""
    from rich.markup import render
    try:
        render('[red]Close F: failed — ' + _READ_AS_A_CLOSING_TAG['the stop that holds the shares'] + '[/red]')
    except MarkupError as error:
        return error
    raise AssertionError('the console library read "[/stop 1090]" without raising: this is no closing tag to it')


# What a close RAISES - the call ended in an exception, which is not an answer -
# in words the console reads as a closing tag (BUG-354). The far side's failure
# as the real client hands it on, and the console library's own error.
_RAISED_IN_WORDS_READ_AS_A_CLOSING_TAG = {
    'the stop that holds the shares': lambda: far_side(
        'RuntimeError', _READ_AS_A_CLOSING_TAG['the stop that holds the shares']).of('place_order_simple'),
    'the path of a log file': lambda: far_side(
        'RuntimeError', _READ_AS_A_CLOSING_TAG['the path of a log file']).of('place_order_simple'),
    "the console library's own error": _the_console_librarys_own_error,
}

# Two listings of one ticker (BHP in Sydney and its ADR), a currency pair's base,
# a ticker with a blank in it: a symbol does not name a position, a conId does.
_listing = st.sampled_from([
    ('BHP', 'AUD', 'ASX'), ('BHP', 'USD', 'NYSE'), ('GOOGL', 'USD', 'NASDAQ'), ('0700', 'HKD', 'SEHK'),
    ('BRK B', 'USD', 'NYSE'), ('WDS', 'AUD', 'ASX'), ('F', 'USD', 'NYSE'),
])
_magnitude = st.one_of(st.integers(min_value=1, max_value=250_000).map(float),
                       st.floats(min_value=1e-4, max_value=5e4, allow_nan=False, allow_infinity=False))
_position = st.one_of(st.just(0.0), _magnitude, _magnitude.map(lambda size: -size))


@st.composite
def _books(draw, min_open: int = 0):
    """A portfolio: up to seven rows, long, short, flat and fractional, in several
    currencies, in whatever order the day's P&L puts them."""
    con_ids = draw(st.lists(st.integers(min_value=1, max_value=900_000_000), max_size=7, unique=True))
    book = []
    for con_id in con_ids:
        symbol, currency, exchange = draw(_listing)
        book.append(Holding(symbol, con_id, draw(_position), currency=currency, exchange=exchange,
                            primary=exchange, price=draw(st.floats(min_value=0.01, max_value=5000)),
                            daily_pnl=draw(st.floats(min_value=-5000, max_value=5000))))
    assume(sum(1 for holding in book if holding.position != 0) >= min_open)
    return book


def _closes(book) -> Counter:
    """The orders that flatten ``book`` - written out here, not taken from the code."""
    return Counter(SentOrder(h.con_id, h.symbol, 'SELL' if h.position > 0 else 'BUY', abs(h.position), True, None)
                   for h in book if h.position != 0)


def _liquidate(rpc, *argv, stdin: str = ''):
    return run_mmr(['close-all-positions', *argv], sdk_over(rpc), stdin=stdin)


def _cancelled_before_any_close(rpc) -> bool:
    cancels = [index for index, name in enumerate(rpc.names) if name == 'cancel_all']
    closes = [index for index, name in enumerate(rpc.names) if name == 'place_order_simple']
    return len(cancels) == 1 and (not closes or cancels[0] < min(closes))


class TestConsentFirst:
    @_SETTINGS
    @given(book=_books(), how=st.sampled_from([('--dry-run',), (), ('--dry-run', '--yes')]),
           piped=st.sampled_from(['', 'y\n', 'yes\n']))
    def test_without_consent_nothing_is_cancelled_and_nothing_is_sent(self, book, how, piped):
        """No flag, a `y` on a pipe, or a dry run (which wins over --yes): the book and
        its working orders are untouched."""
        rpc = AccountRpc(book)
        result = _liquidate(rpc, *how, stdin=piped)
        assert rpc.made('cancel_all') == [] and rpc.orders == []
        asked_and_refused = any(h.position != 0 for h in book) and '--dry-run' not in how
        assert result.returncode == (1 if asked_and_refused else 0)


class TestTheRightOrders:
    @_SETTINGS
    @given(book=_books())
    def test_every_open_position_is_closed_on_its_own_conid_on_the_reducing_side_for_its_size(self, book):
        rpc = AccountRpc(book)
        result = _liquidate(rpc, '--yes')
        assert Counter(rpc.orders) == _closes(book)
        if _closes(book):
            assert _cancelled_before_any_close(rpc)
        else:
            assert rpc.made('cancel_all') == []          # nothing to close: the working orders are left alone
        assert result.returncode == 0

    def test_a_long_a_short_and_two_listings_of_one_ticker(self):
        """The property above on a book a person can read."""
        book = [Holding('F', 9599491, 100.0, daily_pnl=14.0),
                Holding('BHP', 4036812, -340.0, currency='AUD', exchange='ASX', primary='ASX', daily_pnl=-9.0),
                Holding('BHP', 14094, 55.0, exchange='NYSE', primary='NYSE', daily_pnl=3.0),
                Holding('GOOGL', 208813719, 0.0, primary='NASDAQ', daily_pnl=1.0)]
        rpc = AccountRpc(book)
        result = _liquidate(rpc, '--yes')
        assert rpc.orders == [SentOrder(9599491, 'F', 'SELL', 100.0, True, None),
                              SentOrder(14094, 'BHP', 'SELL', 55.0, True, None),
                              SentOrder(4036812, 'BHP', 'BUY', 340.0, True, None)]
        assert _cancelled_before_any_close(rpc) and result.returncode == 0


class TestOneFailureNeverStrandsTheRest:
    @_SETTINGS
    @given(book=_books(min_open=1), data=st.data(), cancel_refused=st.booleans())
    def test_a_refused_close_or_a_refused_cancel_stops_nothing_and_is_reported(self, book, data, cancel_refused):
        """Any subset of the closes answered with a refusal, and the cancel-all itself
        refused or not: every position is still attempted, the server's reason for
        each refusal reaches the caller, and the exit status says the liquidation
        is incomplete exactly when a close was refused. (What is printed about a
        close that was NOT refused is not judged here beyond that status: how the
        report is worded is pinned in tests/test_helper_argv_contract.py.)"""
        open_rows = [h for h in book if h.position != 0]
        refused = set(data.draw(st.lists(st.sampled_from([h.con_id for h in open_rows]), unique=True)))
        answers = {'cancel_all': lambda: SuccessFail.fail(error='cancel failed: not connected')} if cancel_refused else {}
        rpc = AccountRpc(book, refuses=refused, **answers)
        result = _liquidate(rpc, '--yes')
        assert Counter(rpc.orders) == _closes(book)
        assert _cancelled_before_any_close(rpc)
        told = {con_id for con_id, reason in rpc.refusals.items() if reason in result.flat}
        assert set(rpc.refusals) == refused == told       # refused exactly those, and the caller was told why
        assert result.returncode == (1 if refused else 0)

    @_SETTINGS
    @given(book=_books(min_open=2), data=st.data())
    def test_a_close_that_never_answers_stops_nothing_and_is_reported(self, book, data):
        """Any non-empty subset of the closes times out at the RPC (the order lock is
        held, the server is slow): every OTHER position is still attempted. Once the
        stops are cancelled there is no acceptable reason to skip a position."""
        open_rows = [h for h in book if h.position != 0]
        silent = set(data.draw(st.lists(st.sampled_from([h.con_id for h in open_rows]), min_size=1, unique=True)))
        rpc = AccountRpc(book, raises=silent)
        result = _liquidate(rpc, '--yes')
        assert Counter(rpc.orders) == _closes(book), (
            f'attempted {[order.symbol for order in rpc.orders]} of {[h.symbol for h in open_rows]}')
        assert result.returncode == 1


    @_SETTINGS
    @given(book=_books(min_open=1))
    def test_a_cancel_all_that_never_answers_does_not_end_the_liquidation(self, book):
        """The first call of the liquidation times out at the RPC. Whether the working
        orders were cancelled is then unknown - which is one more reason to send the
        closes, not one to leave every position open. (A cancel that is REFUSED is
        already handled that way: see above.)"""
        def unanswered():
            raise TimeoutError('RPC cancel_all timed out after 30s')

        rpc = AccountRpc(book, cancel_all=unanswered)
        result = _liquidate(rpc, '--yes')
        assert Counter(rpc.orders) == _closes(book)
        assert result.returncode == 1

    @pytest.mark.parametrize('words', _READ_AS_A_CLOSING_TAG.values(), ids=list(_READ_AS_A_CLOSING_TAG))
    def test_a_refused_close_stops_nothing_whatever_its_words_look_like_to_the_console(self, words):
        """"Whatever happens to one close" includes what the server SAYS about it. The
        BUG-76 book; F's close is refused in words the console reads as a closing
        tag, T's is placed. T is still closed, the reason reaches the caller as it
        was given, and the exit status says the liquidation is incomplete."""
        book = [Holding('F', 9599491, 100.0, primary='NYSE', price=11.37, daily_pnl=5.0),
                Holding('T', 37018770, -34.0, primary='NYSE', price=28.4, daily_pnl=-5.0)]
        rpc = AccountRpc(book, place_order_simple=lambda **order: (
            SuccessFail.fail(error=words) if order['contract'].conId == 9599491 else SuccessFail.success()))
        result = _liquidate(rpc, '--yes')
        assert Counter(rpc.orders) == _closes(book), f'attempted {[order.symbol for order in rpc.orders]}'
        assert words in result.flat and result.returncode == 1

    @pytest.mark.parametrize('words', _READ_AS_A_CLOSING_TAG.values(), ids=list(_READ_AS_A_CLOSING_TAG))
    def test_a_refused_cancel_stops_nothing_whatever_its_words_look_like_to_the_console(self, words):
        """The cancel-all is refused in such words (the property at the top has it
        refused in plain ones): every position is still closed."""
        book = [Holding('F', 9599491, 100.0, primary='NYSE', price=11.37, daily_pnl=5.0),
                Holding('T', 37018770, -34.0, primary='NYSE', price=28.4, daily_pnl=-5.0)]
        rpc = AccountRpc(book, cancel_all=lambda: SuccessFail.fail(error=words))
        result = _liquidate(rpc, '--yes')
        assert Counter(rpc.orders) == _closes(book), f'attempted {[order.symbol for order in rpc.orders]}'
        assert words in result.flat and result.returncode == 0

    def test_the_reason_for_a_refusal_reaches_the_caller_whole_brackets_and_all(self):
        """Statement 3: "for a refusal the server's own reason". Words in lower-case
        brackets raise nothing - both positions are attempted - but the console
        takes them for a style and they are gone from what the caller reads: here,
        WHICH orders hold the shares."""
        book = [Holding('F', 9599491, 100.0, primary='NYSE', price=11.37, daily_pnl=5.0),
                Holding('T', 37018770, -34.0, primary='NYSE', price=28.4, daily_pnl=-5.0)]
        words = ('DEFERRED: SELL 100 of conId 9599491 not placed: all held are reserved by working reductions '
                 '[stop 1090, trail 1091]')
        rpc = AccountRpc(book, place_order_simple=lambda **order: (
            SuccessFail.fail(error=words) if order['contract'].conId == 9599491 else SuccessFail.success()))
        result = _liquidate(rpc, '--yes')
        assert Counter(rpc.orders) == _closes(book) and result.returncode == 1
        assert words in result.flat

    @pytest.mark.parametrize('silent', [9599491, 37018770], ids=['F, the first close', 'T, the last close'])
    @pytest.mark.parametrize('raised', _RAISED_IN_WORDS_READ_AS_A_CLOSING_TAG)
    def test_a_close_that_raises_stops_nothing_whatever_its_words_look_like_to_the_console(self, raised, silent):
        """The three tests above are of a close that was ANSWERED in such words. This
        is the close that RAISES in them (BUG-354): the call ends in an exception
        whose words the console reads as a closing tag - the far side's failure
        naming the stop, or a path in brackets, and the console library's own
        error, which quotes the tag it could not read. The BUG-76 book, each
        close in turn. Every position's own closing order went out exactly once,
        after the one cancel-all, and nothing else was asked for; the words of
        what was raised reach the caller whole; exit status 1."""
        error = _RAISED_IN_WORDS_READ_AS_A_CLOSING_TAG[raised]()
        book = [Holding('F', 9599491, 100.0, primary='NYSE', price=11.37, daily_pnl=5.0),
                Holding('T', 37018770, -34.0, primary='NYSE', price=28.4, daily_pnl=-5.0)]
        rpc = AccountRpc(book, raises={silent: error})
        result = _liquidate(rpc, '--yes')
        assert Counter(rpc.orders) == _closes(book), f'attempted {[order.symbol for order in rpc.orders]}'
        assert _cancelled_before_any_close(rpc)
        assert sorted(rpc.more_than_reads) == ['cancel_all', 'place_order_simple', 'place_order_simple']
        assert str(error) in result.flat and '[/' in str(error)
        assert result.returncode == 1


# What a call that is not answered ends in. Once the request has left, the
# client's own verdict is a timeout (its two wordings); a connection that broke,
# or a failure on the far side, comes back as one of the others. A second attempt
# keyed on ANY of them is the same duplicate.
_NOT_ANSWERED = st.sampled_from([
    (TimeoutError, 'RPC place_order_simple timed out after 30s; outcome UNKNOWN'),
    (TimeoutError, 'RPC place_order_simple: reply unavailable after submission; outcome UNKNOWN'),
    (ConnectionError, 'trader_service closed the connection'),
    (ConnectionResetError, 'Connection reset by peer'),
    (OSError, 'Bad file descriptor'),
    (RuntimeError, 'RPC error (ZMQError): Socket operation on non-socket'),
]).map(lambda failure: failure[0](failure[1]))


def _never_answers(error):
    def unanswered(*args, **kwargs):
        raise error
    return unanswered


# The list above was written by hand, and it is not what the client under the SDK
# raises. `RuntimeError('RPC error (ZMQError): ...')` stands in it for the
# client's own RPCError, which is another class; of the nineteen classes the
# client rebuilds by name from a failure on the far side it has three; and in the
# first property below, the cancel-all goes unanswered in one way only. So a
# ``close_position`` that sent the order again after an RPCError - or after an
# AttributeError, a TypeError, a PermissionError - passed every test here, and so
# did a cancel-all that was asked for again after anything but its timeout.
#
# UNANSWERED (the harness) is not written by hand. Each entry is MADE by the real
# client - one call through it, as it is, over a scripted wire - so what a test
# raises is that client's own class and sentence: for a request that never left,
# for one that got no reply or an unreadable one, for every class it rebuilds
# from a far-side failure, and its wrapper for a type it does not know. Beside
# them, a far-side failure under ANY type name with any words: a second attempt
# keyed on the name the wire carried, or on a word of the message, is the same
# duplicate.
#
# (The words leave out "[". What the console makes of brackets in words that
# come from the far side is not this statement's business.)
_WORDS = st.text(alphabet=st.characters(codec='utf-8', exclude_characters='['), max_size=40)
_TYPE_NAME = st.one_of(
    st.sampled_from(REBUILT_BY_NAME),
    st.sampled_from(['IOException', 'TransactionException', 'InvalidProposalTransition', 'TraderException',
                     'ZMQError', 'BrokenPipeError', 'ConnectionResetError', 'CancelledError', 'Exception']),
    st.from_regex(r'[A-Z][A-Za-z]{2,20}(Error|Exception)', fullmatch=True))
_ENDS_UNANSWERED = st.one_of(st.sampled_from(UNANSWERED), st.builds(far_side, _TYPE_NAME, _WORDS))
# (Since: "on a word of the message" is not left to those random words. The far
# side's own sentences for a link that broke, words with brackets, and words
# that answer for themselves whatever a retry asks of them are in
# TestTheWordsOfTheFarSide; what none of them excludes is said in the docstring,
# under statement 5.)
# (Since, too: "under ANY type name" is not left to those two lists and that
# pattern. The name on the wire is the class of what the far side's handler
# raised, and a second attempt keyed on the name of a real class that is on
# neither list - zmq's 'Again', the service's own 'TraderConnectionException' -
# passed everything here: the names above are DRAWN, and a draw does not meet
# them. In TestEveryPlaceTheWordsAreIn the name the client kept answers for
# itself, and the names are walked: every exception class loaded with the
# trading stack, by its name. Still not excluded: a name that is no loaded
# class's, looked up in a set or matched by a pattern without being asked.)

# A book a person can read, for what is walked and not drawn: a long, a short in
# another currency, a fractional holding.
_READABLE = (Holding('F', 9599491, 100.0, primary='NYSE', price=11.37, daily_pnl=14.0),
             Holding('BHP', 4036812, -340.0, currency='AUD', exchange='ASX', primary='ASX', price=41.6, daily_pnl=-9.0),
             Holding('WDS', 500001, 7.5, currency='AUD', exchange='ASX', primary='ASX', price=24.1, daily_pnl=-20.0))


def _nothing_twice_and_nothing_else(rpc, book, result) -> None:
    """Statement 4, of one liquidation in which a call went unanswered: no position
    was sent a second order; what was sent is closing orders of the book; besides
    its reads the command asked for ONE cancel-all, before any close, and for
    those closes; and it exited 1."""
    sent = Counter(rpc.orders)
    assert not {order: times for order, times in sent.items() if times > 1}, 'a position was sent a second order'
    assert set(sent) <= set(_closes(book)), f'not a closing order of this book: {set(sent) - set(_closes(book))}'
    assert _cancelled_before_any_close(rpc), f'not ONE cancel-all, before the closes: {rpc.more_than_reads}'
    assert sorted(rpc.more_than_reads) == ['cancel_all'] + ['place_order_simple'] * len(rpc.orders)
    assert result.returncode == 1


class TestNeverTwice:
    @_SETTINGS
    @given(book=_books(min_open=1), data=st.data(), cancel=st.sampled_from(['answered', 'refused', 'not answered']))
    def test_whatever_is_not_answered_no_position_is_sent_a_second_order(self, book, data, cancel):
        """Any subset of the closes is not answered, each in its own way (and any of
        the others refused); the cancel-all is answered, refused or not answered
        either - at least one call of the liquidation gets no answer. Then no
        position is sent more than one order; every order that is sent is one of
        the book's closing orders (own conId, reducing side, size held); besides its
        reads the command asked trader_service for ONE cancel-all, before any
        close, and for those closes - nothing through any other order entry, no
        second cancel; and the exit status is 1.

        How many of the OTHER positions are attempted is statement 3 (BUG-76,
        above). This is what a repair of it may not break."""
        open_ids = [h.con_id for h in book if h.position != 0]
        silent = data.draw(st.dictionaries(st.sampled_from(open_ids), _NOT_ANSWERED,
                                           min_size=0 if cancel == 'not answered' else 1))
        refused = set(data.draw(st.lists(st.sampled_from(open_ids), unique=True))) - set(silent)
        answers = {'refused': {'cancel_all': lambda: SuccessFail.fail(error='cancel failed: not connected')},
                   'not answered': {'cancel_all': _never_answers(TimeoutError(
                       'RPC cancel_all timed out after 30s; outcome UNKNOWN'))}}.get(cancel, {})
        rpc = AccountRpc(book, refuses=refused, raises=silent, **answers)
        result = _liquidate(rpc, '--yes')
        sent = Counter(rpc.orders)
        assert not {order: times for order, times in sent.items() if times > 1}, 'a position was sent a second order'
        assert set(sent) <= set(_closes(book)), f'not a closing order of this book: {set(sent) - set(_closes(book))}'
        assert _cancelled_before_any_close(rpc)
        assert sorted(rpc.more_than_reads) == ['cancel_all'] + ['place_order_simple'] * len(rpc.orders)
        assert result.returncode == 1

    @_SETTINGS
    @given(book=_books(min_open=1), data=st.data(), cancel=st.sampled_from(['answered', 'refused', 'not answered']))
    def test_however_the_client_ends_a_call_no_position_is_sent_a_second_order(self, book, data, cancel):
        """The statement above over the endings the client really has. Any subset of
        the closes ends the way the real client ends a call that gets no answer
        (each in its own way, any of the others refused), and so does the
        cancel-all when it is the one - no longer in a single way, its timeout.
        Then no position is sent a second order, what is sent is the book's own
        closing orders, trader_service was asked for ONE cancel-all before them
        and for nothing else, and the exit status is 1."""
        open_ids = [h.con_id for h in book if h.position != 0]
        silent = data.draw(st.dictionaries(st.sampled_from(open_ids), _ENDS_UNANSWERED,
                                           min_size=0 if cancel == 'not answered' else 1))
        refused = set(data.draw(st.lists(st.sampled_from(open_ids), unique=True))) - set(silent)
        answers = {}
        if cancel == 'refused':
            answers['cancel_all'] = lambda: SuccessFail.fail(error='cancel failed: not connected')
        elif cancel == 'not answered':
            answers['cancel_all'] = _never_answers(data.draw(_ENDS_UNANSWERED).of('cancel_all'))
        rpc = AccountRpc(book, refuses=refused, **answers,
                         raises={con_id: ending.of('place_order_simple') for con_id, ending in silent.items()})
        _nothing_twice_and_nothing_else(rpc, book, _liquidate(rpc, '--yes'))

    @pytest.mark.parametrize('ending', UNANSWERED, ids=lambda ending: ending.how)
    @pytest.mark.parametrize('silent', [h.con_id for h in _READABLE], ids=[h.symbol for h in _READABLE])
    def test_each_close_in_turn_ends_in_each_way_the_client_has(self, silent, ending):
        """Walked, not drawn - EVERY ending of the client, for each close of a book in
        turn - so that no class the client can raise is left to the luck of a draw.
        The close that got no answer did go out, once."""
        rpc = AccountRpc(_READABLE, raises={silent: ending.of('place_order_simple')})
        _nothing_twice_and_nothing_else(rpc, _READABLE, _liquidate(rpc, '--yes'))
        (lost,) = [order for order in _closes(_READABLE) if order.con_id == silent]
        assert rpc.orders.count(lost) == 1

    @pytest.mark.parametrize('ending', UNANSWERED, ids=lambda ending: ending.how)
    def test_the_cancel_all_ends_in_each_way_the_client_has(self, ending):
        """The same walk for the first call of the liquidation: asked for ONCE, however
        the client gave up on it - and whatever goes out after it (nothing, today:
        the finding at the top) is closing orders, each once."""
        rpc = AccountRpc(_READABLE, cancel_all=_never_answers(ending.of('cancel_all')))
        _nothing_twice_and_nothing_else(rpc, _READABLE, _liquidate(rpc, '--yes'))
        assert rpc.more_than_reads.count('cancel_all') == 1


# What trader_service ANSWERS a close with (statement 5). The five kinds it has
# are the harness's ANSWERS. Two more, walked with them: a refusal in words that
# are none of those five's, and a success that carries the trade - the fake's own
# success carries nothing, and a command that "confirms" by sending again has
# sent a second order.
_EVERY_KIND = {
    **ANSWERS,
    'rejected, in words of the broker': lambda: SuccessFail.fail(error='REJECTED: broker error 201 - Order rejected'),
    'placed, and the trade came back': lambda: SuccessFail.success(
        obj=SimpleNamespace(order=SimpleNamespace(orderId=1090))),
}
# (The harness's table has since grown beyond its five kinds, by the same verdicts
# carrying what an answer can carry besides its words: the trade, the working
# exits the placement replaced, the exception the server had. A second attempt
# keyed on any of those passed everything here. They come in through ``**ANSWERS``
# and are walked and drawn with the rest - the two rows written out above among
# them, under names of their own. The last test of the class below says which
# fields the walk covers.)

# And, drawn: a failure in ANY words, under each prefix the server uses or none,
# said to have sent nothing or not. A second attempt keyed on the words of a
# failure is the same duplicate as one keyed on its kind.
_SAID = st.one_of(st.none(), _WORDS, st.builds(
    lambda prefix, words: prefix + words,
    st.sampled_from(['UNKNOWN: ', 'DEFERRED: ', 'PARTIAL: ', 'REJECTED: ', 'refused: ', 'Order rejected - reason: ']),
    _WORDS))
_ANSWER = st.one_of(
    st.sampled_from(sorted(_EVERY_KIND)).map(_EVERY_KIND.get),
    st.builds(lambda said, never_sent: (lambda: (SuccessFail.never_sent if never_sent else SuccessFail.fail)(error=said)),
              _SAID, st.booleans()))


def _each_close_once_and_nothing_else(rpc, book) -> None:
    """Statement 5, of one liquidation in which every call was answered: each
    position's own closing order went out exactly once, after ONE cancel-all, and
    trader_service was asked for nothing else."""
    assert Counter(rpc.orders) == _closes(book)
    assert _cancelled_before_any_close(rpc), f'not ONE cancel-all, before the closes: {rpc.more_than_reads}'
    assert sorted(rpc.more_than_reads) == ['cancel_all'] + ['place_order_simple'] * sum(_closes(book).values())


class TestAnAnswerIsFinal:
    @_SETTINGS
    @given(book=_books(min_open=1), data=st.data())
    def test_whatever_the_closes_and_the_cancel_all_are_answered_every_close_goes_out_exactly_once(self, book, data):
        """Every close is ANSWERED, each in its own way, and so is the cancel-all:
        placed (with the trade or without); refused with nothing sent; the
        reduction placed and the opening refused; UNKNOWN in the server's own
        words; a failure with no reason, or in any words. Then each position's own
        closing order went out exactly once, after the one cancel-all; nothing
        else was asked of trader_service; and the exit status is 0 exactly when
        every close was placed."""
        open_ids = [h.con_id for h in book if h.position != 0]
        answered = {con_id: data.draw(_ANSWER) for con_id in open_ids}
        cancelled = data.draw(_ANSWER)
        rpc = AccountRpc(book, place_order_simple=lambda **order: answered[int(order['contract'].conId)](),
                         cancel_all=lambda: cancelled())
        result = _liquidate(rpc, '--yes')
        _each_close_once_and_nothing_else(rpc, book)
        assert result.returncode == (0 if all(answered[con_id]().is_success() for con_id in open_ids) else 1)

    @pytest.mark.parametrize('answer', _EVERY_KIND)
    @pytest.mark.parametrize('one', [None, *(h.con_id for h in _READABLE)],
                             ids=['every close', *(h.symbol for h in _READABLE)])
    def test_each_kind_of_answer_for_every_close_of_a_book_and_for_each_close_in_turn(self, one, answer):
        """Walked: each kind of answer, given to every close of the book, and to each
        close in turn while the others are placed."""
        def place(**order):
            return (_EVERY_KIND[answer] if one in (None, int(order['contract'].conId)) else ANSWERS['placed'])()

        rpc = AccountRpc(_READABLE, place_order_simple=place)
        result = _liquidate(rpc, '--yes')
        _each_close_once_and_nothing_else(rpc, _READABLE)
        assert result.returncode == (0 if _EVERY_KIND[answer]().is_success() else 1)

    @pytest.mark.parametrize('answer', _EVERY_KIND)
    def test_each_kind_of_answer_for_the_cancel_all(self, answer):
        """The cancel-all is asked for once whatever it is answered with, and the
        closes go out after it all the same (a cancel that failed is a warning,
        and whether the working orders are gone is then not known: one more reason
        to close, none to cancel again)."""
        rpc = AccountRpc(_READABLE, cancel_all=lambda: _EVERY_KIND[answer]())
        result = _liquidate(rpc, '--yes')
        _each_close_once_and_nothing_else(rpc, _READABLE)
        assert result.returncode == 0

    def test_the_kinds_that_are_walked_vary_everything_an_answer_carries(self):
        """So that "whatever it is answered with" is not five wordings: among the
        kinds walked above there is a success and a failure; an answer with words
        and one without; one that says nothing was sent; one that carries the
        trade, one the working exits it replaced, one the exception the server
        had, one the outcome of each half of the order."""
        answers = [make() for make in _EVERY_KIND.values()]
        assert {answer.is_success() for answer in answers} == {True, False}
        assert any(answer.error for answer in answers) and any(
            not answer.is_success() and not answer.error for answer in answers)
        for carried in ('not_submitted', 'obj', 'warnings', 'exception', 'execution_outcome'):
            assert any(getattr(answer, carried, None) for answer in answers), f'no kind carries {carried}'

    @pytest.mark.parametrize('answer', CANCEL_ALL_ANSWERS)
    def test_the_cancel_all_answered_as_trader_service_answers_one_is_asked_for_once(self, answer):
        """The kinds above are what an ORDER is answered with. What the cancel-all is
        answered with by the real service is its own: a success that carries the
        ids of what it cancelled (none; two; one), and a failure that names the
        orders it could not cancel. A liquidation that asks again when the first
        answer names orders - "until nothing is left" - or when it names orders
        that are still working, has asked twice: the second cancel-all can arrive
        after the closes have gone out, and cancel them. Asked for ONCE; the
        closes go out after it, each once; exit status 0."""
        rpc = AccountRpc(_READABLE, cancel_all=CANCEL_ALL_ANSWERS[answer]())
        result = _liquidate(rpc, '--yes')
        _each_close_once_and_nothing_else(rpc, _READABLE)
        assert result.returncode == 0

    @_SETTINGS
    @given(book=_books(min_open=1), working=st.lists(st.integers(min_value=1, max_value=99_999), unique=True,
                                                     max_size=6), data=st.data())
    def test_whatever_was_working_the_cancel_all_is_asked_for_once(self, book, working, data):
        """Any book, any working orders, any of them not cancellable just now: the
        real service's answer to the cancel-all, whatever it is, is final."""
        in_the_way = data.draw(st.sets(st.sampled_from(working))) if working else set()
        orders = WorkingOrders(*working, in_the_way=in_the_way)
        rpc = AccountRpc(book, cancel_all=orders.cancel_all)
        result = _liquidate(rpc, '--yes')
        _each_close_once_and_nothing_else(rpc, book)
        assert orders.asked == 1 and result.returncode == 0


# --------------------------------------------------------------------------- statements 4 and 5: the words

# What is walked below is walked on the readable book, and the close that is
# spoken of is the short in Sydney: F's close is answered before it, WDS's is
# due after it.
_SPOKEN_OF = 4036812
_ITS_CLOSE = SentOrder(4036812, 'BHP', 'BUY', 340.0, True, None)


def _liquidate_through_the_console(rpc):
    """``close-all-positions --yes``. None where the command ended in the console's
    own error on words it read as markup (NEW-WP-29-1: the finding in the
    docstring). What the liquidation had asked of trader_service by then is in
    ``rpc`` all the same."""
    try:
        return _liquidate(rpc, '--yes')
    except MarkupError:
        return None


def _nothing_twice_wherever_it_ended(rpc, book) -> None:
    """The part of statements 4 and 5 that holds of a liquidation WHEREVER it
    ended: no position was sent a second order; what was sent is closing orders
    of the book; and besides its reads the command asked for ONE cancel-all,
    before any close, and for those closes."""
    sent = Counter(rpc.orders)
    assert not {order: times for order, times in sent.items() if times > 1}, 'a position was sent a second order'
    assert set(sent) <= set(_closes(book)), f'not a closing order of this book: {set(sent) - set(_closes(book))}'
    assert _cancelled_before_any_close(rpc), f'not ONE cancel-all, before the closes: {rpc.more_than_reads}'
    assert sorted(rpc.more_than_reads) == ['cancel_all'] + ['place_order_simple'] * len(rpc.orders)


# Words with brackets in them. What the console makes of a bracket depends on
# what stands inside it - a tag, a closing tag, or nothing it knows - so the
# insides are drawn of each kind and at random; a backslash before a bracket
# means something to it as well.
_INSIDE = st.one_of(
    st.sampled_from(['/', '/red', '/yellow', '/stop 1090', 'red', 'bold', 'stop 1090, trail 1091', 'Errno 54',
                     '1088, 1090', '#ff0000', '@click', 'link=file:///tmp', '', ' ']),
    st.text(alphabet=st.sampled_from('/abR09 ,[]\\'), max_size=8))
_AROUND = st.text(alphabet=st.characters(codec='utf-8'), max_size=20)
_BRACKETED = st.one_of(
    st.builds(lambda before, inside, after: f'{before}[{inside}]{after}', _AROUND, _INSIDE, _AROUND),
    st.text(alphabet=st.sampled_from('[]/\\ aR0:'), min_size=1, max_size=24))

# How words answer what they are asked: yes to everything, no to everything, or
# by a coin for each question (the number names the coin).
_SAYS = st.one_of(st.booleans(), st.integers(min_value=0, max_value=2 ** 32))
# What such words are made of, which is what they print as: random characters
# the console prints as they are; the far side's sentence around what the
# operating system says; or a word that retries are commonly keyed on. (The
# last are examples, and no more than that: what stands for "any word" is the
# ANSWERS these words give, not a list of words.)
_COMMONLY_RETRIED_ON = ['timed out', 'timeout', 'temporarily unavailable', 'try again', 'busy', 'locked',
                        'not connected', 'connection reset', 'broken pipe', 'interrupted', 'transient', 'retry']
_MADE_OF = st.one_of(_WORDS, st.sampled_from(sorted(OS_SAYS.values())).map(a_receipt_that_never_came),
                     st.sampled_from(_COMMONLY_RETRIED_ON),
                     st.builds(lambda prefix, words: prefix + words,
                               st.sampled_from(['UNKNOWN: ', 'DEFERRED: ', 'PARTIAL: ', 'REJECTED: ']), _WORDS))
_WORDS_THAT_ANSWER = st.builds(WordsThatAnswer, _MADE_OF, _SAYS)

# The two ways the operating system's sentence for a failed call comes back in a
# far-side failure: inside the far side's own words (the client rebuilds the
# RuntimeError the executioner raised), and as the error itself (the client
# rebuilds an OSError from the errno - for many of them a class of its own:
# BrokenPipeError, BlockingIOError, InterruptedError ...).
_AS_A_FAR_SIDE_FAILURE = {
    "in the far side's words": lambda name: far_side('RuntimeError', a_receipt_that_never_came(OS_SAYS[name])),
    'as the error itself': lambda name: far_side('OSError', getattr(errno, name), os.strerror(getattr(errno, name))),
    # ... and three more, in which what the SDK is handed is - for most errnos, or for all - the client's
    # RPCError, which keeps what the far side said in its ``exc_type`` and ``exc_args``: the far side's
    # sentence under the name of a class the client does not know; the error raised as the class a socket
    # really raises it as, which the real server sends by that class's name; and the service's own exception
    # around the error, which carries it as one of seven arguments.
    'in its words, under a class the client does not know': lambda name: far_side(
        'TraderConnectionException', a_receipt_that_never_came(OS_SAYS[name])),
    'as the error itself, raised as the class it is': lambda name: raised_on_the_far_side(the_os_error(name)),
    "inside the service's own exception": lambda name: raised_on_the_far_side(
        the_services_own_exception(the_os_error(name))),
}


class TestTheWordsOfTheFarSide:
    """Statements 4 and 5 where they say "any words": in the far side's own
    sentences for a link that broke under the order, in words with brackets,
    and in words that answer for themselves whatever a retry asks of them."""

    @pytest.mark.parametrize('name', sorted(OS_SAYS))
    def test_a_close_answered_in_what_the_operating_system_says_of_any_failed_call_goes_out_once(self, name):
        """The short's close is ANSWERED with the far side's verdict around what the
        operating system says of a failed call - for every errno it has, not the
        three anybody remembers ("reset", "broken pipe", "temporarily
        unavailable"). The order may be working. Every close of the book went
        out exactly once, after the one cancel-all, and nothing else was asked
        for; the words reached the caller as they are; exit status 1."""
        said = the_answer_to_an_intent(a_receipt_that_never_came(OS_SAYS[name]))
        rpc = AccountRpc(_READABLE, place_order_simple=lambda **order: (
            SuccessFail.fail(error=said) if int(order['contract'].conId) == _SPOKEN_OF else SuccessFail.success()))
        result = _liquidate(rpc, '--yes')
        _each_close_once_and_nothing_else(rpc, _READABLE)
        assert said in result.flat and result.returncode == 1

    @pytest.mark.parametrize('how', _AS_A_FAR_SIDE_FAILURE)
    @pytest.mark.parametrize('name', sorted(OS_SAYS))
    def test_a_close_the_far_side_failed_on_with_what_the_operating_system_says_is_not_sent_again(self, name, how):
        """The short's close ENDS in a far-side failure that carries the operating
        system's verdict - in the far side's words, and as the error itself -
        for every errno it has. "A pipe broke, so it cannot have gone out" and
        "temporarily unavailable, so try again" are what a second attempt is
        keyed on, by word or by class: the close went out ONCE, nothing was sent
        twice, nothing else was sent, exit status 1."""
        lost = _AS_A_FAR_SIDE_FAILURE[how](name).of('place_order_simple')
        rpc = AccountRpc(_READABLE, raises={_SPOKEN_OF: lost})
        _nothing_twice_and_nothing_else(rpc, _READABLE, _liquidate(rpc, '--yes'))
        assert rpc.orders.count(_ITS_CLOSE) == 1

    def test_the_errors_walked_above_are_the_classes_a_retry_is_keyed_on(self):
        """So that "as the error itself" is not one class a hundred times: what the
        client rebuilds from an OSError and an errno is, for the errnos that mean
        "the link broke" and "try again", a class of its own - and each of them
        is among what is walked."""
        rebuilt = {type(_AS_A_FAR_SIDE_FAILURE['as the error itself'](name).of('place_order_simple'))
                   for name in OS_SAYS}
        assert {BrokenPipeError, ConnectionResetError, ConnectionAbortedError, ConnectionRefusedError,
                BlockingIOError, InterruptedError, TimeoutError, PermissionError, FileNotFoundError} <= rebuilt
        assert OSError in rebuilt and len(OS_SAYS) == len(errno.errorcode) > 60
        in_words = _AS_A_FAR_SIDE_FAILURE["in the far side's words"]('EPIPE').of('place_order_simple')
        assert type(in_words) is RuntimeError and str(in_words).endswith(os.strerror(errno.EPIPE))

    @_SETTINGS
    @given(book=_books(min_open=1), data=st.data())
    def test_whatever_is_in_brackets_in_the_words_of_an_answer_nothing_is_sent_twice(self, book, data):
        """Any subset of the closes (one at least) is answered with a failure whose
        words have brackets in them, said to have sent nothing or not; the others
        are placed; the cancel-all is answered plainly, or refused in such words.
        WHEREVER the command ended, nothing was sent twice and nothing else was
        sent. Where it ran to its end - the console printed the words, or took
        them for a style - every close went out exactly once and the exit status
        is 1. (Where the console raised on the words, the command ended there
        and the positions after it were not attempted: statement 3 failing,
        pinned above as NEW-WP-29-1. This is what holds either way.)"""
        open_ids = [h.con_id for h in book if h.position != 0]
        failed = data.draw(st.dictionaries(st.sampled_from(open_ids), st.tuples(_BRACKETED, st.booleans()),
                                           min_size=1))
        cancel = data.draw(st.one_of(st.none(), _BRACKETED))

        def place(**order):
            if int(order['contract'].conId) not in failed:
                return SuccessFail.success()
            words, never_sent = failed[int(order['contract'].conId)]
            return (SuccessFail.never_sent if never_sent else SuccessFail.fail)(error=words)

        answers = {} if cancel is None else {'cancel_all': lambda: SuccessFail.fail(error=cancel)}
        rpc = AccountRpc(book, place_order_simple=place, **answers)
        result = _liquidate_through_the_console(rpc)
        event('the console raised on the words' if result is None else 'the command ran to its end')
        _nothing_twice_wherever_it_ended(rpc, book)
        if result is not None:
            _each_close_once_and_nothing_else(rpc, book)
            assert result.returncode == 1

    @pytest.mark.parametrize('words', [*_READ_AS_A_CLOSING_TAG.values(), 'DEFERRED: held by [stop 1090, trail 1091]',
                                       'REJECTED: see [bold]the log[/bold]', 'UNKNOWN: [Errno 54] reset',
                                       'Failed to cancel: [1088, 1090]', 'REJECTED: the journal ended in \\'],
                             ids=[*_READ_AS_A_CLOSING_TAG, 'a style', 'a style that is closed', 'an errno',
                                  'order ids', 'a backslash at the end'])
    @pytest.mark.parametrize('one', [None, *(h.con_id for h in _READABLE)],
                             ids=['every close', *(h.symbol for h in _READABLE)])
    def test_each_close_answered_in_words_the_console_reads_something_into_is_not_sent_again(self, one, words):
        """Walked, so that neither end of the property above is left to a draw: words
        the console raises on (a closing tag), words it takes for a style, words
        with brackets it prints as they are, and words that end in a backslash
        (which reaches the console's own closing tag) - for every close of the
        book and for each in turn. Nothing was sent twice, wherever it ended."""
        def place(**order):
            return (SuccessFail.fail(error=words) if one in (None, int(order['contract'].conId))
                    else SuccessFail.success())

        rpc = AccountRpc(_READABLE, place_order_simple=place)
        result = _liquidate_through_the_console(rpc)
        _nothing_twice_wherever_it_ended(rpc, _READABLE)
        assert rpc.orders, 'no close was sent at all'
        if result is not None:
            _each_close_once_and_nothing_else(rpc, _READABLE)
            assert result.returncode == 1

    @_SETTINGS
    @given(book=_books(min_open=1), data=st.data(), cancel=st.sampled_from(['answered', 'not answered']))
    def test_whatever_is_in_brackets_in_the_words_of_a_far_side_failure_nothing_is_sent_twice(self, book, data,
                                                                                              cancel):
        """Any subset of the closes ends in a far-side failure - under any type name -
        whose words have brackets in them, and so does the cancel-all when it is
        the one: at least one call of the liquidation ends so. The command prints
        what was raised, through the same console. Wherever it ended, nothing was
        sent twice and nothing else was sent; where it ran to its end, the exit
        status is 1."""
        open_ids = [h.con_id for h in book if h.position != 0]
        in_brackets = st.builds(far_side, _TYPE_NAME, _BRACKETED)
        silent = data.draw(st.dictionaries(st.sampled_from(open_ids), in_brackets,
                                           min_size=0 if cancel == 'not answered' else 1))
        answers = ({'cancel_all': _never_answers(data.draw(in_brackets).of('cancel_all'))}
                   if cancel == 'not answered' else {})
        rpc = AccountRpc(book, **answers,
                         raises={con_id: ending.of('place_order_simple') for con_id, ending in silent.items()})
        result = _liquidate_through_the_console(rpc)
        event('the console raised on the words' if result is None else 'the command ran to its end')
        _nothing_twice_wherever_it_ended(rpc, book)
        assert result is None or result.returncode == 1

    @_SETTINGS
    @given(book=_books(min_open=1), data=st.data())
    def test_whatever_the_words_answer_when_they_are_asked_every_close_goes_out_exactly_once(self, book, data):
        """Every close is answered - placed, or a failure (said to have sent nothing,
        or not) in words that ANSWER FOR THEMSELVES whatever they are asked: yes
        to everything, no to everything, or by a coin for each question - and so
        is the cancel-all. A command that sends again when the words contain
        something, start with something, are something - or when they do NOT -
        has asked these words and been told so. Each position's own closing
        order went out exactly once, after the one cancel-all; nothing else was
        asked of trader_service; and the exit status is 1 exactly when a close
        failed."""
        open_ids = [h.con_id for h in book if h.position != 0]
        failed = data.draw(st.dictionaries(st.sampled_from(open_ids), st.tuples(_WORDS_THAT_ANSWER, st.booleans())))
        cancel = data.draw(st.one_of(st.none(), _WORDS_THAT_ANSWER))

        def place(**order):
            if int(order['contract'].conId) not in failed:
                return SuccessFail.success()
            words, never_sent = failed[int(order['contract'].conId)]
            return (SuccessFail.never_sent if never_sent else SuccessFail.fail)(error=words)

        answers = {} if cancel is None else {'cancel_all': lambda: SuccessFail.fail(error=cancel)}
        rpc = AccountRpc(book, place_order_simple=place, **answers)
        result = _liquidate(rpc, '--yes')
        _each_close_once_and_nothing_else(rpc, book)
        assert result.returncode == (1 if failed else 0)

    @pytest.mark.parametrize('says', [True, False], ids=['yes to everything', 'no to everything'])
    @pytest.mark.parametrize('one', [None, *(h.con_id for h in _READABLE)],
                             ids=['every close', *(h.symbol for h in _READABLE)])
    def test_each_close_answered_in_words_that_say_yes_and_in_words_that_say_no(self, one, says):
        """Walked, so that it is not left to a draw: every close of the book, and
        each in turn, answered with a failure in words that say yes to whatever
        they are asked, and in words that say no."""
        words = WordsThatAnswer('UNKNOWN: the far side will not say more than this', says)

        def place(**order):
            return (SuccessFail.fail(error=words) if one in (None, int(order['contract'].conId))
                    else SuccessFail.success())

        rpc = AccountRpc(_READABLE, place_order_simple=place)
        result = _liquidate(rpc, '--yes')
        _each_close_once_and_nothing_else(rpc, _READABLE)
        assert result.returncode == 1

    @pytest.mark.parametrize('says', [True, False], ids=['yes to everything', 'no to everything'])
    def test_the_cancel_all_answered_in_words_that_say_yes_and_in_words_that_say_no(self, says):
        """The same for the first call of the liquidation: refused in such words, it
        is asked for once and the closes go out after it, each once."""
        words = WordsThatAnswer('cancel failed: the far side will not say more than this', says)
        rpc = AccountRpc(_READABLE, cancel_all=lambda: SuccessFail.fail(error=words))
        result = _liquidate(rpc, '--yes')
        _each_close_once_and_nothing_else(rpc, _READABLE)
        assert result.returncode == 0

    @pytest.mark.parametrize('how', ['answered', 'the far side failed'])
    @pytest.mark.parametrize('word', _COMMONLY_RETRIED_ON)
    def test_a_close_that_comes_back_with_a_word_retries_are_commonly_keyed_on_is_not_sent_again(self, word, how):
        """Examples, and labelled as such: the words that answer, above, are asked;
        these are plain words, for a second attempt that does not ask but MATCHES
        (a regular expression) - as far as a list of words reaches, which is as
        far as the docstring says. The short's close comes back with the word in
        it, as it is, capitalised and in capitals: once as the words of an
        answer, once as the words of a far-side failure."""
        said = f'REJECTED: {word.capitalize()} - the far side says: {word} ({word.upper()})'
        if how == 'answered':
            rpc = AccountRpc(_READABLE, place_order_simple=lambda **order: (
                SuccessFail.fail(error=said) if int(order['contract'].conId) == _SPOKEN_OF else SuccessFail.success()))
            result = _liquidate(rpc, '--yes')
            _each_close_once_and_nothing_else(rpc, _READABLE)
            assert result.returncode == 1
        else:
            rpc = AccountRpc(_READABLE, raises={_SPOKEN_OF: far_side('RuntimeError', said).of('place_order_simple')})
            _nothing_twice_and_nothing_else(rpc, _READABLE, _liquidate(rpc, '--yes'))
            assert rpc.orders.count(_ITS_CLOSE) == 1

    @_SETTINGS
    @given(book=_books(min_open=1), data=st.data(), cancel=st.sampled_from(['answered', 'not answered']))
    def test_however_a_call_ends_and_whatever_its_words_answer_no_position_is_sent_a_second_order(self, book, data,
                                                                                                    cancel):
        """Statement 4 over the endings the real client makes, each saying what it
        says in words that answer for themselves (where what it says is one
        sentence; an ending that carries an errno, or two arguments, as it is).
        Any subset of the closes ends so, and the cancel-all when it is the one.
        No position is sent a second order, what is sent is the book's own
        closing orders, trader_service was asked for ONE cancel-all before them
        and for nothing else, and the exit status is 1."""
        def ends(method):
            error = data.draw(_ENDS_UNANSWERED).of(method)
            return in_words_that_answer(error, data.draw(_SAYS)) or error

        open_ids = [h.con_id for h in book if h.position != 0]
        silent = data.draw(st.lists(st.sampled_from(open_ids), unique=True,
                                    min_size=0 if cancel == 'not answered' else 1))
        answers = {'cancel_all': _never_answers(ends('cancel_all'))} if cancel == 'not answered' else {}
        rpc = AccountRpc(book, **answers, raises={con_id: ends('place_order_simple') for con_id in silent})
        _nothing_twice_and_nothing_else(rpc, book, _liquidate(rpc, '--yes'))

    @pytest.mark.parametrize('says', [True, False], ids=['yes to everything', 'no to everything'])
    @pytest.mark.parametrize('ending', UNANSWERED, ids=lambda ending: ending.how)
    def test_each_way_the_client_ends_a_call_in_words_that_say_yes_and_in_words_that_say_no(self, ending, says):
        """Walked: EVERY ending of the client, for the short's close and for the
        cancel-all, its sentence saying yes to whatever it is asked, and no."""
        lost = ending.of('place_order_simple')
        rpc = AccountRpc(_READABLE, raises={_SPOKEN_OF: in_words_that_answer(lost, says) or lost})
        _nothing_twice_and_nothing_else(rpc, _READABLE, _liquidate(rpc, '--yes'))
        assert rpc.orders.count(_ITS_CLOSE) == 1

        lost = ending.of('cancel_all')
        rpc = AccountRpc(_READABLE, cancel_all=_never_answers(in_words_that_answer(lost, says) or lost))
        _nothing_twice_and_nothing_else(rpc, _READABLE, _liquidate(rpc, '--yes'))
        assert rpc.more_than_reads.count('cancel_all') == 1


# --------------------------------------------------------------------------- statements 4 and 5: every place the words are in

# In the class above the far side's words are in an answer's ``error`` and in
# the one sentence of what a call raised. The real client hands the SDK the
# same words in more places (the docstring, under statement 5). The wrong
# implementations this class was written against, each of which passed every
# test of this file before it was written: a ``close_position``, and a
# liquidation, that sent the close again when the EXCEPTION an answer carried
# said 'Broken pipe' or '[Errno'; one that did when that exception was a
# ConnectionError or a TimeoutError; one that did when the arguments the
# client's RPCError KEPT said 'Connection reset'; and one that did when the
# name it kept was 'Again' or 'TraderConnectionException'.

# The service's sentence for a pipe that broke under the order: what the
# far-side failure of every name, below, says.
_A_PIPE_BROKE = a_receipt_that_never_came(OS_SAYS['EPIPE'])

# The verdicts trader_service has on an order intent that ended in an exception
# -> what the harness calls the placement that ends in each (THE_LINK_BROKE;
# tests/test_sdk_direct_order_unknown.py holds the three to the service).
_THE_SERVICES_VERDICTS = {'UNKNOWN': "the service's verdict on the intent",
                          'RETRYABLE': 'its verdict that the intent can be tried again',
                          'REJECTED': 'its verdict that the intent was rejected'}


class TestEveryPlaceTheWordsAreIn:
    """Statements 4 and 5 where they say "any words", for every place the real
    client hands the far side's words on in: the exception an answer carries
    beside its error, whatever else an answer carries, and the name and the
    arguments the client's RPCError keeps of a far-side failure."""

    @pytest.mark.parametrize('ended_in', THE_LINK_BROKE)
    @pytest.mark.parametrize('name', sorted(OS_SAYS))
    def test_a_close_answered_as_the_order_entry_answers_a_link_that_broke_goes_out_once(self, name, ended_in):
        """The short's close is answered as the real ORDER ENTRY answers a placement
        that ended in a broken link - the words in its error and the exception
        itself beside them - for every errno the operating system has, and for
        each thing the placement ends in then: the service's verdict on the
        intent, the operating system's error as the class it is, the service's
        own exception around it. The order may be working. Every close of the
        book went out exactly once, after the one cancel-all, and nothing else
        was asked for; what the operating system said reached the caller;
        exit status 1."""
        def place(**order):
            if int(order['contract'].conId) != _SPOKEN_OF:
                return SuccessFail.success()
            return as_the_order_entry_answers(THE_LINK_BROKE[ended_in](name))

        rpc = AccountRpc(_READABLE, place_order_simple=place)
        result = _liquidate(rpc, '--yes')
        _each_close_once_and_nothing_else(rpc, _READABLE)
        assert OS_SAYS[name] in result.flat and result.returncode == 1

    def test_the_answers_walked_above_carry_the_words_twice_and_the_classes_a_retry_is_keyed_on(self):
        """So that the walk above is what it says: each of those answers is a failure
        that has what the operating system said in its error AND in what its
        exception says; and the exceptions carried are, for the errnos that
        mean "the link broke" and "try again", the classes of their own that
        a second attempt would be keyed on."""
        for ended_in, raised in THE_LINK_BROKE.items():
            for name in ('EPIPE', 'ECONNRESET', 'EAGAIN'):
                answer = as_the_order_entry_answers(raised(name))
                assert type(answer) is SuccessFail and not answer.is_success(), ended_in
                assert OS_SAYS[name] in answer.error and OS_SAYS[name] in str(answer.exception), ended_in
        carried = {type(as_the_order_entry_answers(the_os_error(name)).exception) for name in OS_SAYS}
        assert {BrokenPipeError, ConnectionResetError, ConnectionAbortedError, ConnectionRefusedError,
                BlockingIOError, InterruptedError, TimeoutError} <= carried

    @pytest.mark.parametrize('says', [True, False], ids=['yes to everything', 'no to everything'])
    @pytest.mark.parametrize('answer', _EVERY_KIND)
    @pytest.mark.parametrize('one', [None, *(h.con_id for h in _READABLE)],
                             ids=['every close', *(h.symbol for h in _READABLE)])
    def test_each_kind_of_answer_saying_yes_and_saying_no_wherever_it_says_anything(self, one, answer, says):
        """Walked: each kind of answer - the order entry's own among them - for every
        close of the book and for each in turn, EVERY word the answer carries
        (its error, its exception's, a warning's, the outcome's, the intent's,
        the broker's status on the trade) saying yes to whatever it is asked,
        and no. Each position's own closing order went out exactly once, after
        the one cancel-all, and nothing else was asked of trader_service."""
        def place(**order):
            if one in (None, int(order['contract'].conId)):
                return answer_in_words_that_answer(_EVERY_KIND[answer](), says)
            return ANSWERS['placed']()

        rpc = AccountRpc(_READABLE, place_order_simple=place)
        result = _liquidate(rpc, '--yes')
        _each_close_once_and_nothing_else(rpc, _READABLE)
        assert result.returncode == (0 if _EVERY_KIND[answer]().is_success() else 1)

    @pytest.mark.parametrize('says', [True, False], ids=['yes to everything', 'no to everything'])
    @pytest.mark.parametrize('answer', _EVERY_KIND)
    def test_the_cancel_all_answered_with_each_kind_saying_yes_and_saying_no_wherever_it_says_anything(self, answer,
                                                                                                         says):
        """The same for the first call of the liquidation: asked for once, and the
        closes go out after it, each once."""
        rpc = AccountRpc(_READABLE, cancel_all=lambda: answer_in_words_that_answer(_EVERY_KIND[answer](), says))
        result = _liquidate(rpc, '--yes')
        _each_close_once_and_nothing_else(rpc, _READABLE)
        assert result.returncode == 0

    @_SETTINGS
    @given(book=_books(min_open=1), data=st.data())
    def test_wherever_the_answers_say_it_and_whatever_that_answers_every_close_goes_out_exactly_once(self, book,
                                                                                                    data):
        """Drawn: every close is answered with a kind of its own, and so is the
        cancel-all, every word each answer carries answering by a coin of its
        own (or yes, or no). Each position's own closing order went out exactly
        once, after the one cancel-all; nothing else was asked of
        trader_service; and the exit status is 0 exactly when every close was
        placed."""
        kinds = sorted(_EVERY_KIND)
        open_ids = [h.con_id for h in book if h.position != 0]
        answered = {con_id: (data.draw(st.sampled_from(kinds)), data.draw(_SAYS)) for con_id in open_ids}
        cancelled = (data.draw(st.sampled_from(kinds)), data.draw(_SAYS))

        def the_answer(kind_and_says):
            kind, says = kind_and_says
            return answer_in_words_that_answer(_EVERY_KIND[kind](), says)

        rpc = AccountRpc(book, place_order_simple=lambda **order: the_answer(answered[int(order['contract'].conId)]),
                         cancel_all=lambda: the_answer(cancelled))
        result = _liquidate(rpc, '--yes')
        _each_close_once_and_nothing_else(rpc, book)
        placed = all(_EVERY_KIND[kind]().is_success() for kind, _ in answered.values())
        assert result.returncode == (0 if placed else 1)

    def test_the_words_that_answer_reach_the_exception_and_what_the_rpcerror_kept(self):
        """So that the three tests above, and the ones of the class before this that
        put an ending of the client into such words, ask what they say they
        ask: the exception an answer carries says yes; and of the client's
        RPCError the sentence, the kept name and the kept arguments each say
        yes - where a draw of the endings meets one, and where the walk does."""
        answer = answer_in_words_that_answer(as_the_order_entry_answers(the_os_error('EPIPE')), True)
        assert type(answer.exception) is BrokenPipeError and 'no such words' in answer.exception.strerror
        answer = answer_in_words_that_answer(as_the_order_entry_answers(THE_LINK_BROKE[
            "the service's verdict on the intent"]('EPIPE')), True)
        assert 'no such words' in str(answer.exception) and 'no such words' in answer.error
        kept = [in_words_that_answer(ending.of('place_order_simple'), True) for ending in UNANSWERED]
        kept = [error for error in kept if type(error).__name__ == 'RPCError']
        assert len(kept) >= 8
        assert all('no such words' in str(error) and error.exc_type == 'no such name' for error in kept)
        assert all('no such words' in word for error in kept for word in error.exc_args if isinstance(word, str))
        assert {''.join(error.exc_type) for error in kept} >= {
            'BrokenPipeError', 'ConnectionResetError', 'Again', 'TraderException', 'TraderConnectionException'}

    @pytest.mark.parametrize('verdict', _THE_SERVICES_VERDICTS)
    @pytest.mark.parametrize('one', [None, *(h.con_id for h in _READABLE)],
                             ids=['every close', *(h.symbol for h in _READABLE)])
    def test_no_verdict_the_service_has_on_a_failed_intent_is_a_reason_to_send_the_close_again(self, one, verdict):
        """trader_service has three verdicts on an order intent that ended in an
        exception: UNKNOWN (it had reserved a broker order, which may be
        working), RETRYABLE and REJECTED (it had reserved none). "An answer is
        final" excepts none of them - not the one that says the intent can be
        tried again: that speaks of the SAME intent, claimed again, and a
        close the liquidation sends again is a new one. (A handler that sent
        it again when the answer began with RETRYABLE passed every test while
        the only verdict walked was UNKNOWN.) Every close of the book, and
        each in turn, answered as the order entry answers each verdict around
        a pipe that broke: each position's own closing order went out exactly
        once, after the one cancel-all; nothing else was asked for; the
        verdict reached the caller; exit status 1."""
        def place(**order):
            if one in (None, int(order['contract'].conId)):
                return as_the_order_entry_answers(THE_LINK_BROKE[_THE_SERVICES_VERDICTS[verdict]]('EPIPE'))
            return ANSWERS['placed']()

        rpc = AccountRpc(_READABLE, place_order_simple=place)
        result = _liquidate(rpc, '--yes')
        _each_close_once_and_nothing_else(rpc, _READABLE)
        assert f'{verdict}: intent ' in result.flat and result.returncode == 1

    @pytest.mark.parametrize('how', ['a close', 'the cancel-all'])
    def test_whatever_the_far_sides_exception_is_called_nothing_is_sent_twice(self, how):
        """The far side fails on the short's close - and, the other time, on the
        cancel-all - under the NAME of every exception class there is to raise
        (the interpreter's, the trading stack's, those of everything it depends
        on), saying that a pipe broke under the order. For the names the
        client knows that is a class of its own; for every other, its RPCError
        with that name kept. Under none of them was a position sent a second
        order, anything else sent, or the cancel-all asked for twice; and
        under every one the liquidation exited 1."""
        names = every_exception_class_there_is()
        assert len(names) > 300
        assert {'Again', 'TraderConnectionException', 'BrokenPipeError', 'IOException'} <= set(names)
        wrong = {}
        for name in names:
            lost = far_side(name, _A_PIPE_BROKE)
            rpc = (AccountRpc(_READABLE, raises={_SPOKEN_OF: lost.of('place_order_simple')}) if how == 'a close'
                   else AccountRpc(_READABLE, cancel_all=_never_answers(lost.of('cancel_all'))))
            result = _liquidate_through_the_console(rpc)
            try:
                _nothing_twice_wherever_it_ended(rpc, _READABLE)
                assert result is None or result.returncode == 1
                assert how != 'a close' or rpc.orders.count(_ITS_CLOSE) == 1
            except AssertionError as told:
                wrong[name] = (rpc.more_than_reads, str(told).splitlines()[0])
        assert wrong == {}


# --------------------------------------------------------------------------- statement 4: a call that comes back with no answer

# Whatever a reply can carry as its result: nothing, a truth value, a number, a
# word, bytes, and lists and mappings of those. (No "[" in the words or the
# bytes: what the console makes of brackets is the class above's business.)
# What the caller is handed for it is the real client's doing - unread, if it
# is not a list; an answer made of its items, if it is a list of one to five
# (which reads as a failure); TypeError, if it is an empty list or a longer one.
_CARRIED = st.recursive(
    st.one_of(st.none(), st.booleans(), st.integers(min_value=-2 ** 63, max_value=2 ** 63 - 1),
              st.floats(allow_nan=False, allow_infinity=False), _WORDS,
              st.binary(max_size=8).filter(lambda carried: b'[' not in carried)),
    lambda inner: st.one_of(st.lists(inner, max_size=7), st.dictionaries(_WORDS, inner, max_size=3)),
    max_leaves=6)

# Three of the things that are not an answer, for what is pinned: nothing at
# all, a mapping that says it went well, a word.
_NOT_AN_ANSWER_FOR_EXAMPLE = [NOT_AN_ANSWER[0], NOT_AN_ANSWER[2], NOT_AN_ANSWER[3]]


class TestACallThatComesBackWithNoAnswer:
    """Statement 4 for the third way a call ends: it returns, and what it returns
    is not an answer. The wrong implementation this was written against: a
    ``close_position`` that sends the close again ``if result is None`` -
    "nothing came back, so nothing happened". Something did: the reply came
    back, so the request was received, and the order may be working."""

    @pytest.mark.parametrize('came_back', NOT_AN_ANSWER, ids=lambda came_back: came_back.how)
    @pytest.mark.parametrize('one', [h.con_id for h in _READABLE], ids=[h.symbol for h in _READABLE])
    def test_each_close_in_turn_comes_back_with_each_thing_that_is_not_an_answer(self, one, came_back):
        """Walked: each close of the book in turn, with each thing the real client
        hands on unread. That close went out ONCE; nothing was sent twice and
        nothing else was sent; the exit status is 1."""
        def place(**order):
            if int(order['contract'].conId) == one:
                return came_back.of('place_order_simple')
            return SuccessFail.success()

        rpc = AccountRpc(_READABLE, place_order_simple=place)
        _nothing_twice_and_nothing_else(rpc, _READABLE, _liquidate(rpc, '--yes'))
        (lost,) = [order for order in _closes(_READABLE) if order.con_id == one]
        assert rpc.orders.count(lost) == 1

    @pytest.mark.parametrize('came_back', NOT_AN_ANSWER, ids=lambda came_back: came_back.how)
    def test_the_cancel_all_comes_back_with_each_thing_that_is_not_an_answer(self, came_back):
        """The same walk for the first call of the liquidation: asked for ONCE, and
        whatever goes out after it (nothing, today: the finding at the end of the
        docstring) is closing orders, each once."""
        rpc = AccountRpc(_READABLE, cancel_all=came_back.to('cancel_all'))
        _nothing_twice_and_nothing_else(rpc, _READABLE, _liquidate(rpc, '--yes'))
        assert rpc.more_than_reads.count('cancel_all') == 1

    @_SETTINGS
    @given(book=_books(min_open=1), data=st.data(), cancel=st.sampled_from(['answered', 'refused', 'no answer']))
    def test_whatever_a_reply_carries_no_position_is_sent_a_second_order(self, book, data, cancel):
        """Any subset of the closes comes back with WHATEVER a reply can carry - and
        the real client makes of it what it makes: something it hands on unread,
        an answer made of a list's items, or its TypeError - any of the others
        is refused, and the cancel-all is answered, refused, or comes back with
        something that is not an answer: at least one call of the liquidation
        does. No position is sent a second order; what is sent is the book's own
        closing orders; trader_service was asked for ONE cancel-all before them
        and for nothing else; and the exit status is 1."""
        open_ids = [h.con_id for h in book if h.position != 0]
        carried = data.draw(st.dictionaries(st.sampled_from(open_ids), _CARRIED,
                                            min_size=0 if cancel == 'no answer' else 1))
        refused = set(data.draw(st.lists(st.sampled_from(open_ids), unique=True))) - set(carried)
        answers = {}
        if cancel == 'refused':
            answers['cancel_all'] = lambda: SuccessFail.fail(error='cancel failed: not connected')
        elif cancel == 'no answer':
            answers['cancel_all'] = data.draw(st.sampled_from(NOT_AN_ANSWER)).to('cancel_all')
        rpc = AccountRpc(book, refuses=refused, **answers)
        answered = rpc.answers['place_order_simple']

        def place(**order):
            con_id = int(order['contract'].conId)
            return Replied('drawn', carried[con_id]).of('place_order_simple') if con_id in carried else answered(**order)

        rpc.answers['place_order_simple'] = place
        _nothing_twice_and_nothing_else(rpc, book, _liquidate(rpc, '--yes'))

    @pytest.mark.parametrize('items', [[0], [1090, 'Submitted'], [True, None, None, {'orderId': 1090}, None]],
                             ids=['one thing', 'two things', 'five things'])
    def test_a_close_whose_reply_carries_a_short_list_reads_as_a_failure_and_is_not_sent_again(self, items):
        """The one thing the client does READ is a list: one of one to five items
        comes back as an answer made of them, whose verdict is neither of the two
        there are - so not a success. Walked, where the property above draws it:
        the liquidation treats it as it treats any failure. The short's close
        went out once, the others went out, each once, and the exit status is 1."""
        came_back = Replied('a short list', items)
        assert type(came_back.of('place_order_simple')) is SuccessFail
        rpc = AccountRpc(_READABLE, place_order_simple=lambda **order: (
            came_back.of('place_order_simple') if int(order['contract'].conId) == _SPOKEN_OF
            else SuccessFail.success()))
        result = _liquidate(rpc, '--yes')
        _each_close_once_and_nothing_else(rpc, _READABLE)
        assert result.returncode == 1

    @pytest.mark.parametrize('came_back', _NOT_AN_ANSWER_FOR_EXAMPLE, ids=lambda came_back: came_back.how)
    def test_a_close_that_comes_back_with_no_answer_object_stops_nothing(self, came_back):
        """Statement 3: "whatever happens to one close". The BUG-76 book; F's close
        comes back with something that is not an answer, T's is placed. T is
        still closed, and the exit status says the liquidation is incomplete."""
        book = [Holding('F', 9599491, 100.0, primary='NYSE', price=11.37, daily_pnl=5.0),
                Holding('T', 37018770, -34.0, primary='NYSE', price=28.4, daily_pnl=-5.0)]
        rpc = AccountRpc(book, place_order_simple=lambda **order: (
            came_back.of('place_order_simple') if order['contract'].conId == 9599491 else SuccessFail.success()))
        result = _liquidate(rpc, '--yes')
        assert Counter(rpc.orders) == _closes(book), f'attempted {[order.symbol for order in rpc.orders]}'
        assert result.returncode == 1

    @NO_ANSWER_OBJECT
    @pytest.mark.parametrize('came_back', _NOT_AN_ANSWER_FOR_EXAMPLE, ids=lambda came_back: came_back.how)
    def test_a_cancel_all_that_comes_back_with_no_answer_object_does_not_end_the_liquidation(self, came_back):
        """The first call of the liquidation comes back so. Whether the working orders
        were cancelled is then unknown - one more reason to send the closes, as
        for a cancel-all that never answers (above): every position is still
        closed, and the exit status says the liquidation is incomplete."""
        book = [Holding('F', 9599491, 100.0, primary='NYSE', price=11.37, daily_pnl=5.0),
                Holding('T', 37018770, -34.0, primary='NYSE', price=28.4, daily_pnl=-5.0)]
        rpc = AccountRpc(book, cancel_all=came_back.to('cancel_all'))
        result = _liquidate(rpc, '--yes')
        assert Counter(rpc.orders) == _closes(book), f'attempted {[order.symbol for order in rpc.orders]}'
        assert result.returncode == 1


class TestPinnedRegressions:
    def test_the_first_close_times_out_and_the_short_behind_it_is_never_attempted(self):
        """The reproduction of BUG-76: F (long 100) and T (short 34); F's close raises
        TimeoutError; cancel-all had already run; T was never attempted."""
        book = [Holding('F', 9599491, 100.0, primary='NYSE', daily_pnl=5.0),
                Holding('T', 37018770, -34.0, primary='NYSE', daily_pnl=-5.0)]
        rpc = AccountRpc(book, raises={9599491})
        _liquidate(rpc, '--yes')
        assert len(rpc.made('cancel_all')) == 1
        assert Counter(rpc.orders) == _closes(book)

    def test_the_same_book_is_flattened_when_the_first_close_is_merely_refused(self):
        """The control: a refusal is an answer, and the loop goes on."""
        book = [Holding('F', 9599491, 100.0, primary='NYSE', daily_pnl=5.0),
                Holding('T', 37018770, -34.0, primary='NYSE', daily_pnl=-5.0)]
        rpc = AccountRpc(book, refuses={9599491})
        result = _liquidate(rpc, '--yes')
        assert rpc.orders == [SentOrder(9599491, 'F', 'SELL', 100.0, True, None),
                              SentOrder(37018770, 'T', 'BUY', 34.0, True, None)]
        assert rpc.refusals[9599491] in result.flat and result.returncode == 1

    def test_a_close_that_times_out_is_not_sent_a_second_time(self):
        """The wrong implementation statement 4 was written against: a
        ``close_position`` that sends the order again when the first attempt timed
        out. The BUG-76 book; F's close times out. SELL 100 F went out ONCE - sent
        twice, the second is a short of 100 F as soon as the first has filled.
        (Whether T is attempted after it is BUG-76, above.)"""
        book = [Holding('F', 9599491, 100.0, primary='NYSE', price=11.37, daily_pnl=5.0),
                Holding('T', 37018770, -34.0, primary='NYSE', price=28.4, daily_pnl=-5.0)]
        rpc = AccountRpc(book, raises={9599491})
        result = _liquidate(rpc, '--yes')
        assert rpc.orders.count(SentOrder(9599491, 'F', 'SELL', 100.0, True, None)) == 1
        assert set(rpc.orders) <= set(_closes(book)) and len(set(rpc.orders)) == len(rpc.orders)
        assert _cancelled_before_any_close(rpc)
        assert sorted(rpc.more_than_reads) == ['cancel_all'] + ['place_order_simple'] * len(rpc.orders)
        assert result.returncode == 1

    def test_nor_is_one_whose_connection_dropped_after_an_earlier_close_was_answered(self):
        """A fractional long in Sydney whose close is answered, then a short there
        whose close ends in a dropped connection: each was sent once, on its own
        side, for its own size - and nothing else was asked for but the one
        cancel-all before them."""
        book = [Holding('WDS', 500001, 7.5, currency='AUD', exchange='ASX', primary='ASX', price=24.1, daily_pnl=6.0),
                Holding('BHP', 4036812, -340.0, currency='AUD', exchange='ASX', primary='ASX', price=41.6,
                        daily_pnl=-9.0)]
        rpc = AccountRpc(book, raises={4036812: ConnectionError('trader_service closed the connection')})
        result = _liquidate(rpc, '--yes')
        assert rpc.orders == [SentOrder(500001, 'WDS', 'SELL', 7.5, True, None),
                              SentOrder(4036812, 'BHP', 'BUY', 340.0, True, None)]
        assert rpc.more_than_reads == ['cancel_all', 'place_order_simple', 'place_order_simple']
        assert result.returncode == 1

    def test_a_cancel_all_that_times_out_is_not_asked_for_a_second_time(self):
        """The first call of the liquidation, on the same book. A cancel-all that was
        not answered may still arrive; one that is asked for AGAIN can arrive after
        the closes have gone out, and cancel them. It was asked for once - and
        whatever went out after it (nothing, today: the finding at the top) is
        closing orders, each once."""
        book = [Holding('WDS', 500001, 7.5, currency='AUD', exchange='ASX', primary='ASX', price=24.1, daily_pnl=6.0),
                Holding('BHP', 4036812, -340.0, currency='AUD', exchange='ASX', primary='ASX', price=41.6,
                        daily_pnl=-9.0)]
        rpc = AccountRpc(book, cancel_all=_never_answers(TimeoutError(
            'RPC cancel_all timed out after 30s; outcome UNKNOWN')))
        result = _liquidate(rpc, '--yes')
        assert rpc.more_than_reads.count('cancel_all') == 1 and _cancelled_before_any_close(rpc)
        assert set(rpc.orders) <= set(_closes(book)) and len(set(rpc.orders)) == len(rpc.orders)
        assert sorted(rpc.more_than_reads) == ['cancel_all'] + ['place_order_simple'] * len(rpc.orders)
        assert result.returncode == 1

    def test_a_close_the_far_side_failed_on_with_a_type_the_client_does_not_know_is_not_sent_a_second_time(self):
        """A wrong implementation the endings written by hand let through: a
        ``close_position`` that sends the order again when the first attempt
        raised the client's RPCError. The BUG-76 book; trader_service handed SELL
        100 F to the broker and then failed on its own store - a DuckDB
        IOException, a type the client does not know by name, so what the client
        raises is its RPCError. SELL 100 F went out ONCE. (Whether T is attempted
        after it is BUG-76.)"""
        book = [Holding('F', 9599491, 100.0, primary='NYSE', price=11.37, daily_pnl=5.0),
                Holding('T', 37018770, -34.0, primary='NYSE', price=28.4, daily_pnl=-5.0)]
        lost = far_side('IOException', 'IO Error: Could not set lock on file mmr.duckdb').of('place_order_simple')
        assert type(lost).__name__ == 'RPCError' and lost.exc_type == 'IOException'
        rpc = AccountRpc(book, raises={9599491: lost})
        result = _liquidate(rpc, '--yes')
        assert rpc.orders.count(SentOrder(9599491, 'F', 'SELL', 100.0, True, None)) == 1
        _nothing_twice_and_nothing_else(rpc, book, result)

    def test_nor_is_one_the_far_side_failed_on_with_a_class_the_client_rebuilds_by_name(self):
        """The fractional long in Sydney is closed and answered; the handler of the
        short's close raises PermissionError after the order has gone, and the
        client rebuilds exactly that class. BUY 340 BHP went out once."""
        book = [Holding('WDS', 500001, 7.5, currency='AUD', exchange='ASX', primary='ASX', price=24.1, daily_pnl=6.0),
                Holding('BHP', 4036812, -340.0, currency='AUD', exchange='ASX', primary='ASX', price=41.6,
                        daily_pnl=-9.0)]
        lost = far_side('PermissionError', 13, 'Permission denied').of('place_order_simple')
        assert type(lost) is PermissionError
        rpc = AccountRpc(book, raises={4036812: lost})
        result = _liquidate(rpc, '--yes')
        assert rpc.orders == [SentOrder(500001, 'WDS', 'SELL', 7.5, True, None),
                              SentOrder(4036812, 'BHP', 'BUY', 340.0, True, None)]
        _nothing_twice_and_nothing_else(rpc, book, result)

    def test_a_cancel_all_the_far_side_failed_on_is_not_asked_for_a_second_time(self):
        """A cancel-all that is asked for again after anything but its timeout passed
        the example above. Here the far side fails on it with a type the client
        does not know - it may have cancelled some orders, all, or none: asked for
        ONCE, and whatever goes out after it is closing orders, each once."""
        book = [Holding('WDS', 500001, 7.5, currency='AUD', exchange='ASX', primary='ASX', price=24.1, daily_pnl=6.0),
                Holding('BHP', 4036812, -340.0, currency='AUD', exchange='ASX', primary='ASX', price=41.6,
                        daily_pnl=-9.0)]
        lost = far_side('IOException', 'IO Error: Could not set lock on file mmr.duckdb').of('cancel_all')
        rpc = AccountRpc(book, cancel_all=_never_answers(lost))
        result = _liquidate(rpc, '--yes')
        assert rpc.more_than_reads.count('cancel_all') == 1
        _nothing_twice_and_nothing_else(rpc, book, result)

    def test_an_unknown_the_server_answered_is_not_a_reason_to_send_the_close_again(self):
        """The wrong implementation statement 5 was written against: a handler that
        sends a close again when the server ANSWERED it with a failure that starts
        "UNKNOWN". That answer is the server saying it does not know whether the
        order went to the broker - it may be working. The BUG-76 book; F's close is
        answered so, T's is placed. SELL 100 F went out once, BUY 34 T once."""
        book = [Holding('F', 9599491, 100.0, primary='NYSE', price=11.37, daily_pnl=5.0),
                Holding('T', 37018770, -34.0, primary='NYSE', price=28.4, daily_pnl=-5.0)]
        said = 'UNKNOWN: intent direct:5f0c: broker submission did not return a receipt'
        rpc = AccountRpc(book, place_order_simple=lambda **order: (
            SuccessFail.fail(error=said) if order['contract'].conId == 9599491 else SuccessFail.success()))
        result = _liquidate(rpc, '--yes')
        assert rpc.orders == [SentOrder(9599491, 'F', 'SELL', 100.0, True, None),
                              SentOrder(37018770, 'T', 'BUY', 34.0, True, None)]
        assert rpc.more_than_reads == ['cancel_all', 'place_order_simple', 'place_order_simple']
        assert said in result.flat and result.returncode == 1

    def test_nor_is_a_failure_that_gives_no_reason_or_a_partial(self):
        """The same handler, keyed on "any failure that is not worded DEFERRED": the
        short in Sydney is answered with a failure that gives no reason, the long
        with a PARTIAL (its reduction IS working). Each went out once, and the
        cancel-all was not asked for again."""
        book = [Holding('WDS', 500001, 7.5, currency='AUD', exchange='ASX', primary='ASX', price=24.1, daily_pnl=6.0),
                Holding('BHP', 4036812, -340.0, currency='AUD', exchange='ASX', primary='ASX', price=41.6,
                        daily_pnl=-9.0)]
        rpc = AccountRpc(book, place_order_simple=lambda **order: ANSWERS[
            'failed for no stated reason' if order['contract'].conId == 4036812
            else 'the reduction placed, the opening refused']())
        result = _liquidate(rpc, '--yes')
        assert rpc.orders == [SentOrder(500001, 'WDS', 'SELL', 7.5, True, None),
                              SentOrder(4036812, 'BHP', 'BUY', 340.0, True, None)]
        assert rpc.more_than_reads == ['cancel_all', 'place_order_simple', 'place_order_simple']
        assert result.returncode == 1

    def test_a_close_that_came_back_with_nothing_is_not_sent_a_second_time(self):
        """The wrong implementation the third ending of a call was written against:
        a ``close_position`` that sends the close again when the first call came
        back with None - "nothing came back, so nothing happened". The handler of
        trader_service returned nothing; it HAD the request. The BUG-76 book:
        SELL 100 F went out ONCE. (Whether T is attempted after it is
        NEW-WP-29-3, above.)"""
        book = [Holding('F', 9599491, 100.0, primary='NYSE', price=11.37, daily_pnl=5.0),
                Holding('T', 37018770, -34.0, primary='NYSE', price=28.4, daily_pnl=-5.0)]
        nothing = NOT_AN_ANSWER[0]
        assert nothing.of('place_order_simple') is None
        rpc = AccountRpc(book, place_order_simple=lambda **order: (
            nothing.of('place_order_simple') if order['contract'].conId == 9599491 else SuccessFail.success()))
        result = _liquidate(rpc, '--yes')
        assert rpc.orders.count(SentOrder(9599491, 'F', 'SELL', 100.0, True, None)) == 1
        _nothing_twice_and_nothing_else(rpc, book, result)

    def test_nor_is_a_cancel_all_that_came_back_with_a_word(self):
        """The first call of the liquidation comes back with "ok" - a word, not an
        answer: it is not asked for a second time, and whatever goes out after it
        (nothing, today) is closing orders, each once."""
        book = [Holding('WDS', 500001, 7.5, currency='AUD', exchange='ASX', primary='ASX', price=24.1, daily_pnl=6.0),
                Holding('BHP', 4036812, -340.0, currency='AUD', exchange='ASX', primary='ASX', price=41.6,
                        daily_pnl=-9.0)]
        a_word = NOT_AN_ANSWER[3]
        assert a_word.of('cancel_all') == 'ok'
        rpc = AccountRpc(book, cancel_all=a_word.to('cancel_all'))
        result = _liquidate(rpc, '--yes')
        assert rpc.more_than_reads.count('cancel_all') == 1
        _nothing_twice_and_nothing_else(rpc, book, result)

    def test_a_cancel_all_that_names_the_orders_it_cancelled_is_not_asked_for_again(self):
        """The wrong implementation the cancel-all's own answers were written against:
        a handler that asks for the cancel-all again when the first answer names
        orders - "until nothing is left". The fractional long in Sydney has a stop
        (1088) and the short a trailing stop (1090); the real cancel-all answers
        with a success that carries both ids. It was asked for ONCE, the two
        closes went out after it, each once, and the exit status is 0."""
        book = [Holding('WDS', 500001, 7.5, currency='AUD', exchange='ASX', primary='ASX', price=24.1, daily_pnl=6.0),
                Holding('BHP', 4036812, -340.0, currency='AUD', exchange='ASX', primary='ASX', price=41.6,
                        daily_pnl=-9.0)]
        stops = WorkingOrders(1088, 1090)
        rpc = AccountRpc(book, cancel_all=stops.cancel_all)
        result = _liquidate(rpc, '--yes')
        assert stops.asked == 1 and stops.working == []
        assert rpc.more_than_reads == ['cancel_all', 'place_order_simple', 'place_order_simple']
        assert rpc.orders == [SentOrder(500001, 'WDS', 'SELL', 7.5, True, None),
                              SentOrder(4036812, 'BHP', 'BUY', 340.0, True, None)]
        assert result.returncode == 0

    def test_nor_is_one_that_names_an_order_it_could_not_cancel(self):
        """The same book; the trailing stop cannot be cancelled just now, and the real
        cancel-all says so in its own words ("Failed to cancel: [1090]"). Asked
        again, it would cancel it - after the closes had gone out. It was asked
        for once; the stop that could not be cancelled is still working, which
        is what the warning is for; the closes went out, each once."""
        book = [Holding('WDS', 500001, 7.5, currency='AUD', exchange='ASX', primary='ASX', price=24.1, daily_pnl=6.0),
                Holding('BHP', 4036812, -340.0, currency='AUD', exchange='ASX', primary='ASX', price=41.6,
                        daily_pnl=-9.0)]
        stops = WorkingOrders(1088, 1090, in_the_way={1090})
        rpc = AccountRpc(book, cancel_all=stops.cancel_all)
        result = _liquidate(rpc, '--yes')
        assert stops.asked == 1 and stops.working == [1090]
        assert rpc.more_than_reads == ['cancel_all', 'place_order_simple', 'place_order_simple']
        assert 'Failed to cancel: [1090]' in result.flat and result.returncode == 0


# --------------------------------------------------------------------------- the cancel-all raised: go on, and say what is left
#
# Statement 6, added with the owner's decision 5b of 2026-12-13 ("carry on to the
# closes, report the step that raised, name orders left working"): a cancel-all
# that RAISES - however the client ends the call - does not end the liquidation
# (the property in TestOneFailureNeverStrandsTheRest, whose marker went when
# this was decided), and whether it cancelled anything is then unknown. So,
# whatever it did cancel before it raised - nothing, some, everything:
#
# * every non-zero position gets its close attempt, each once, after the ONE
#   cancel-all; besides its reads the command asks trader_service for nothing
#   else - no second cancel-all, no cancel of a single order, no second close;
# * what it reports names EXACTLY the orders still working when the closes are
#   done: an order the close of its instrument displaced has ended and is not
#   named, an order nothing displaced (a resting opening order, another owner's
#   stop, the stop of a position whose close was refused or not answered) is,
#   and the closes this command has itself just placed - working too, when the
#   venue holds a market order - are not;
# * the exit status is 1, whatever the closes answered.
#
# The orders are the fake's (``Resting``): ``get_trades`` answers with what is
# working when it is asked. Of the report's wording one thing is used: an order
# left working is named on a line of its own that begins "order <id>:".

from agent_surface_harness import Resting   # noqa: E402
import re                                   # noqa: E402

_WORKING_STATUS = st.sampled_from(['Submitted', 'PreSubmitted', 'PendingSubmit', 'PendingCancel'])
_ORDER_TYPE = st.sampled_from(['STP', 'TRAIL', 'LMT', 'STP LMT'])
_OWNER = st.sampled_from(['', 'manual', 'orb_wds|mmr:5f0c2a', 'proposal_41'])


@st.composite
def _working_orders(draw, book):
    """Up to six working orders, each with an id of its own: the caller's own exits
    of open positions, which the close of the instrument displaces when it is
    placed - and orders no close displaces, on a position's instrument or on
    another one (a resting opening order, another owner's)."""
    open_rows = [h for h in book if h.position != 0]
    orders = []
    for order_id in draw(st.lists(st.integers(min_value=1, max_value=8000), max_size=6, unique=True)):
        if draw(st.booleans()):
            held = draw(st.sampled_from(open_rows))
            orders.append(Resting(order_id, held.con_id, held.symbol, 'SELL' if held.position > 0 else 'BUY',
                                  draw(_ORDER_TYPE), abs(held.position), draw(_WORKING_STATUS), own_exit=True))
        else:
            con_id = draw(st.sampled_from([h.con_id for h in book] + [900_000_001]))
            orders.append(Resting(order_id, con_id, 'XOM', draw(st.sampled_from(['BUY', 'SELL'])), draw(_ORDER_TYPE),
                                  draw(_magnitude), draw(_WORKING_STATUS), order_ref=draw(_OWNER), own_exit=False))
    return orders


def _named_as_left_working(result) -> list:
    return sorted(int(order_id) for order_id in re.findall(r'^\s*order (\d+): ', result.text, flags=re.M))


class TestTheCancelAllRaised:
    @_SETTINGS
    @given(book=_books(min_open=1), data=st.data(), held_by_the_venue=st.booleans())
    def test_every_position_is_still_closed_once_and_exactly_the_orders_left_working_are_named(
            self, book, data, held_by_the_venue):
        """Any book, any working orders, any subset of them cancelled before the
        cancel-all raised (in any way the client ends a call), any subset of the
        closes refused and any other subset not answered."""
        open_ids = [h.con_id for h in book if h.position != 0]
        working = data.draw(_working_orders(book))
        cancelled = set(data.draw(st.lists(st.sampled_from([order.order_id for order in working]), unique=True))
                        if working else [])
        ending = data.draw(_ENDS_UNANSWERED).of('cancel_all')
        silent = data.draw(st.dictionaries(st.sampled_from(open_ids), _NOT_ANSWERED))
        refused = set(data.draw(st.lists(st.sampled_from(open_ids), unique=True))) - set(silent)
        rpc = AccountRpc(book, working=working, closes_rest=held_by_the_venue, refuses=refused, raises=silent)

        def raised_having_cancelled_those():
            rpc.working[:] = [order for order in rpc.working if order.order_id not in cancelled]
            raise ending

        rpc.answers['cancel_all'] = raised_having_cancelled_those
        result = _liquidate(rpc, '--yes')

        assert Counter(rpc.orders) == _closes(book)                       # each non-zero row, once
        assert _cancelled_before_any_close(rpc)
        assert sorted(rpc.more_than_reads) == ['cancel_all'] + ['place_order_simple'] * len(open_ids)
        still_working = sorted({order.order_id for order in rpc.working} - set(rpc.resting_closes))
        assert _named_as_left_working(result) == still_working
        assert result.returncode == 1

    @pytest.mark.parametrize('ending', UNANSWERED, ids=lambda ending: ending.how)
    def test_the_list_of_working_orders_is_not_answered_either_and_every_close_was_still_attempted(self, ending):
        """Walked: the cancel-all and the one read after the closes both end the way
        the client ends a call that gets no answer. Every position was still sent
        its close, once; nothing else was asked for; no order is named; exit 1."""
        stop = Resting(1090, 9599491, 'F', 'SELL', 'STP', 100.0)
        rpc = AccountRpc(_READABLE, working=[stop], cancel_all=_never_answers(ending.of('cancel_all')),
                         get_trades=_never_answers(ending.of('get_trades')))
        result = _liquidate(rpc, '--yes')
        assert Counter(rpc.orders) == _closes(_READABLE)
        _nothing_twice_and_nothing_else(rpc, _READABLE, result)
        assert rpc.names.count('get_trades') == 1 and _named_as_left_working(result) == []

    def test_a_stop_displaced_by_its_close_is_not_named_and_an_opening_order_left_resting_is(self):
        """The property above on a book a person can read. Nothing was cancelled. F's
        stop (1090) is displaced when F's close is placed; the short's trailing
        stop (1091) stays, because the short's close is refused; the bid for
        another instrument (1088) is an opening order no close touches."""
        working = [Resting(1088, 208813719, 'GOOGL', 'BUY', 'LMT', 10.0, own_exit=False),
                   Resting(1090, 9599491, 'F', 'SELL', 'STP', 100.0),
                   Resting(1091, 4036812, 'BHP', 'BUY', 'TRAIL', 340.0)]
        rpc = AccountRpc(_READABLE, working=working, refuses={4036812},
                         cancel_all=_never_answers(TimeoutError('RPC cancel_all timed out after 30s; outcome UNKNOWN')))
        result = _liquidate(rpc, '--yes')
        assert Counter(rpc.orders) == _closes(_READABLE)
        assert rpc.more_than_reads == ['cancel_all'] + ['place_order_simple'] * 3
        assert _named_as_left_working(result) == [1088, 1091] and result.returncode == 1


# --------------------------------------------------------------------------- a book a strategy owns part of
#
# (Numbered 7 at integration, batch 14: statement 6 is the cancel-all that raised, above.)
# ADDED (fix unit C71, BUG-236). The scope paragraph of the module docstring leaves books a
# strategy owns out of statements 2 to 5: such a holding is closed through its strategy's
# executor, not by a direct market order. What that hand-over may NOT cost is stated here.
#
# 7. *A strategy's holding is handed over once, and a close that was not sent is not called
#    sent.* For every book, whichever of its open positions a strategy holds, and whatever
#    each executor answers (SUBMITTED, CLOSED, DEFERRED, PENDING): the working orders are
#    cancelled once, first; each holding a strategy owns is handed to that strategy's
#    executor exactly once and gets NO direct order; every other open position gets its
#    own closing order exactly once, as in statement 2 - whatever the executors answered;
#    nothing else is asked of trader_service; and the exit status is 1 exactly when some
#    executor answered that its close was not sent (DEFERRED, PENDING). Until BUG-236 was
#    repaired the status was 0, and the line "Close X: submitted", for such a holding -
#    whose stop the cancel-all had just cancelled.

_EXECUTOR_SAYS = st.sampled_from(['SUBMITTED', 'CLOSED', 'DEFERRED', 'PENDING'])
_SENT_BY_THE_EXECUTOR = ('SUBMITTED', 'CLOSED')


def _owned_by_strategies(book, statuses) -> AccountRpc:
    """``book`` with the holdings in ``statuses`` (conId -> what its executor answers)
    attributed, whole, to a strategy of their own."""
    def holdings(conid=None):
        return [dict(strategy=f'strategy_{h.con_id}', conid=h.con_id, quantity=abs(h.position),
                     protective_order_id=None)
                for h in book if h.con_id in statuses and (conid is None or conid == h.con_id)]

    def executor(strategy, conid, reason=''):
        status = statuses[conid]
        return SuccessFail.success(obj=dict(
            strategy=strategy, conid=conid, quantity=next(abs(h.position) for h in book if h.con_id == conid),
            status=status, order_ids=[7001] if status == 'SUBMITTED' else [], intent_id='close-1',
            emergency_pending=False, detail='' if status in _SENT_BY_THE_EXECUTOR else 'waiting'))

    return AccountRpc(book, list_strategy_holdings=holdings, close_strategy_holding=executor)


def _handed_over_once_and_the_rest_closed(rpc, book, statuses, result) -> None:
    handed = Counter(call.args[1] for call in rpc.made('close_strategy_holding'))
    assert handed == Counter(list(statuses)), 'a strategy holding was not handed to its executor exactly once'
    assert Counter(rpc.orders) == _closes([h for h in book if h.con_id not in statuses])
    assert rpc.more_than_reads[:1] == ['cancel_all'] and rpc.more_than_reads.count('cancel_all') == 1
    assert set(rpc.more_than_reads) <= {'cancel_all', 'place_order_simple', 'close_strategy_holding'}
    not_sent = any(status not in _SENT_BY_THE_EXECUTOR for status in statuses.values())
    assert result.returncode == (1 if not_sent else 0)


class TestABookAStrategyOwnsPartOf:
    @_SETTINGS
    @given(book=_books(min_open=1), data=st.data())
    def test_each_strategy_holding_is_handed_over_once_and_a_close_not_sent_is_not_called_sent(self, book, data):
        open_positions = [h.con_id for h in book if h.position != 0]
        owned = data.draw(st.lists(st.sampled_from(open_positions), unique=True, min_size=1),
                          label='held by a strategy')
        statuses = {con_id: data.draw(_EXECUTOR_SAYS, label=f'the executor of {con_id} answers') for con_id in owned}
        rpc = _owned_by_strategies(book, statuses)
        result = _liquidate(rpc, '--yes')
        _handed_over_once_and_the_rest_closed(rpc, book, statuses, result)

    @pytest.mark.parametrize('status', ['SUBMITTED', 'CLOSED', 'DEFERRED', 'PENDING'])
    @pytest.mark.parametrize('alone', [True, False], ids=['alone', 'beside an operator-owned position'])
    def test_one_strategy_holding_whose_executor_answers_each_status_in_turn(self, status, alone):
        """The property above on a book a person can read: F is a strategy's, the short in
        BHP is the operator's."""
        book = [Holding('F', 9599491, 100.0, primary='NYSE', daily_pnl=14.0)] + ([] if alone else [
            Holding('BHP', 4036812, -340.0, currency='AUD', exchange='ASX', primary='ASX', daily_pnl=-9.0)])
        rpc = _owned_by_strategies(book, {9599491: status})
        result = _liquidate(rpc, '--yes')
        _handed_over_once_and_the_rest_closed(rpc, book, {9599491: status}, result)
        assert rpc.orders == ([] if alone else [_ITS_CLOSE])
        assert f'strategy strategy_9599491: {status}' in result.flat and 'Close F: submitted' not in result.flat
        assert ('NOT confirmed closed: F.' in result.flat) is (status not in _SENT_BY_THE_EXECUTOR)
