"""`close-all-positions` gives every position its close. (BUG-76)

The command cancels every working order - the stops among them - and then
closes each position. The loop over the positions had no isolation, and
``MMR.close_position`` let a call that was not answered out as the exception:
with F long 100 and T short 34, F's close timing out at the RPC, the command
ended at F - `TimeoutError: RPC place_order_simple timed out after 30s`, exit
1 - and T was never attempted: open, with its stop already cancelled.

What holds now:

1. Whatever happens to one close - refused, not answered, a reply that is no
   answer, an executor that could not be asked - every other non-zero position
   is attempted, exactly once, on its own conId, after the one cancel-all.
2. The command ends by naming the positions whose close was not confirmed, and
   exits 1; when every close was confirmed it names none and exits 0.
3. A close that is not answered is reported as UNKNOWN - the order may have
   been placed - by ``MMR.close_position`` itself (a failure that starts
   ``UNKNOWN:``, carries the exception, and is NOT "provably never sent"), as
   ``buy`` and ``sell`` report it; it is sent ONCE.
4. A row whose size is not a number (BUG-24) is listed as unreadable, gets no
   order, and is named among the unconfirmed; the other rows are closed.
5. Rule 1 holds for the REPORT of a close that raised as well: when the line
   that says "UNKNOWN" cannot itself be printed (the write ends in an
   exception), the positions after it are still attempted, once each, and the
   position is named at the end. (A closed stdout is not that: Rich ends the
   process there with SystemExit, which nothing in this loop catches - the
   owner's decision 22, not this repair.)

What is NOT changed, and is pinned as it stands in
tests/invariants/test_close_all_liquidation.py: the cancel-all still comes
first, once; a cancel-all that RAISES still ends the command before any close
(owner decision 22f, not this repair).
"""
from collections import Counter

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from agent_surface_harness import (AccountRpc, Holding, SentOrder, no_role_from_the_shell,  # noqa: F401 (fixture)
                                   run_mmr, sdk_over)
from agent_surface_harness import nothing_leaves_the_process  # noqa: F401 (fixture: a test starts no process)
from agent_surface_harness import NOT_AN_ANSWER, UNANSWERED
from trader.common.reactivex import SuccessFail

NAN = float('nan')
BOOK = (Holding('F', 9599491, 100.0, primary='NYSE', price=11.37, daily_pnl=5.0),
        Holding('WDS', 500001, 7.5, currency='AUD', exchange='ASX', primary='ASX', price=24.1, daily_pnl=-2.0),
        Holding('T', 37018770, -34.0, primary='NYSE', price=28.4, daily_pnl=-5.0))
SELL_F = SentOrder(9599491, 'F', 'SELL', 100.0, True, None)
SELL_WDS = SentOrder(500001, 'WDS', 'SELL', 7.5, True, None)
COVER_T = SentOrder(37018770, 'T', 'BUY', 34.0, True, None)

_magnitude = st.one_of(st.integers(min_value=1, max_value=250_000).map(float),
                       st.floats(min_value=1e-4, max_value=5e4, allow_nan=False, allow_infinity=False))
_position = st.one_of(st.just(0.0), _magnitude, _magnitude.map(lambda size: -size))
_ENDINGS = [TimeoutError('RPC place_order_simple timed out after 30s; outcome UNKNOWN'),
            ConnectionError('trader_service closed the connection'),
            RuntimeError('reply could not be decoded'),
            OSError(54, 'Connection reset by peer')] + [ending.of('place_order_simple') for ending in UNANSWERED]


@st.composite
def _a_signed_book_and_what_happens_to_each_close(draw):
    """Up to seven rows - long, short, flat, fractional - and for each non-zero
    one: its close is placed, refused, or not answered (in one of the ways the
    real client ends a call, or one written by hand)."""
    con_ids = draw(st.lists(st.integers(min_value=1, max_value=900_000_000), min_size=1, max_size=7, unique=True))
    book = [Holding(f'S{index}', con_id, draw(_position), primary='NYSE',
                    price=draw(st.floats(min_value=0.01, max_value=5000)),
                    daily_pnl=draw(st.floats(min_value=-5000, max_value=5000)))
            for index, con_id in enumerate(con_ids)]
    fate = {holding.con_id: draw(st.sampled_from(['placed', 'refused', 'not answered']))
            for holding in book if holding.position != 0}
    raises = {con_id: draw(st.sampled_from(_ENDINGS)) for con_id, what in fate.items() if what == 'not answered'}
    refuses = {con_id for con_id, what in fate.items() if what == 'refused'}
    return book, fate, refuses, raises


def _closes(book) -> Counter:
    return Counter(SentOrder(h.con_id, h.symbol, 'SELL' if h.position > 0 else 'BUY', abs(h.position), True, None)
                   for h in book if h.position != 0)


@settings(max_examples=200, deadline=None)
@given(case=_a_signed_book_and_what_happens_to_each_close())
def test_every_non_zero_row_is_attempted_once_on_its_own_conid_after_the_cancel_all(case):
    """Rules 1 and 2, over every failing and raising subset of a signed book."""
    book, fate, refuses, raises = case
    rpc = AccountRpc(book, refuses=refuses, raises=raises)

    result = run_mmr(['close-all-positions', '--yes'], sdk_over(rpc))

    assert Counter(rpc.orders) == _closes(book)                 # each once, its own conId, side and size
    if fate:
        assert rpc.more_than_reads == ['cancel_all'] + ['place_order_simple'] * len(fate)   # one cancel, first
    unconfirmed = sorted(h.symbol for h in book if fate.get(h.con_id, 'placed') != 'placed')
    assert result.returncode == (1 if unconfirmed else 0)
    if unconfirmed:
        named = result.flat.split('NOT confirmed closed: ')[1].split('. Check')[0]
        assert sorted(named.split(', ')) == unconfirmed
        assert f'{len(unconfirmed)} of {len(fate)} position(s)' in result.flat
    else:
        assert 'NOT confirmed closed' not in result.flat


def test_the_reproduction_the_first_close_times_out_and_the_others_are_still_closed():
    rpc = AccountRpc(BOOK, raises={9599491})

    result = run_mmr(['close-all-positions', '--yes'], sdk_over(rpc))

    assert rpc.orders == [SELL_F, SELL_WDS, COVER_T]
    assert rpc.more_than_reads == ['cancel_all', 'place_order_simple', 'place_order_simple', 'place_order_simple']
    assert 'Close F: failed — UNKNOWN: close SELL 100 F: RPC place_order_simple timed out after 30s' in result.flat
    assert 'the order MAY have been placed' in result.flat
    assert [result.flat.count(f'Close {symbol}: submitted') for symbol in ('F', 'WDS', 'T')] == [0, 1, 1]
    assert 'close-all-positions: 1 of 3 position(s) NOT confirmed closed: F.' in result.flat
    assert result.returncode == 1


def test_a_liquidation_in_which_every_close_was_confirmed_names_none_and_exits_zero():
    rpc = AccountRpc(BOOK)

    result = run_mmr(['close-all-positions', '--yes'], sdk_over(rpc))

    assert rpc.orders == [SELL_F, SELL_WDS, COVER_T]
    assert 'NOT confirmed closed' not in result.flat and result.returncode == 0


def test_a_refused_close_and_one_that_is_not_answered_are_both_named_at_the_end():
    rpc = AccountRpc(BOOK, refuses={500001}, raises={37018770: ConnectionError('trader_service closed the connection')})

    result = run_mmr(['close-all-positions', '--yes'], sdk_over(rpc))

    assert rpc.orders == [SELL_F, SELL_WDS, COVER_T]
    assert 'close-all-positions: 2 of 3 position(s) NOT confirmed closed: WDS, T.' in result.flat
    assert rpc.refusals[500001] in result.flat and 'trader_service closed the connection' in result.flat
    assert result.returncode == 1


@pytest.mark.parametrize('came_back', NOT_AN_ANSWER, ids=lambda came_back: came_back.how)
def test_a_close_that_comes_back_with_no_answer_is_reported_unknown_and_the_others_are_closed(came_back):
    """A reply that is no answer raises where ``MMR.close_position`` reads it. The
    loop reports it - the request WAS received, the order may be working - and
    goes on."""
    rpc = AccountRpc(BOOK, place_order_simple=lambda **order: (
        came_back.of('place_order_simple') if int(order['contract'].conId) == 9599491 else SuccessFail.success()))

    result = run_mmr(['close-all-positions', '--yes'], sdk_over(rpc))

    assert rpc.orders == [SELL_F, SELL_WDS, COVER_T]
    assert 'Close F: UNKNOWN - ' in result.flat and '(the order may have been placed; check `mmr orders`)' in result.flat
    assert 'close-all-positions: 1 of 3 position(s) NOT confirmed closed: F.' in result.flat
    assert result.returncode == 1


@pytest.mark.parametrize('write_ends_in', [
    OSError(5, 'Input/output error'),
    UnicodeEncodeError('ascii', 'Close F: UNKNOWN \u2014', 17, 18, 'ordinal not in range(128)'),
    RuntimeError('the console could not render the line'),
], ids=lambda error: type(error).__name__)
def test_an_unknown_line_that_cannot_be_printed_does_not_strand_the_positions_after_it(write_ends_in, monkeypatch):
    """Rule 5. F's close comes back as no answer, and the line that reports it
    raises where it is written. That exception left the loop: WDS and T were
    never attempted, with every stop already cancelled."""
    import trader.mmr_cli as cli
    printed = cli._print_words

    def a_console_that_cannot_write_one_line(message, style):
        if str(message).startswith('Close F: UNKNOWN'):
            raise write_ends_in
        printed(message, style)

    monkeypatch.setattr(cli, '_print_words', a_console_that_cannot_write_one_line)
    rpc = AccountRpc(BOOK, place_order_simple=lambda **order: (
        NOT_AN_ANSWER[0].of('place_order_simple') if int(order['contract'].conId) == 9599491
        else SuccessFail.success()))

    result = run_mmr(['close-all-positions', '--yes'], sdk_over(rpc))

    assert rpc.orders == [SELL_F, SELL_WDS, COVER_T]            # each once: F is not sent again either
    assert rpc.more_than_reads == ['cancel_all', 'place_order_simple', 'place_order_simple', 'place_order_simple']
    assert 'Close F: UNKNOWN' not in result.flat                # the line that could not be written
    assert [result.flat.count(f'Close {symbol}: submitted') for symbol in ('WDS', 'T')] == [1, 1]
    assert 'close-all-positions: 1 of 3 position(s) NOT confirmed closed: F.' in result.flat
    assert result.returncode == 1


def test_an_executor_that_cannot_be_reached_for_one_holding_does_not_strand_the_others():
    """F is a strategy's holding and the executor's answer is lost: that raises out
    of ``MMR.close_position`` (the direct order is NOT sent - the executor may
    have taken the close). The positions after F are still closed."""
    def lost(strategy, conid, reason=''):
        raise TimeoutError('RPC close_strategy_holding timed out after 30s')

    rpc = AccountRpc(BOOK, close_strategy_holding=lost, list_strategy_holdings=lambda conid=None: [
        {'strategy': 'orb_f', 'conid': 9599491, 'quantity': 100.0}] if conid in (None, 9599491) else [])

    result = run_mmr(['close-all-positions', '--yes'], sdk_over(rpc))

    assert rpc.orders == [SELL_WDS, COVER_T]
    assert 'Close F: UNKNOWN - TimeoutError: RPC close_strategy_holding timed out after 30s' in result.flat
    assert 'NOT confirmed closed: F.' in result.flat and result.returncode == 1


def test_a_row_whose_size_is_not_a_number_is_listed_as_unreadable_gets_no_order_and_is_named():
    """Rule 4. It was listed as "nan shares (SHORT)" and sent as BUY nan."""
    book = (BOOK[0], Holding('WDS', 500001, NAN, currency='AUD', exchange='ASX', primary='ASX', price=24.1,
                             daily_pnl=-2.0), BOOK[2])
    rpc = AccountRpc(book)

    result = run_mmr(['close-all-positions', '--yes'], sdk_over(rpc))

    assert rpc.orders == [SELL_F, COVER_T]
    assert rpc.more_than_reads == ['cancel_all', 'place_order_simple', 'place_order_simple']
    assert 'WDS: size unreadable (nan)' in result.flat and 'shares (SHORT)' in result.flat   # T is the short
    assert 'nan shares' not in result.flat
    assert 'Close WDS: failed — the position size could not be read (nan); no order was built for it' in result.flat
    assert 'close-all-positions: 1 of 3 position(s) NOT confirmed closed: WDS.' in result.flat
    assert result.returncode == 1


def test_a_dry_run_lists_the_unreadable_row_and_asks_for_nothing():
    book = (BOOK[0], Holding('WDS', 500001, NAN, currency='AUD', exchange='ASX', primary='ASX', price=24.1))
    rpc = AccountRpc(book)

    result = run_mmr(['close-all-positions', '--dry-run'], sdk_over(rpc))

    assert rpc.more_than_reads == [] and 'WDS: size unreadable (nan)' in result.flat


# --------------------------------------------------------------------------- MMR.close_position itself

@pytest.mark.parametrize('ending', _ENDINGS, ids=repr)
@pytest.mark.parametrize('held', [100.0, -34.0])
def test_a_close_that_is_not_answered_is_unknown_and_was_sent_once(held, ending):
    """Rule 3."""
    rpc = AccountRpc([Holding('F', 9599491, held, primary='NYSE', price=11.37)], raises={9599491: ending})

    outcome = sdk_over(rpc).close_position('F', con_id=9599491)

    action = 'SELL' if held > 0 else 'BUY'
    assert rpc.orders == [SentOrder(9599491, 'F', action, abs(held), True, None)]
    assert rpc.more_than_reads == ['place_order_simple']
    assert not outcome.is_success() and outcome.not_submitted is False
    assert outcome.error.startswith(f'UNKNOWN: close {action} {abs(held):g} F: ') and str(ending) in outcome.error
    assert 'the order MAY have been placed' in outcome.error and '`mmr orders`' in outcome.error
    assert outcome.exception is ending


def test_an_answer_is_passed_on_as_it_came():
    """The envelope is for a call that RAISED. A refusal is the server's answer."""
    rpc = AccountRpc([Holding('F', 9599491, 100.0, primary='NYSE', price=11.37)], refuses={9599491})

    outcome = sdk_over(rpc).close_position('F', con_id=9599491)

    assert not outcome.is_success() and outcome.error == rpc.refusals[9599491]
