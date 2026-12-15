"""`close-all-positions` prints the words it did not write as text - every line. (BUG-354)

The command cancels every working order and then closes each position. Four of
the lines it prints carry somebody else's words:

1. `Warning: cancel-all failed: <the server's words>`
2. `Close X: failed — <the server's words, or the SDK's around what the call raised>`
3. `Close X: UNKNOWN - <type>: <what was raised> (the order may have been placed; ...)`
4. `close-all-positions: N of M position(s) NOT confirmed closed: <the symbols>. ...`

Read as console markup, a "[/...]" in such words raises where the line is
printed and a "[lower-case]" word is dropped. Lines 1 and 2 did both until
BUG-126 was repaired, and are held by tests/invariants/test_close_all_liquidation.py
(a refusal, a raise). Line 3 was added by the repair of BUG-76, whose plan gave
its words and said nothing of how it is printed: written like its neighbours
then were, a close that raised with "[/stop 1090]" in its words - the console
library's own error QUOTES such a tag - ended the liquidation at the report of
it, with the positions after it open and every stop already cancelled. Line 4
names positions by symbol, and a symbol is the server's word too.

What is pinned here is lines 3 and 4, which no test held with such words (each
test below fails when its line is put between colour tags again), and line 2
for a symbol in brackets:

* a close that raises OUT OF ``MMR.close_position`` - a strategy's executor
  that could not be asked - in words the console reads as a closing tag, as a
  path in brackets, as a style, and as the console library's own error: every
  other position is closed, once; the line carries what was raised whole; the
  position is named at the end; exit status 1;
* symbols the console reads as a closing tag and as a style: listed, reported
  and named at the end as they are, and every position attempted once.

Printing only: what the loop sends is what it sent (the orders are compared in
every test).
"""
import pytest
from rich.errors import MarkupError
from rich.markup import render

from agent_surface_harness import (AccountRpc, Holding, SentOrder, no_role_from_the_shell,  # noqa: F401 (fixture)
                                   run_mmr, sdk_over)
from agent_surface_harness import nothing_leaves_the_process  # noqa: F401 (fixture: a test starts no process)

BOOK = (Holding('F', 9599491, 100.0, primary='NYSE', price=11.37, daily_pnl=5.0),
        Holding('WDS', 500001, 7.5, currency='AUD', exchange='ASX', primary='ASX', price=24.1, daily_pnl=-2.0),
        Holding('T', 37018770, -34.0, primary='NYSE', price=28.4, daily_pnl=-5.0))
SELL_WDS = SentOrder(500001, 'WDS', 'SELL', 7.5, True, None)
COVER_T = SentOrder(37018770, 'T', 'BUY', 34.0, True, None)


def _the_console_librarys_own_error() -> MarkupError:
    """Made by the console library, from a report line put between tags."""
    try:
        render('[red]Close F: failed — all 100 held are reserved by working reductions [/stop 1090][/red]')
    except MarkupError as error:
        return error
    raise AssertionError('the console library read "[/stop 1090]" without raising')


_RAISED = {
    'a closing tag': lambda: RuntimeError(
        'close of orb_f/9599491 not taken: all 100 held are reserved by working reductions [/stop 1090]'),
    'a path in brackets': lambda: OSError(
        'the intent journal is not writable - see [/home/trader/.local/share/mmr/logs/strategy_service.log]'),
    'a style': lambda: TimeoutError('RPC close_strategy_holding timed out after 30s [stop 1090, trail 1091]'),
    "the console library's own error": _the_console_librarys_own_error,
}


@pytest.mark.parametrize('raised', _RAISED)
def test_the_unknown_line_carries_what_was_raised_whole_and_the_positions_after_it_are_closed(raised):
    """Line 3. F is a strategy's holding and asking its executor raises: that
    leaves ``MMR.close_position`` as the exception (the direct order is NOT
    sent - the executor may have taken the close), and the loop reports it."""
    error = _RAISED[raised]()

    def lost(strategy, conid, reason=''):
        raise error

    rpc = AccountRpc(BOOK, close_strategy_holding=lost, list_strategy_holdings=lambda conid=None: [
        {'strategy': 'orb_f', 'conid': 9599491, 'quantity': 100.0}] if conid in (None, 9599491) else [])

    result = run_mmr(['close-all-positions', '--yes'], sdk_over(rpc))

    assert rpc.orders == [SELL_WDS, COVER_T]                    # each once; F's close is the executor's
    assert rpc.more_than_reads.count('cancel_all') == 1 and rpc.more_than_reads[0] == 'cancel_all'
    assert (f'Close F: UNKNOWN - {type(error).__name__}: {error} '
            f'(the order may have been placed; check `mmr orders`)') in result.flat
    assert [result.flat.count(f'Close {symbol}: submitted') for symbol in ('WDS', 'T')] == [1, 1]
    assert 'close-all-positions: 1 of 3 position(s) NOT confirmed closed: F.' in result.flat
    assert result.returncode == 1


def test_symbols_the_console_reads_as_markup_are_listed_reported_and_named_at_the_end_as_they_are():
    """Lines 2 and 4 (and the listing). The first symbol reads as a closing tag,
    the second as a style; the first close is not answered, the second is
    refused, the third is placed."""
    book = (Holding('F[/x]', 9599491, 100.0, primary='NYSE', price=11.37, daily_pnl=5.0),
            Holding('W[old]', 500001, 7.5, primary='NYSE', price=24.1, daily_pnl=-2.0),
            Holding('T', 37018770, -34.0, primary='NYSE', price=28.4, daily_pnl=-5.0))
    rpc = AccountRpc(book, refuses={500001}, raises={9599491})

    result = run_mmr(['close-all-positions', '--yes'], sdk_over(rpc))

    assert rpc.orders == [SentOrder(9599491, 'F[/x]', 'SELL', 100.0, True, None),
                          SentOrder(500001, 'W[old]', 'SELL', 7.5, True, None), COVER_T]
    assert rpc.more_than_reads == ['cancel_all', 'place_order_simple', 'place_order_simple', 'place_order_simple']
    assert 'F[/x]: 100 shares (LONG)' in result.flat and 'W[old]: 7.5 shares (LONG)' in result.flat
    assert 'Close F[/x]: failed — UNKNOWN: close SELL 100 F[/x]: ' in result.flat
    assert f'Close W[old]: failed — {rpc.refusals[500001]}' in result.flat
    assert ('close-all-positions: 2 of 3 position(s) NOT confirmed closed: F[/x], W[old]. '
            'Check `mmr orders` and `mmr portfolio` before closing again.') in result.flat
    assert result.returncode == 1


def test_the_end_of_run_line_under_json_names_the_same_symbols():
    """Line 4 as the one JSON document the command prints: the message is the
    same sentence, the symbols as they are, `success` false, exit status 1."""
    import json
    book = (Holding('F[/x]', 9599491, 100.0, primary='NYSE', price=11.37, daily_pnl=5.0),
            Holding('T', 37018770, -34.0, primary='NYSE', price=28.4, daily_pnl=-5.0))
    rpc = AccountRpc(book, raises={9599491})

    result = run_mmr(['--json', 'close-all-positions', '--yes'], sdk_over(rpc))

    assert rpc.orders == [SentOrder(9599491, 'F[/x]', 'SELL', 100.0, True, None), COVER_T]
    said = json.loads(result.stdout.strip().splitlines()[-1])
    # Adapted at integration (batch 14) for fix unit C71 (BUG-358): "When a close is not
    # confirmed, the one document that was printed (success false, the summary in `message`)
    # is now this document with the same two fields and the rest" - what the cancel-all
    # answered, every position with its outcome, the positions not confirmed. Before C71 the
    # document was the first two fields alone; they are as they were.
    assert said == {'success': False, 'message': (
        'close-all-positions: 1 of 2 position(s) NOT confirmed closed: F[/x]. '
        'Check `mmr orders` and `mmr portfolio` before closing again.'),
        'cancel_all': {'success': True, 'error': None},
        'positions': [
            {'symbol': 'F[/x]', 'conId': 9599491, 'size': 100.0, 'side': 'LONG', 'outcome': 'unknown',
             'confirmed': False, 'not_submitted': False,
             'error': ('UNKNOWN: close SELL 100 F[/x]: RPC place_order_simple timed out after 30s; the order MAY '
                       'have been placed - check `mmr orders` before closing again')},
            {'symbol': 'T', 'conId': 37018770, 'size': 34.0, 'side': 'SHORT', 'outcome': 'submitted',
             'confirmed': True, 'order_id': None}],
        'not_confirmed': ['F[/x]']}
    assert len([line for line in result.stdout.splitlines() if line.strip()]) == 1      # ONE document
    assert result.returncode == 1
