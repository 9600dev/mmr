"""`mmr close` says how many shares it SENT. (BUG-239; fix unit C71)

A close only reduces (decision 25, fix unit D34): when the position is smaller at the server
than it was when the command read it, the server sends what still closes and does not send
the rest. The SDK said so in a note - and the command went on printing the size ASKED as
"submitted": 100 held when `mmr close X --yes` read the position, 40 when the server
classified the order, SELL 40 at the broker (right), "Close X 100: submitted" on the screen.
The same for a close that went out smaller behind other working orders (BUG-206, fix unit
C27), which said nothing for `close` at all.

What holds now:

1. ``MMR.close_position`` reads the size sent off the reply - the reducing part of a close
   that was only partly placed, the size a cut-down exit went out for - and the result
   carries it (``quantity_sent``). A reply that placed everything is the reply as it came.
2. `mmr close` prints the size SENT as submitted and names the size asked beside it; the
   note (and, for a cut-down exit, the line that names the orders holding the rest) follows.
   Its JSON keeps ``quantity`` (asked), and its ``message`` names the size sent.
3. With the position unchanged the command prints exactly what it printed.
4. The verdict, the exit status and what reaches the broker are what they were.

Not built here, and why (handed back): the JSON reply of a PARTLY PLACED close gains no
``quantity_sent`` key - tests/test_close_reduce_only.py pins that reply's keys exactly
("in the JSON reply's existing ``notes``, and nowhere else in it"). A cut-down close, which
no test pins, carries ``quantity_sent`` and ``cut`` as `sell` and `protect` do.
"""
import contextlib
import io
import json

import pytest

from agent_surface_harness import (AccountRpc, Holding, no_role_from_the_shell,  # noqa: F401 (fixture)
                                   run_mmr, sdk_over)
from agent_surface_harness import nothing_leaves_the_process  # noqa: F401 (fixture: a test starts no process)
from command_harness import run_cli
from test_stale_portfolio_row_at_the_broker import AIG, STALE_AIG, _observe, reported
from trader.common.reactivex import SuccessFail

F, T = 9599491, 37018770
BOOK = (Holding('F', F, 100.0, primary='NYSE', price=11.37, daily_pnl=5.0),
        Holding('T', T, -34.0, primary='NYSE', price=28.4, daily_pnl=-5.0))

NOTE = '40 of 100 were still held and are being closed; the rest was not sent: close only reduces'
CUT_LINE = ('SELL of conId 9599491 sent for 20 of the 100 asked: the other 80 are held by working order(s) '
            '#41 (STP SELL 80, orb_f)')


def _part_placed(**order):
    """The server's reply when the position it read was smaller than the order."""
    reply = SuccessFail.success(obj=None)
    reply.execution_outcome = {
        'reduction': {'status': 'SUBMITTED', 'quantity': 40.0, 'order_ids': [7]},
        'opening': {'status': 'REJECTED', 'quantity': order['quantity'] - 40.0,
                    'error': 'opening exposure requires an approved proposal'}}
    reply.error = 'PARTIAL: reduction SUBMITTED; opening REJECTED: opening exposure requires an approved proposal'
    return reply


def _cut_down(**order):
    """The server's reply when the exit went out smaller, behind another owner's stop."""
    reply = SuccessFail.success(obj=None)
    reply.cut = [{'quantity': float(order['quantity']), 'quantity_sent': 20.0, 'line': CUT_LINE,
                  'held_by': [{'order_id': 41, 'quantity': 80.0}]}]
    return reply


def _placed(**order):
    return SuccessFail.success(obj=None)


def _json(result) -> dict:
    return json.loads(result.stdout[result.stdout.index('{'):])


# --------------------------------------------------------------------------- 1. the SDK

def test_the_sdk_result_of_a_partly_placed_close_carries_the_size_sent():
    result = sdk_over(AccountRpc(BOOK, place_order_simple=_part_placed)).close_position('F')
    assert result.is_success() and result.quantity_sent == 40.0
    assert result.notes[0] == NOTE


def test_the_sdk_result_of_a_cut_down_close_carries_the_size_sent():
    result = sdk_over(AccountRpc(BOOK, place_order_simple=_cut_down)).close_position('F')
    assert result.is_success() and result.quantity_sent == 20.0
    assert result.cut[0]['line'] == CUT_LINE                                    # the server's account is kept


def test_a_close_that_was_cut_after_it_shrank_carries_the_smaller_size():
    """Both at once: 40 still held when the server read the position, and 20 of those sent
    because another order holds the rest. What went out is the 20."""
    def reply(**order):
        both = _part_placed(**order)
        both.cut = [{'quantity': 40.0, 'quantity_sent': 20.0, 'line': CUT_LINE, 'held_by': []}]
        return both

    result = sdk_over(AccountRpc(BOOK, place_order_simple=reply)).close_position('F')
    assert result.is_success() and result.quantity_sent == 20.0


def test_a_close_that_placed_everything_is_the_reply_as_it_came():
    result = sdk_over(AccountRpc(BOOK, place_order_simple=_placed)).close_position('F')
    assert result.is_success() and not hasattr(result, 'quantity_sent')


@pytest.mark.parametrize('outcome', [
    {'reduction': {'status': 'SUBMITTED', 'quantity': 'forty'}, 'opening': {'status': 'REJECTED'}},
    {'reduction': {'status': 'SUBMITTED'}, 'opening': {'status': 'REJECTED'}},
    {'reduction': None, 'opening': {'status': 'REJECTED'}},
    {'reduction': {'status': 'SUBMITTED', 'quantity': float('nan')}, 'opening': {'status': 'REJECTED'}},
], ids=['a word', 'no quantity', 'no reduction', 'not a number'])
def test_a_size_that_cannot_be_read_names_none_and_the_close_stays_what_it_was(outcome):
    """A report: a reply whose figure cannot be read is still the success it was."""
    def reply(**order):
        answer = SuccessFail.success(obj=None)
        answer.execution_outcome = outcome
        return answer

    result = sdk_over(AccountRpc(BOOK, place_order_simple=reply)).close_position('F')
    assert result.is_success() and not hasattr(result, 'quantity_sent')


def test_a_failed_close_names_no_size_sent():
    def refused(**order):
        failure = SuccessFail.fail(error='DEFERRED: SELL 100 of conId 9599491 not placed')
        failure.cut = [{'quantity': 100.0, 'quantity_sent': 20.0, 'line': CUT_LINE}]
        return failure

    result = sdk_over(AccountRpc(BOOK, place_order_simple=refused)).close_position('F')
    assert not result.is_success() and not hasattr(result, 'quantity_sent')


# --------------------------------------------------------------------------- 2. the command

def test_close_prints_the_size_sent_and_names_the_size_asked():
    result = run_mmr(['close', 'F', '--yes'], sdk_over(AccountRpc(BOOK, place_order_simple=_part_placed)))
    assert 'Close F 40 (of 100 asked): submitted' in result.flat
    assert 'Close F 100: submitted' not in result.flat
    assert f'note: {NOTE}' in result.flat and result.returncode == 0


def test_the_json_reply_keeps_the_size_asked_and_its_message_names_the_size_sent():
    result = run_mmr(['--json', 'close', 'F', '--yes'], sdk_over(AccountRpc(BOOK, place_order_simple=_part_placed)))
    reply = _json(result)
    assert reply['success'] is True and reply['quantity'] == 100.0
    assert reply['message'] == 'close F 40 (of 100 asked): submitted'
    assert reply['notes'][0] == NOTE and result.returncode == 0


def test_close_says_that_it_was_cut_down_and_who_holds_the_rest():
    """`close` beside another owner's working stop (BUG-206): the size sent, the size asked,
    and the server's line under a label of its own - not "replaced", the word for an exit
    this close cancelled."""
    result = run_mmr(['close', 'F', '--yes'], sdk_over(AccountRpc(BOOK, place_order_simple=_cut_down)))
    assert 'Close F 20 (of 100 asked): submitted' in result.flat
    assert f'cut: {CUT_LINE}' in result.flat and '! ' not in result.flat
    assert result.returncode == 0

    reply = _json(run_mmr(['--json', 'close', 'F', '--yes'], sdk_over(AccountRpc(BOOK, place_order_simple=_cut_down))))
    assert (reply['success'], reply['quantity'], reply['quantity_sent']) == (True, 100.0, 20.0)
    assert reply['cut'] == [CUT_LINE] and reply['replaced'] == []
    assert reply['message'] == 'close F 20 (of 100 asked): submitted'


def test_close_all_prints_the_cut_under_the_row_it_is_about():
    def reply(**order):
        return _cut_down(**order) if int(order['contract'].conId) == F else _placed(**order)

    result = run_mmr(['close-all-positions', '--yes'], sdk_over(AccountRpc(BOOK, place_order_simple=reply)))
    assert f'Close F: submitted cut: {CUT_LINE}' in result.flat and result.flat.count('cut:') == 1
    assert 'Close T: submitted' in result.flat and result.returncode == 0


# --------------------------------------------------------------------------- 3. the control

def test_with_everything_placed_the_command_prints_what_it_printed():
    result = run_mmr(['close', 'F', '--yes'], sdk_over(AccountRpc(BOOK, place_order_simple=_placed)))
    assert 'Close F 100: submitted — order None,' in result.flat
    assert 'asked' not in result.flat and 'cut:' not in result.flat and result.returncode == 0

    reply = _json(run_mmr(['--json', 'close', 'F', '--yes'], sdk_over(AccountRpc(BOOK, place_order_simple=_placed))))
    assert reply['message'] == 'close F 100: submitted' and reply['quantity'] == 100.0
    assert set(reply) <= {'success', 'symbol', 'quantity', 'order_id', 'broker_status', 'ib_messages', 'replaced',
                          'message', 'notes'}


# --------------------------------------------------------------------------- 4. through the real server

SHRINKS = dict(held=0, cache=[STALE_AIG], requirement=True)          # 11 AIG listed ...
TO_FIVE = reported(AIG, '5')                                        # ... 5 when the server classifies the order
THE_FIVE = '5 of 11 were still held and are being closed; the rest was not sent: close only reduces'


def _in_text(argv):
    """A step for ``_observe``: the command as a person runs it; what it printed, on one line."""
    def step(mmr):
        printed = io.StringIO()
        with contextlib.redirect_stdout(printed), contextlib.redirect_stderr(printed):
            run_cli(mmr, argv.split(), json_mode=False)
        return ' '.join(printed.getvalue().split())
    return step


@pytest.mark.asyncio
@pytest.mark.parametrize('requirement', [True, False], ids=['proposals required', 'proposals not required'])
async def test_the_command_names_what_the_real_server_sent(tmp_path, requirement):
    """Through the real handler and Trader: 11 when `mmr close AIG --yes` reads the position,
    5 when the server classifies the order. One SELL for 5 reaches the broker (it always
    did); the reply names 5 as sent and says the rest was not."""
    state = dict(SHRINKS, requirement=requirement)
    seen = await _observe(tmp_path, state, ['close AIG --yes'], moment=TO_FIVE)
    assert seen.calls == [('place_order_simple', 'SELL', 11.0)]
    assert seen.sent == ['MKT SELL 5 AIG DAY for global [exit]'] and seen.held == [('AIG', 5.0)]
    reply = seen.replies[-1]
    assert reply['success'] is True and reply['quantity'] == 11.0
    assert reply['message'] == 'close AIG 5 (of 11 asked): submitted'
    assert reply['notes'][0] == THE_FIVE


@pytest.mark.asyncio
async def test_the_text_of_the_command_names_what_the_real_server_sent(tmp_path):
    seen = await _observe(tmp_path, SHRINKS, [_in_text('close AIG --yes')], moment=TO_FIVE)
    assert seen.sent == ['MKT SELL 5 AIG DAY for global [exit]']
    printed = seen.replies[-1]
    assert 'Close AIG 5 (of 11 asked): submitted — order' in printed and 'Close AIG 11: submitted' not in printed
    assert f'note: {THE_FIVE}' in printed


@pytest.mark.asyncio
async def test_the_sdk_alone_names_what_the_real_server_sent(tmp_path):
    seen = await _observe(tmp_path, SHRINKS, [lambda mmr: mmr.close_position('AIG')], moment=TO_FIVE)
    assert seen.sent == ['MKT SELL 5 AIG DAY for global [exit]']
    result = seen.replies[-1]
    assert result.is_success() and result.quantity_sent == 5.0 and result.notes[0] == THE_FIVE


@pytest.mark.asyncio
async def test_with_the_position_unchanged_the_real_server_is_reported_as_it_was(tmp_path):
    """The control: the 11 are there when the server looks. Everything is sent, and the
    command says what it said."""
    whole = reported(AIG, '11')
    seen = await _observe(tmp_path, SHRINKS, ['close AIG --yes'], moment=whole)
    assert seen.sent == ['MKT SELL 11 AIG DAY for global [exit]']
    reply = seen.replies[-1]
    assert reply['success'] is True and reply['message'] == 'close AIG 11: submitted'
    assert 'quantity_sent' not in reply and 'cut' not in reply
    assert not [note for note in reply.get('notes', []) if 'close only reduces' in note]
