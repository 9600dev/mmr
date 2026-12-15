"""`close-all-positions` finishes its closes when its output stream is closed
under it. (Fix unit D78, the owner's decision 5a of 2026-12-13: "close-all no
longer dies at the helper's timeout".)

The command cancels every working order - the stops - and then closes the
positions one after another, printing a line for each. Until this change a
write to a closed stream ended it there: Rich's console answers a broken pipe
with ``SystemExit(1)``, which no ``except Exception`` of the loop holds. So a
reader that went away between the cancel-all and the last close - an agent
helper whose budget ran out and whose `docker exec` was ended, a `| head` -
left every position after that write open, without its stop.

Held here, with the real ``main()``, parser, dispatch, handler and SDK over a
recording RPC, and standard output a REAL pipe whose reader is closed while the
command runs:

* past the confirmation, a closed stream ends nothing: every close is still
  sent, once, on the reducing side and for the size held; the exit status is 1;
* everywhere else a closed stream ends the command as it always did: a read
  (`portfolio`), and `close-all-positions` itself before its confirmation -
  where nothing has been cancelled yet;
* the permission does not outlive the handler: whatever the handler did, the
  next command of the same process ends at a closed stream again;
* a liquidation that met a closed stream ENDS the process once its last close
  and its closing report are done - as the failed write always did, only later:
  a REPL session does not go on to its next command with nobody able to see
  what it does (the console stays quiet and stdout points at devnull, so no
  later write could end it).
"""
from __future__ import annotations

import contextlib
import io
import logging
import os
import shlex
import sys
from unittest import mock

import pytest

import agent_surface_harness as harness
import trader.mmr_cli as cli
from agent_surface_harness import (PARSER, AccountRpc, Holding, Resting, ScriptedStdin, SentOrder,  # noqa: F401
                                   no_role_from_the_shell, nothing_leaves_the_process, sdk_over)
from trader.common.reactivex import SuccessFail

BOOK = [
    Holding('F', 9599491, 100.0, price=11.2, daily_pnl=14.0),
    Holding('BHP', 4036812, -34.0, currency='AUD', exchange='ASX', primary='ASX', price=41.6, daily_pnl=-3.0),
    Holding('WDS', 122614856, 0.0, currency='AUD', exchange='ASX', primary='ASX', price=24.1),   # flat
    Holding('GOOGL', 208813719, 7.5, price=171.3, daily_pnl=2.0),
]
CLOSES = [SentOrder(9599491, 'F', 'SELL', 100.0, True, None),
          SentOrder(4036812, 'BHP', 'BUY', 34.0, True, None),
          SentOrder(208813719, 'GOOGL', 'SELL', 7.5, True, None)]
STOPS = [Resting(501, 9599491, 'F', 'SELL'), Resting(502, 4036812, 'BHP', 'BUY', quantity=34.0)]


def every_close_once(rpc) -> bool:
    """One order per non-zero position - its own conId, the reducing side, the size
    held, at market - and no other order."""
    return set(rpc.orders) == set(CLOSES) and len(rpc.orders) == len(CLOSES)


class Pipe:
    """A real pipe for the command to write into. The test closes the reader when
    it says; what was written before that can be read."""

    def __init__(self):
        self.read_fd, write_fd = os.pipe()
        self.writer = os.fdopen(write_fd, 'w')
        self.reader_open = True

    def close_reader(self) -> None:
        if self.reader_open:
            os.close(self.read_fd)
            self.reader_open = False

    def done(self) -> None:
        self.close_reader()
        with contextlib.suppress(OSError):
            self.writer.close()


@pytest.fixture
def pipe():
    it = Pipe()
    yield it
    it.done()


def run_into(argv, sdk, *, stdout=None, stderr=None) -> int:
    """`mmr <argv>` through the real ``main()`` with ``sdk`` where it would construct
    ``MMR()`` - as the harness's ``run_mmr`` does, but with the streams the test
    hands it. The exit status."""
    variables = {'MMR_NO_CONTAINER_PROXY': '1', 'COLUMNS': '400'}
    with harness._MAIN, contextlib.ExitStack() as stack:
        attempts = stack.enter_context(harness.sealed())
        stack.enter_context(mock.patch.dict(os.environ, variables))
        stack.enter_context(mock.patch.object(cli, '_maybe_proxy_to_container', harness._stays_in_this_process))
        stack.enter_context(harness._a_configuration_of_its_own())
        stack.enter_context(mock.patch.object(sys, 'argv', ['mmr', *argv]))
        stack.enter_context(mock.patch.object(sys, 'stdin', ScriptedStdin('')))
        stack.enter_context(mock.patch.object(cli, 'MMR', harness._SdkFactory(sdk)))
        stack.enter_context(mock.patch.object(cli, 'build_parser', lambda: PARSER))
        stack.enter_context(mock.patch.object(cli, '_exit_code', 0))
        stack.enter_context(mock.patch.object(cli, '_json_mode', False))
        stack.enter_context(mock.patch.object(cli, '_interactive', False))
        stack.enter_context(mock.patch.object(logging, 'disable', lambda *a, **k: None))
        # A console that met a closed stream stays quiet: put it back for the next test.
        stack.enter_context(mock.patch.object(cli.console, 'quiet', False))
        stack.enter_context(mock.patch.object(sys, 'stdout', stdout if stdout is not None else io.StringIO()))
        stack.enter_context(mock.patch.object(sys, 'stderr', stderr if stderr is not None else io.StringIO()))
        try:
            cli.main()
            code = 0
        except SystemExit as ex:
            code = ex.code if isinstance(ex.code, int) else (0 if ex.code is None else 1)
        assert not attempts
    return code


def session_into(lines, sdk, *, stdout) -> tuple:
    """A REPL session: what ``repl()`` does with each line it reads - parse it,
    ``dispatch`` it, go on while that answers True - in ONE process, on ONE
    standard output, with NOTHING put back between two commands (the console's
    ``quiet`` least of all: ``run_into`` resets it for the next test, a session
    does not). (what ended the session - a SystemExit's code, or None when the
    lines ran out - , the commands that were dispatched)."""
    ended_by, dispatched = None, []
    with harness._MAIN, contextlib.ExitStack() as stack:
        attempts = stack.enter_context(harness.sealed())
        stack.enter_context(mock.patch.dict(os.environ, {'MMR_NO_CONTAINER_PROXY': '1', 'COLUMNS': '400'}))
        stack.enter_context(harness._a_configuration_of_its_own())
        stack.enter_context(mock.patch.object(sys, 'stdin', ScriptedStdin('')))
        stack.enter_context(mock.patch.object(cli, '_exit_code', 0))
        stack.enter_context(mock.patch.object(cli, '_json_mode', False))
        stack.enter_context(mock.patch.object(cli, '_interactive', False))
        stack.enter_context(mock.patch.object(cli.console, 'quiet', False))     # put back AFTER the session
        stack.enter_context(mock.patch.object(sys, 'stdout', stdout))
        stack.enter_context(mock.patch.object(sys, 'stderr', io.StringIO()))
        try:
            for line in lines:
                args = PARSER.parse_args(shlex.split(line))
                dispatched.append(line)
                if not cli.dispatch(sdk, args):
                    break
        except SystemExit as ex:
            ended_by = ex.code
        assert not attempts
    return ended_by, dispatched


def _account(pipe: Pipe, *, reader_goes='at the cancel-all', **more) -> AccountRpc:
    """The account of BOOK with two stops working. The reader of ``pipe`` goes away
    at the moment named: while the positions are read (before anything is asked),
    or while the cancel-all is carried out (after the confirmation)."""
    rpc = AccountRpc(BOOK, working=STOPS, **more)
    if reader_goes == 'at the cancel-all':
        cancel = rpc.answers['cancel_all']

        def cancel_all():
            pipe.close_reader()
            return cancel()
        rpc.answers['cancel_all'] = cancel_all
    elif reader_goes == 'at the positions read':
        read = rpc.answers['get_portfolio_summary']

        def summaries():
            pipe.close_reader()
            return read()
        rpc.answers['get_portfolio_summary'] = summaries
    return rpc


# --------------------------------------------------------------------------- past the confirmation

def test_the_control_with_a_reader_every_close_is_sent_and_the_status_is_0(pipe):
    rpc = _account(pipe, reader_goes='never')
    assert run_into(['close-all-positions', '--yes'], sdk_over(rpc), stdout=pipe.writer) == 0
    assert every_close_once(rpc) and len(rpc.made('cancel_all')) == 1
    pipe.writer.flush()
    assert os.read(pipe.read_fd, 65536).decode().count(': submitted') == 3


def test_a_reader_that_goes_away_after_the_cancel_all_does_not_end_the_closes(pipe):
    """The pin. The stops are cancelled, the reader is gone, and the first line the
    command then prints cannot be written. Before the change the command ended
    there with all three positions open; now each close is sent, once, and the
    status says that something was not right."""
    rpc = _account(pipe)
    code = run_into(['close-all-positions', '--yes'], sdk_over(rpc), stdout=pipe.writer)
    assert every_close_once(rpc)
    assert rpc.working == [] and len(rpc.made('cancel_all')) == 1
    assert rpc.names.index('cancel_all') < rpc.names.index('place_order_simple')
    assert code == 1


def test_a_refused_close_is_still_one_attempt_and_the_rest_go_out(pipe):
    """With nobody reading, a refusal in the middle changes nothing about the
    others: three attempts, the refused one among them, none repeated."""
    rpc = _account(pipe, refuses={4036812})
    code = run_into(['close-all-positions', '--yes'], sdk_over(rpc), stdout=pipe.writer)
    assert every_close_once(rpc) and list(rpc.refusals) == [4036812]
    assert code == 1


def test_json_mode_with_the_human_stream_closed_sends_every_close(pipe):
    """--json: the lines for people go to stderr. That stream closed after the
    cancel-all ends nothing either."""
    rpc = _account(pipe)
    code = run_into(['--json', 'close-all-positions', '--yes'], sdk_over(rpc), stderr=pipe.writer)
    assert every_close_once(rpc) and code == 1


def test_json_mode_with_the_document_stream_closed_ends_in_status_1_and_no_exception(pipe):
    """--json: the one document on stdout (printed when a close was not confirmed)
    is a plain ``print``. Written to a closed pipe it raised BrokenPipeError out
    of the handler; it is now met where it is written, after the last close."""
    rpc = _account(pipe, refuses={4036812})
    code = run_into(['--json', 'close-all-positions', '--yes'], sdk_over(rpc), stdout=pipe.writer)
    assert every_close_once(rpc) and code == 1


def test_after_a_cancel_all_that_raised_the_closes_and_the_read_of_what_is_left_still_happen(pipe):
    """D77's path (the cancel-all raised) with the reader gone at the same moment:
    every close, then the one read of the orders left working, status 1."""
    rpc = AccountRpc(BOOK, working=STOPS)

    def cancel_all():
        pipe.close_reader()
        raise TimeoutError('RPC cancel_all timed out after 30s')
    rpc.answers['cancel_all'] = cancel_all
    code = run_into(['close-all-positions', '--yes'], sdk_over(rpc), stdout=pipe.writer)
    assert every_close_once(rpc) and len(rpc.made('get_trades')) == 1 and code == 1


# --------------------------------------------------------------------------- everywhere else: as it always was

def test_a_read_command_still_ends_at_a_closed_stream(pipe):
    """`portfolio` with the reader gone: the command ends at the write, status 1 -
    Rich's own answer to a broken pipe, unchanged."""
    rpc = _account(pipe, reader_goes='at the positions read')
    assert run_into(['portfolio'], sdk_over(rpc), stdout=pipe.writer) == 1
    assert cli.console.quiet is False                    # the runner put it back; the command had set it
    assert rpc.orders == [] and rpc.made('cancel_all') == []


def test_the_method_itself_ends_the_command_outside_the_liquidation():
    """The same statement at the method: outside the liquidation it raises
    SystemExit(1) and sets the exit status, as Rich's does."""
    out = io.StringIO()
    with mock.patch.object(cli, '_exit_code', 0), mock.patch.object(cli.console, 'quiet', False), \
            mock.patch.object(cli.Console, 'on_broken_pipe', side_effect=SystemExit(1)) as richs_own:
        assert cli._finish_despite_closed_output is False
        with pytest.raises(SystemExit) as ended, contextlib.redirect_stdout(out):
            cli.console.on_broken_pipe()
        assert ended.value.code == 1 and cli._exit_code == 1 and richs_own.call_count == 1


def test_before_the_confirmation_a_closed_stream_ends_the_liquidation_with_nothing_cancelled(pipe):
    """`close-all-positions --yes` whose reader is gone before the list of positions
    is printed: it ends there, as it always did. Nothing has been cancelled at
    that point, so nothing is left unprotected by ending."""
    rpc = _account(pipe, reader_goes='at the positions read')
    assert run_into(['close-all-positions', '--yes'], sdk_over(rpc), stdout=pipe.writer) == 1
    assert rpc.orders == [] and rpc.made('cancel_all') == [] and rpc.working == STOPS


def test_a_dry_run_ends_at_a_closed_stream_and_touches_nothing(pipe):
    rpc = _account(pipe, reader_goes='at the positions read')
    assert run_into(['close-all-positions', '--dry-run'], sdk_over(rpc), stdout=pipe.writer) == 1
    assert rpc.orders == [] and rpc.made('cancel_all') == []


# --------------------------------------------------------------------------- the permission ends with the handler

def test_the_permission_is_not_there_before_the_command_and_not_after_it(pipe):
    rpc = _account(pipe)
    seen = []
    cancel = rpc.answers['cancel_all']

    def cancel_all():
        seen.append(cli._finish_despite_closed_output)
        return cancel()
    rpc.answers['cancel_all'] = cancel_all
    assert cli._finish_despite_closed_output is False
    run_into(['close-all-positions', '--yes'], sdk_over(rpc), stdout=pipe.writer)
    assert seen == [True]                                 # set once the confirmation is in hand
    assert cli._finish_despite_closed_output is False


@pytest.mark.parametrize('ending', ['declined: not confirmed', 'a dry run', 'the positions read raised',
                                    'a close raised something no handler holds'])
def test_however_the_handler_ends_the_permission_is_gone(pipe, ending):
    rpc = _account(pipe, reader_goes='never')
    argv = ['close-all-positions', '--yes']
    if ending == 'declined: not confirmed':
        argv = ['close-all-positions']                   # a pipe on stdin and no --yes: refused
    elif ending == 'a dry run':
        argv = ['close-all-positions', '--dry-run']
    elif ending == 'the positions read raised':
        rpc.answers['get_portfolio_summary'] = mock.Mock(side_effect=TimeoutError('no answer'))
    else:
        rpc.answers['place_order_simple'] = mock.Mock(side_effect=KeyboardInterrupt())
    with contextlib.suppress(KeyboardInterrupt, TimeoutError):
        run_into(argv, sdk_over(rpc), stdout=pipe.writer)
    assert cli._finish_despite_closed_output is False


def test_the_next_command_of_the_same_process_ends_at_a_closed_stream_again(pipe):
    """A REPL session: a liquidation whose reader went away, then a read with a
    reader that goes away. The read ends at its write - the permission the
    liquidation had was the liquidation's."""
    rpc = _account(pipe)
    sdk = sdk_over(rpc)
    assert run_into(['close-all-positions', '--yes'], sdk, stdout=pipe.writer) == 1
    assert every_close_once(rpc)
    second = Pipe()
    try:
        reads_before = len(rpc.made('get_portfolio_summary'))
        second.close_reader()
        with mock.patch.object(cli.Console, 'on_broken_pipe', side_effect=SystemExit(1)) as richs_own:
            assert run_into(['portfolio'], sdk, stdout=second.writer) == 1
        assert richs_own.call_count == 1                 # ended by Rich's own method, at the write
        assert len(rpc.made('get_portfolio_summary')) == reads_before + 1
    finally:
        second.done()


# --------------------------------------------------------------------------- the process ends after the last close

NEXT_COMMANDS = ['buy F --market --quantity 10', 'cancel-all', 'close-all-positions --yes', 'portfolio']


@pytest.mark.parametrize('then', NEXT_COMMANDS)
def test_a_session_whose_liquidation_met_a_closed_stream_ends_before_its_next_command(pipe, then):
    """The pin. One process, one standard output, nothing reset in between: a
    liquidation whose reader goes away at the cancel-all, then another command.
    Before the unit the session ended at the liquidation's failed write. With
    the liquidation finishing its closes and the session going on, the console
    was quiet and stdout pointed at devnull - no later write could fail - and
    the next command was carried out unseen: `buy F` placed an OPENING order,
    `cancel-all` cancelled, a second liquidation sent two more closes. Now the
    session ends once the liquidation has sent its last close, and the next
    command makes no request at all."""
    rpc = _account(pipe)
    ended_by, dispatched = session_into(['close-all-positions --yes', then], sdk_over(rpc), stdout=pipe.writer)
    assert every_close_once(rpc) and len(rpc.made('cancel_all')) == 1       # the liquidation, whole
    assert ended_by == 1 and dispatched == ['close-all-positions --yes']
    # Request for request what the liquidation makes by itself: nothing was added by `then`.
    alone_pipe = Pipe()
    try:
        alone = _account(alone_pipe)
        session_into(['close-all-positions --yes'], sdk_over(alone), stdout=alone_pipe.writer)
    finally:
        alone_pipe.done()
    assert rpc.names == alone.names and rpc.names.count('place_order_simple') == 3
    assert rpc.names.count('get_portfolio_summary') == 1 and rpc.names.count('cancel_all') == 1


def test_a_session_whose_liquidation_was_read_to_its_end_goes_on(pipe):
    """The control: with somebody reading, the liquidation ends nothing and the
    next command of the session is carried out."""
    rpc = _account(pipe, reader_goes='never')
    ended_by, dispatched = session_into(['close-all-positions --yes', 'cancel-all'], sdk_over(rpc),
                                        stdout=pipe.writer)
    assert ended_by is None and len(dispatched) == 2
    assert every_close_once(rpc) and len(rpc.made('cancel_all')) == 2


def test_the_process_is_ended_only_after_the_closing_report_and_the_last_read(pipe):
    """It ends where the handler ends and no earlier: after a cancel-all that
    raised, the closes AND the one read of the orders left working are done
    before the SystemExit."""
    rpc = AccountRpc(BOOK, working=STOPS)

    def cancel_all():
        pipe.close_reader()
        raise TimeoutError('RPC cancel_all timed out after 30s')
    rpc.answers['cancel_all'] = cancel_all
    ended_by, _ = session_into(['close-all-positions --yes', 'portfolio'], sdk_over(rpc), stdout=pipe.writer)
    assert ended_by == 1 and every_close_once(rpc)
    assert rpc.names[-1] == 'get_trades' and len(rpc.made('get_portfolio_summary')) == 1


def test_an_exception_of_the_handler_is_not_replaced_by_the_ending(pipe):
    """A closed stream was met and then a close raised something no handler
    holds: that goes out as it is, and the mark does not stay for the next call."""
    rpc = _account(pipe)
    rpc.answers['place_order_simple'] = mock.Mock(side_effect=KeyboardInterrupt())
    with pytest.raises(KeyboardInterrupt):
        session_into(['close-all-positions --yes'], sdk_over(rpc), stdout=pipe.writer)
    assert cli._closed_output_was_met is False and cli._finish_despite_closed_output is False


def test_a_status_that_cannot_be_written_is_swallowed_only_inside_the_liquidation():
    """The plain print of --json through the helper of that section: OSError is
    met there. Outside the liquidation the helper's console call ends the command."""
    def cannot_write(message, success=True):
        raise BrokenPipeError(32, 'Broken pipe')

    with mock.patch.object(cli, 'print_status', cannot_write), mock.patch.object(cli, '_exit_code', 0), \
            mock.patch.object(cli.console, 'quiet', False), \
            mock.patch.object(cli.Console, 'on_broken_pipe', side_effect=SystemExit(1)), \
            contextlib.redirect_stdout(io.StringIO()):
        with mock.patch.object(cli, '_finish_despite_closed_output', True):
            cli._status_despite_closed_output('3 of 3 NOT confirmed', success=False)
            assert cli._exit_code == 1 and cli.console.quiet is True
        with pytest.raises(SystemExit):
            cli._status_despite_closed_output('3 of 3 NOT confirmed', success=False)


def test_a_closed_cancel_all_answer_is_not_mistaken_for_success():
    """Nothing about what the command concludes changed: the control."""
    rpc = AccountRpc(BOOK, cancel_all=lambda: SuccessFail.fail(error='no connection'))
    out = io.StringIO()
    assert run_into(['close-all-positions', '--yes'], sdk_over(rpc), stdout=out) == 0
    assert 'cancel-all failed: no connection' in ' '.join(out.getvalue().split()) and every_close_once(rpc)
