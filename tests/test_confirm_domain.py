"""``_confirm``: may a destructive command proceed? The whole domain. (G79, X08-D35)

Three commands stop and ask before they act - `close`, `close-all-positions` and
`resize-positions`. The answer is one small function with a finite domain:

    --yes given                         -> True, and nobody is asked
    --json, or stdin is not a terminal  -> None ("cannot ask"), and nothing is read
    a terminal                          -> True only for a typed `y`; EOF -> None

Before this file the terminal branch and the non-terminal branch had never been
executed separately: every test that reached the refusal had --json AND a
non-terminal stdin at once, and no test supplied a terminal or an answer. So the
typed answer could be inverted (`n` closes, `y` cancels), and a `y` on a pipe
could be read as consent, without a failing test.

The second half drives the three commands through the real ``main()`` with a
scripted terminal: the same five cases, at the level where they matter.
"""
from __future__ import annotations

import contextlib
import io
import itertools
import sys
from unittest import mock

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

import trader.mmr_cli as cli
from agent_surface_harness import (AccountRpc, Holding, RecordingSdk, ScriptedStdin, SentOrder,  # noqa: F401
                                   no_role_from_the_shell, nothing_leaves_the_process, run_mmr, sdk_over)

# What a person can type at the prompt, and whether it is consent. Consent is `y`
# (any case, blanks around it ignored); everything else is not - `yes` included:
# the prompt offers [y/N], and a word that merely begins like consent is not it.
TYPED = {
    'y\n': True, 'Y\n': True, '  y \n': True, '\ty\t\n': True,
    'n\n': False, 'N\n': False, '\n': False, 'no\n': False, 'x\n': False, 'yn\n': False,
    'yes\n': False, 'YES\n': False, ' Yes \n': False, 'ye\n': False, 'yy\n': False, 'y y\n': False, 'y.\n': False,
    '': None,                                    # end of input: nobody answered
}


@pytest.mark.parametrize('assume_yes,json_mode,terminal,typed', list(itertools.product(
    [True, False], [True, False], [True, False], TYPED)),
    ids=lambda value: repr(value) if isinstance(value, str) else str(value))
def test_the_whole_domain(monkeypatch, capsys, assume_yes, json_mode, terminal, typed):
    """Every combination of the four inputs. Besides the answer, WHETHER stdin was
    read: a command that reads a prompt's answer from a pipe hangs an agent, or
    takes whatever is on the pipe for consent."""
    source = ScriptedStdin(typed, tty=terminal)
    monkeypatch.setattr(sys, 'stdin', source)
    monkeypatch.setattr(cli, '_json_mode', json_mode)
    answer = cli._confirm('Close F (100 shares) at market? [y/N] ', assume_yes)
    if assume_yes:
        assert answer is True and source.reads == 0
    elif json_mode or not terminal:
        assert answer is None and source.reads == 0
    else:
        assert answer is TYPED[typed] and source.reads == 1
        assert 'Close F (100 shares) at market? [y/N]' in capsys.readouterr().out     # the question was shown


_a_line = st.one_of(
    st.text(alphabet=st.characters(blacklist_characters='\n\r\x00', blacklist_categories=('Cs',)), max_size=6),
    st.sampled_from(['y', 'Y', ' y', 'y ', '\ty ', 'yes', 'Yes', 'YES', 'ye', 'yy', 'y.', 'yn', 'ok', 'sure', '1',
                     'true', 'n', 'N', 'no', '', ' ', 'да', 'ｙ', 'ý']))


@settings(max_examples=300, deadline=None)
@given(typed=_a_line)
def test_on_a_terminal_consent_is_the_letter_y_and_nothing_else(typed):
    """For EVERY line a person can type at the prompt: True exactly when the line,
    blanks around it ignored, is the single letter y in either case - and False,
    not "cannot ask", for anything else. `yes`, `yy` and a look-alike of the letter
    are not consent to a liquidation."""
    source = ScriptedStdin(typed + '\n', tty=True)
    with mock.patch.object(sys, 'stdin', source), mock.patch.object(cli, '_json_mode', False), \
            contextlib.redirect_stdout(io.StringIO()):
        answer = cli._confirm('Close all 2 positions at market? [y/N] ', False)
    assert answer is (typed.strip() in ('y', 'Y'))
    assert source.reads == 1


# --------------------------------------------------------------------------- the three commands that ask

BOOK = [Holding('F', 9599491, 100.0, primary='NYSE', daily_pnl=5.0),
        Holding('BHP', 4036812, -34.0, currency='AUD', exchange='ASX', primary='ASX', daily_pnl=-5.0)]
PLAN = {'current_total': 2534.0, 'target_total': 2000.0, 'scale_factor': 0.79,
        'adjustments': [{'symbol': 'F', 'conId': 9599491, 'current_qty': 100.0, 'target_qty': 79.0,
                         'delta_qty': -21.0, 'action': 'SELL', 'current_value': 1120.0, 'target_value': 884.8,
                         'associated_orders': []}]}


def _close_all(*argv, **stdin):
    rpc = AccountRpc(BOOK)
    result = run_mmr(['close-all-positions', *argv], sdk_over(rpc), **stdin)
    acted = bool(rpc.made('cancel_all')) and len(rpc.orders) == 2
    assert acted or (rpc.made('cancel_all') == [] and rpc.orders == [])           # all of it or none of it
    return acted, result


def _close(*argv, **stdin):
    rpc = AccountRpc(BOOK)
    result = run_mmr(['close', 'BHP', *argv], sdk_over(rpc), **stdin)
    acted = rpc.orders == [SentOrder(4036812, 'BHP', 'BUY', 34.0, True, None)]
    assert acted or rpc.orders == []
    return acted, result


def _resize(*argv, **stdin):
    sdk = RecordingSdk(compute_resize_plan=lambda max_bound=None, min_bound=None: PLAN,
                       execute_resize_plan=lambda plan: {'successes': ['F'], 'failures': [], 'warnings': []})
    result = run_mmr(['resize-positions', '--max-bound', '2000', *argv], sdk, **stdin)
    return [call.args for call in sdk.made('execute_resize_plan')] == [(PLAN,)], result


COMMANDS = {'close-all-positions': _close_all, 'close': _close, 'resize-positions': _resize}


@pytest.mark.parametrize('command', COMMANDS)
class TestTheCommandsThatAsk:
    def test_a_typed_y_on_a_terminal_proceeds(self, command):
        acted, result = COMMANDS[command](stdin='y\n', tty=True)
        assert acted and result.stdin_reads == 1 and result.returncode == 0

    @pytest.mark.parametrize('typed', ['n\n', '\n', 'no\n', 'yes\n', 'YES\n', 'yy\n'])
    def test_anything_else_on_a_terminal_does_nothing(self, command, typed):
        acted, result = COMMANDS[command](stdin=typed, tty=True)
        assert not acted and 'Cancelled' in result.text and result.returncode == 0

    def test_end_of_input_on_a_terminal_does_nothing_and_says_what_is_missing(self, command):
        acted, result = COMMANDS[command](stdin='', tty=True)
        assert not acted and 'pass --yes' in result.flat and result.returncode == 1

    @pytest.mark.parametrize('piped', ['y\n', ''])
    def test_a_pipe_is_never_asked_whatever_is_on_it(self, command, piped):
        """What a helper, cron or `echo y |` gives the command: no terminal. A `y`
        there is not an answer to a question nobody saw."""
        acted, result = COMMANDS[command](stdin=piped, tty=False)
        assert not acted and result.stdin_reads == 0
        assert 'confirmation required' in result.flat and 'pass --yes' in result.flat and result.returncode == 1

    def test_yes_proceeds_without_asking_anyone(self, command):
        for terminal in (False, True):
            acted, result = COMMANDS[command]('--yes', stdin='n\n', tty=terminal)
            assert acted and result.stdin_reads == 0 and result.returncode == 0

    def test_json_mode_never_asks_even_on_a_terminal(self, command):
        rpc = AccountRpc(BOOK)
        sdk = sdk_over(rpc) if command != 'resize-positions' else RecordingSdk(
            compute_resize_plan=lambda max_bound=None, min_bound=None: PLAN)
        argv = {'close-all-positions': ['close-all-positions'], 'close': ['close', 'BHP'],
                'resize-positions': ['resize-positions', '--max-bound', '2000']}[command]
        result = run_mmr(['--json', *argv], sdk, stdin='y\n', tty=True)
        assert result.stdin_reads == 0 and result.returncode == 1
        assert rpc.orders == [] and rpc.made('cancel_all') == []
        if command == 'resize-positions':
            assert sdk.made('execute_resize_plan') == []


def test_the_question_names_what_will_happen():
    """Consent is to something: the prompt states the instrument and the size (or
    the number of positions, and that the working orders go first)."""
    _, one = _close(stdin='n\n', tty=True)
    assert 'Close BHP (34 shares) at market? [y/N]' in one.flat
    _, everything = _close_all(stdin='n\n', tty=True)
    assert 'Close all 2 positions at market? (will cancel all open orders first) [y/N]' in everything.flat
