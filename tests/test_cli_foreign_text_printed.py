"""What the command line prints of text it did not write, command by command (BUG-353).

The scan in tests/test_cli_markup_scan.py holds the rule over the source; this
file holds what the rule is for, through the real ``main()``: a reply, a
broker message or an exception that holds words in square brackets is printed
whole, with the exit status the command already had - not cut, and not
replaced by a MarkupError.

The three kinds of words are those of the registered cases (BUG-126 / 130 /
141): a closing tag, a path in brackets, and a style.
"""
from __future__ import annotations

from types import SimpleNamespace

import pandas as pd
import pytest
from ib_async import Contract

from agent_surface_harness import (AccountRpc, Holding, RecordingSdk, SentOrder,  # noqa: F401 (fixtures)
                                   no_role_from_the_shell, nothing_leaves_the_process, run_mmr, sdk_over)
from trader.common.reactivex import SuccessFail

WORDS = {
    'a closing tag': 'working reductions own all of it [/stop 1090]',
    'a path in brackets': 'could not read [/home/trader/.local/share/mmr/data/mmr.duckdb]',
    'a style': 'reserved by [stop 1090, trail 1091] and [reduce-only]',
}
BOOK = (Holding('F', 9599491, 100.0, primary='NYSE', price=11.37, daily_pnl=5.0),)


def _trade(order_id: int = 1091):
    return SimpleNamespace(order=SimpleNamespace(orderId=order_id), orderStatus=SimpleNamespace(status='Submitted'),
                           log=[])


def _sdk(**answers):
    sdk = sdk_over(AccountRpc(BOOK, **answers))
    sdk._resolve_contract = lambda symbol, sec_type='STK', exchange='', currency='': Contract(
        conId=9599491, symbol=str(symbol), secType=sec_type, exchange=exchange or 'SMART', primaryExchange='NYSE',
        currency=currency or 'USD')
    return sdk


# --------------------------------------------------------------------------- protect

@pytest.mark.parametrize('said', WORDS)
def test_protect_prints_the_reason_its_placement_failed_whole(said):
    sdk = _sdk(place_standalone_order=lambda **order: SuccessFail.fail(error=f'DEFERRED: {WORDS[said]}'))
    result = run_mmr(['protect', 'F', '--stop', '10.4'], sdk)
    assert f'Failed to place protective order: DEFERRED: {WORDS[said]}' in result.flat
    assert 'MarkupError' not in result.text and result.returncode == 1


@pytest.mark.parametrize('said', WORDS)
def test_protect_prints_the_exits_it_replaced_whole(said):
    def place(**order):
        answer = SuccessFail.success(obj=_trade())
        answer.warnings = [f'cancelled working STP SELL 100 at 10.2 (order 1090): {WORDS[said]}']
        return answer

    result = run_mmr(['protect', 'F', '--stop', '10.4'], _sdk(place_standalone_order=place))
    assert 'Protective SELL STP placed: stop @ 10.4 for 100 F (GTC) — order 1091, Submitted' in result.flat
    assert f'! cancelled working STP SELL 100 at 10.2 (order 1090): {WORDS[said]}' in result.flat
    assert result.returncode == 0


# --------------------------------------------------------------------------- close

@pytest.mark.parametrize('said', WORDS)
def test_a_submitted_close_prints_the_exits_it_replaced_whole(said):
    """Through the real SDK: the server's answer names the working exit it cancelled."""
    def place(**order):
        answer = SuccessFail.success(obj=_trade())
        answer.warnings = [f'cancelled working STP SELL 100 at 10.2 (order 1090): {WORDS[said]}']
        return answer

    result = run_mmr(['close', 'F', '--yes'], _sdk(place_order_simple=place))
    assert 'Close F 100: submitted — order 1091, Submitted' in result.flat
    assert f'! cancelled working STP SELL 100 at 10.2 (order 1090): {WORDS[said]}' in result.flat
    assert 'MarkupError' not in result.text and result.returncode == 0


@pytest.mark.parametrize('said', WORDS)
def test_a_submitted_close_prints_its_note_whole(said):
    """A note is the SDK's own line about the order (held until the open, ...): here
    the SDK is the stand-in, so that the note can hold any words."""
    answer = SuccessFail.success(obj=_trade())
    answer.notes = [f'held by IB: {WORDS[said]}']
    sdk = RecordingSdk(portfolio=lambda: pd.DataFrame([{'symbol': 'F', 'conId': 9599491, 'position': 100.0}]),
                       close_position=lambda *args, **kwargs: answer)
    result = run_mmr(['close', 'F', '--yes'], sdk)
    assert 'Close F 100: submitted — order 1091, Submitted' in result.flat
    assert f'note: held by IB: {WORDS[said]}' in result.flat
    assert [call.kwargs['quantity'] for call in sdk.made('close_position')] == [100.0]
    assert 'MarkupError' not in result.text and result.returncode == 0


@pytest.mark.parametrize('said', WORDS)
def test_a_close_handed_to_a_strategy_prints_the_executors_words_whole(said):
    """The holding is a strategy's: its executor answers DEFERRED with a detail."""
    held = [{'strategy': 'orb_f', 'conid': 9599491, 'quantity': 100.0, 'protective_order_id': 1090}]
    report = {'strategy': 'orb_f', 'status': 'DEFERRED', 'quantity': 100.0, 'detail': WORDS[said]}
    sdk = _sdk(list_strategy_holdings=lambda conid=None: list(held),
               close_strategy_holding=lambda strategy, conid, reason: SuccessFail.success(obj=report))
    result = run_mmr(['close', 'F', '--yes'], sdk)
    assert f'NOT sent yet - {WORDS[said]}' in result.flat, result.text
    assert 'MarkupError' not in result.text


# --------------------------------------------------------------------------- tables

@pytest.mark.parametrize('said', WORDS)
def test_strategies_intents_shows_an_intents_text_whole(said):
    rows = [{'intent_id': 'i-1', 'strategy': 'orb_f', 'conid': 9599491, 'state': 'DEFERRED',
             'last_error': WORDS[said], 'order_ids': [None]}]
    result = run_mmr(['strategies', 'intents'], RecordingSdk(list_execution_intents=lambda *a, **k: rows))
    assert WORDS[said] in result.flat, result.text
    assert '[null]' in result.flat or 'None' in result.flat
    assert result.returncode == 0


@pytest.mark.parametrize('said', WORDS)
def test_the_table_helpers_draw_a_text_value_as_text(said, capsys, monkeypatch):
    from trader import mmr_cli

    monkeypatch.setenv('COLUMNS', '300')
    monkeypatch.setattr(mmr_cli, '_json_mode', False)
    mmr_cli.print_dict({'reason [x]': WORDS[said]}, title='t')
    mmr_cli.print_list([WORDS[said], 'tech [video]'], title='t')
    mmr_cli.print_df(pd.DataFrame([{'symbol': 'BRK [b]', 'why': WORDS[said], 'qty': 2.5}]), title='t')
    drawn = ' '.join(capsys.readouterr().out.split())
    assert drawn.count(WORDS[said]) == 3
    assert 'reason [x]' in drawn and 'tech [video]' in drawn and 'BRK [b]' in drawn and '2.50' in drawn


def test_the_table_helpers_still_colour_what_a_caller_marks_as_markup(capsys, monkeypatch):
    """`mmr status` hands its P&L rows over as markup on purpose: they are drawn
    coloured, not as the tags' text - and a plain value beside them is text."""
    from trader import mmr_cli

    monkeypatch.setenv('COLUMNS', '300')
    monkeypatch.setattr(mmr_cli, '_json_mode', False)
    rows = mmr_cli._status_pnl_display({'daily': 12.5, 'unrealized': -3.0, 'realized': None, 'total': 9.5,
                                        'currency': 'USD'})
    mmr_cli.print_dict({'account': 'DU [x]', **rows}, title='Status')
    drawn = ' '.join(capsys.readouterr().out.split())
    assert '+$12.50 USD' in drawn and '-$3.00 USD' in drawn and 'DU [x]' in drawn
    assert '[green]' not in drawn and '[/green]' not in drawn and '[dim]' not in drawn


def test_status_still_shows_its_pnl_rows_coloured_and_not_as_tags():
    status = {'connected': True, 'account': 'DU1234567', 'positions': 2,
              'pnl': {'daily': 12.5, 'unrealized': -3.0, 'realized': 0.0, 'total': 9.5, 'currency': 'USD'}}
    result = run_mmr(['status'], RecordingSdk(status=lambda: status))
    assert '+$12.50 USD' in result.flat and '-$3.00 USD' in result.flat
    assert '[green]' not in result.text and '[/red]' not in result.text


def test_status_tells_the_day_of_the_account_from_the_day_of_what_is_held():
    """After a stopped-out trade the only figure read "RealizedPnL +$0.00 USD" (2026-12-28)."""
    status = {'connected': True, 'account': 'DU1234567', 'positions': 2, 'account_values': {'NetLiquidation': {'value': 90_000.0, 'currency': 'CAD'}},
              'account_day': {'judged': -265.44, 'ibkr': -149.0, 'realized': -78.92, 'unrealized': None},
              'pnl': {'daily': -50.43, 'unrealized': -128.64, 'realized': 0.0, 'total': -128.64, 'currency': 'USD'}}
    said = ' '.join(run_mmr(['status'], RecordingSdk(status=lambda: status)).flat.replace('│', ' ').split())
    for row in ('DailyPnL (account) -$149.00 CAD', 'RealizedPnL (account) -$78.92 CAD', 'counts as daily loss -$265.44 CAD', 'DailyPnL (held) -$50.43 USD', 'RealizedPnL (held) +$0.00 USD'):
        assert row in said
    status.pop('account_day')
    assert '(account)' not in run_mmr(['status'], RecordingSdk(status=lambda: status)).flat


@pytest.mark.parametrize('said', WORDS)
def test_status_prints_the_lines_composed_for_it_with_the_services_words_whole(said):
    """The two lines `mmr status` prints as they were composed for it (the scan
    lists their composers as writing MMR's own markup): why the execution
    journal is not healthy, and what stands in the way of the gateway recovery.
    Both carry trader_service's words under a coloured heading."""
    status = {'connected': True, 'account': 'DU1234567', 'positions': 2,
              'gateway_recovery': {'statement': f'refused: {WORDS[said]}'}}
    journal = {'healthy': False, 'error': f'one order is stored as two rows: {WORDS[said]}'}
    result = run_mmr(['status'], RecordingSdk(status=lambda: status,
                                               link_status=lambda: {'execution_journal': journal}))
    assert f'Execution journal: not healthy: one order is stored as two rows: {WORDS[said]}' in result.flat
    assert (f'Gateway recovery: the statement for the gateway watchdog is not being written '
            f'(refused: {WORDS[said]})') in result.flat
    assert 'MarkupError' not in result.text and '[bold red]' not in result.text
    assert result.returncode == 1       # a red line is a failure the command reports, as it was


# --------------------------------------------------------------------------- the dispatcher

@pytest.mark.parametrize('said', WORDS)
def test_the_upstream_warning_is_printed_whole_and_the_command_is_still_not_run(said):
    """The warning is printed before the command, outside the dispatcher's guard:
    read as markup it raised out of the command (and ended an interactive session)."""
    sdk = RecordingSdk(check_ib_upstream=lambda: f'IB said: {WORDS[said]}')
    result = run_mmr(['orders'], sdk)
    assert 'IB Gateway is not connected to IBKR servers' in result.flat
    assert f'IB said: {WORDS[said]}' in result.flat
    assert [call.name for call in sdk.acted] == []


@pytest.mark.parametrize('said', WORDS)
def test_an_exception_out_of_a_handler_is_reported_in_its_own_words(said):
    """The dispatcher's last resort: the type and the text, whole, exit status 1."""
    def portfolio():
        raise RuntimeError(WORDS[said])

    result = run_mmr(['portfolio'], RecordingSdk(portfolio=portfolio))
    assert f'RuntimeError: {WORDS[said]}' in result.flat and result.returncode == 1


# --------------------------------------------------------------------------- the interactive prompt

class _ReplSdk:
    """The SDK object of an interactive session whose link check answers from a script."""

    def __init__(self, *upstream):
        self.upstream = list(upstream)
        self.asked = 0
        self._position_map: dict = {}

    def trading_mode(self, timeout: float = 2.0):
        return 'paper'

    def link_status(self, timeout: float = 2.0):
        return {'ib_connected': True, 'ib_upstream_connected': True, 'ib_answering': True, 'ib_farms_down': []}

    def check_ib_upstream(self):
        self.asked += 1
        answer = self.upstream[min(self.asked, len(self.upstream)) - 1]
        if isinstance(answer, Exception):
            raise answer
        return answer


def test_the_interactive_session_goes_on_after_a_warning_the_console_read_as_a_tag(tmp_path, monkeypatch, capsys):
    """`orders`, twice, with IB's words holding "[/x]": the warning is shown both
    times and the session ends at Ctrl-D, not at the first command."""
    from test_repl_mode_prompt import CTRL_D, _run_repl

    sdk = _ReplSdk('IB said [/x] and no more')
    out = _run_repl(sdk, 'orders\rorders\r' + CTRL_D, tmp_path, monkeypatch) + capsys.readouterr().out
    assert out.count('IB said [/x] and no more') == 2 and sdk.asked == 2
    assert 'Goodbye.' in out


def test_the_interactive_session_reports_a_command_that_raised_and_runs_the_next_one(tmp_path, monkeypatch, capsys):
    """A command that raises outside the dispatcher's own guard (here: the link
    check itself fails, in words with a closing tag) is reported, and the next
    command typed is run - the session used to end there."""
    from test_repl_mode_prompt import CTRL_D, _run_repl

    sdk = _ReplSdk(TimeoutError('RPC get_status timed out [/x]'), 'IB said the link is lost')
    out = _run_repl(sdk, 'orders\rorders\r' + CTRL_D, tmp_path, monkeypatch) + capsys.readouterr().out
    assert 'TimeoutError: RPC get_status timed out [/x]' in ' '.join(out.split())
    assert 'IB said the link is lost' in out and sdk.asked == 2
    assert 'Goodbye.' in out
