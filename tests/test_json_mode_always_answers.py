"""`mmr --json <command>` answers with a document also when its handler only
spoke to the console.

Found on the paper stack on 2026-12-21, by sending 45 deliberately wrong
commands: `mmr --json options chain NOPE` and `mmr --json universe remove nope
BHP` printed NOTHING on standard output and exited 0. A caller that parses the
reply - every skill helper, every script - had nothing to parse and no failure
to see.

The cause is a pattern, not two handlers. In --json mode the console writes to
standard error, and many handlers report "nothing found", or a failure, as a
console line and return: a red line sets the exit status (the console's own
rule) and leaves standard output empty; a yellow or dim one leaves both as
they were.

``main()`` now owes the document: a --json command that ends having written
nothing to standard output, and that said something on the console, is
answered ``{"success": <exit status is 0>, "message": <what it said>}``. A
command that wrote anything of its own is left exactly as it was. The two
handlers as found are also failures in their own right now.
"""
from __future__ import annotations

import json

import pandas as pd
import pytest

from agent_surface_harness import (RecordingSdk, no_role_from_the_shell,  # noqa: F401 (fixture)
                                   run_mmr)
from agent_surface_harness import nothing_leaves_the_process  # noqa: F401 (fixture: a test starts no process)
from trader import mmr_cli


def _one_document(result) -> dict:
    """Standard output is exactly one JSON document."""
    return json.loads(result.stdout)


# --------------------------------------------------------------------------- as found

def test_options_chain_with_no_data_is_one_failure_document():
    sdk = RecordingSdk(options_chain=pd.DataFrame(), options_expirations=[])

    result = run_mmr(['--json', 'options', 'chain', 'NOPE'], sdk)

    assert _one_document(result) == {'success': False, 'message': 'No chain data for NOPE'}
    assert result.returncode == 1


def test_options_expirations_with_none_is_one_failure_document():
    result = run_mmr(['--json', 'options', 'expirations', 'NOPE'], RecordingSdk(options_expirations=[]))

    assert _one_document(result) == {'success': False, 'message': 'No expiration dates found for NOPE'}
    assert result.returncode == 1


def test_for_people_the_same_command_says_it_and_fails():
    result = run_mmr(['options', 'chain', 'NOPE'], RecordingSdk(options_chain=pd.DataFrame(), options_expirations=[]))

    assert 'No chain data for NOPE' in result.flat and result.returncode == 1


# --------------------------------------------------------------------------- the rule

def _handler_that_only_speaks_to_the_console(markup: str):
    def handler(mmr, args):
        mmr_cli.console.print(markup)
    return handler


@pytest.mark.parametrize('markup, success, code', [
    ('[red]massive_api_key not configured in trader.yaml[/red]', False, 1),
    ('[yellow]Nothing to do for that[/yellow]', True, 0),
    ('[dim]No rows[/dim]', True, 0),
], ids=['a red line: a failure', 'a yellow line', 'a dim line'])
def test_a_command_that_only_spoke_to_the_console_is_answered_with_its_words(monkeypatch, markup, success, code):
    monkeypatch.setattr(mmr_cli, '_handle_options', _handler_that_only_speaks_to_the_console(markup))

    result = run_mmr(['--json', 'options', 'chain', 'AAPL'], RecordingSdk())

    document = _one_document(result)
    assert document['success'] is success and result.returncode == code
    assert document['message'] == mmr_cli._markup_as_text(markup) and '[' not in document['message']


def test_several_console_lines_are_one_document_in_the_order_said(monkeypatch):
    def handler(mmr, args):
        mmr_cli.console.print('[dim]Using expiration: 2027-01-15[/dim]')
        mmr_cli.console.print('[red]Specify --market or --limit[/red]')
    monkeypatch.setattr(mmr_cli, '_handle_options', handler)

    result = run_mmr(['--json', 'options', 'chain', 'AAPL'], RecordingSdk())

    assert _one_document(result) == {'success': False,
                                     'message': 'Using expiration: 2027-01-15\nSpecify --market or --limit'}


def test_a_command_that_wrote_its_own_document_gets_no_second_one(monkeypatch):
    def handler(mmr, args):
        mmr_cli.console.print('[dim]Using expiration: 2027-01-15[/dim]')
        mmr_cli.print_status('done')
    monkeypatch.setattr(mmr_cli, '_handle_options', handler)

    result = run_mmr(['--json', 'options', 'chain', 'AAPL'], RecordingSdk())

    assert _one_document(result) == {'success': True, 'message': 'done'}


def test_a_command_that_said_nothing_prints_nothing(monkeypatch):
    monkeypatch.setattr(mmr_cli, '_handle_options', lambda mmr, args: None)

    result = run_mmr(['--json', 'options', 'chain', 'AAPL'], RecordingSdk())

    assert result.stdout.strip() == '' and result.returncode == 0


def test_without_json_nothing_is_added(monkeypatch):
    monkeypatch.setattr(mmr_cli, '_handle_options',
                        _handler_that_only_speaks_to_the_console('[yellow]Nothing to do for that[/yellow]'))

    result = run_mmr(['options', 'chain', 'AAPL'], RecordingSdk())

    assert result.flat == 'Nothing to do for that' and '{' not in result.text


def test_text_the_console_cannot_read_as_markup_is_still_said(monkeypatch):
    assert mmr_cli._markup_as_text('[/red] left [bold') == '[/red] left [bold'
    assert mmr_cli._markup_as_text('[red]two\n  lines[/red]') == 'two lines'


def test_what_one_command_said_is_not_carried_into_the_next(monkeypatch):
    monkeypatch.setattr(mmr_cli, '_handle_options',
                        _handler_that_only_speaks_to_the_console('[yellow]first[/yellow]'))
    run_mmr(['--json', 'options', 'chain', 'AAPL'], RecordingSdk())
    monkeypatch.setattr(mmr_cli, '_handle_options',
                        _handler_that_only_speaks_to_the_console('[yellow]second[/yellow]'))

    result = run_mmr(['--json', 'options', 'chain', 'AAPL'], RecordingSdk())

    assert _one_document(result)['message'] == 'second'


# --------------------------------------------------------------------------- a command that streams

def test_what_the_console_said_is_kept_only_up_to_a_bound(monkeypatch):
    """`--json listen` speaks to the console for as long as it runs: what is
    kept for the owed document is the last lines, not all of them."""
    def chatter(mmr, args):
        for n in range(mmr_cli._CONSOLE_SAID_KEPT + 50):
            mmr_cli.console.print(f'[dim]line {n}[/dim]')
    monkeypatch.setattr(mmr_cli, '_handle_options', chatter)

    result = run_mmr(['--json', 'options', 'chain', 'AAPL'], RecordingSdk())

    lines = _one_document(result)['message'].split('\n')
    assert len(lines) == mmr_cli._CONSOLE_SAID_KEPT
    assert lines[-1] == f'line {mmr_cli._CONSOLE_SAID_KEPT + 49}' and lines[0] == 'line 50'


class _Tick:
    def __init__(self, **fields):
        self.__dict__.update(fields)


class _Subscription:
    """Hands the handler its ticks, then ends."""

    def __init__(self, on_tick, ticks):
        for tick in ticks:
            on_tick(tick)

    def is_active(self):
        return False

    def stop(self):
        pass


def _listening(ticks):
    from ib_async import Contract
    contract = Contract(conId=34805876, symbol='FMG', secType='STK', exchange='ASX', currency='AUD')
    made = [_Tick(contract=contract, **tick) for tick in ticks]
    return RecordingSdk(subscribe_ticks=lambda symbol, on_tick, **kwargs: _Subscription(on_tick, made))


def test_json_listen_prints_one_object_per_tick():
    """It printed its text lines to standard error and nothing to standard
    output (found 2026-12-21)."""
    import datetime as dt
    received = dt.datetime(2026, 12, 21, 4, 37, 2, tzinfo=dt.timezone.utc)
    sdk = _listening([dict(bid=13.66, ask=13.67, last=13.67, volume=2488397.0, time=received),
                      dict(bid=float('nan'), ask=13.68, last=13.67, volume=2488734.0, time=received)])

    result = run_mmr(['--json', 'listen', 'FMG'], sdk)

    ticks = [json.loads(line) for line in result.stdout.splitlines() if line.strip()]
    assert ticks == [
        {'symbol': 'FMG', 'conId': 34805876, 'bid': 13.66, 'ask': 13.67, 'last': 13.67, 'volume': 2488397.0,
         'time': '2026-12-21T04:37:02+00:00'},
        {'symbol': 'FMG', 'conId': 34805876, 'bid': None, 'ask': 13.68, 'last': 13.67, 'volume': 2488734.0,
         'time': '2026-12-21T04:37:02+00:00'}]


def test_listen_for_people_is_the_lines_it_was():
    sdk = _listening([dict(bid=13.66, ask=13.67, last=13.67, volume=2488397.0, time=None)])

    result = run_mmr(['listen', 'FMG'], sdk)

    assert 'FMG bid=13.66 ask=13.67 last=13.67 vol=2488397.0' in result.flat and '{' not in result.text
