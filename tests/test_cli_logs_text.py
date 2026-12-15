"""`mmr logs` prints a log line as TEXT (BUG-356).

The command printed ``[style]timestamp [   LEVEL] [logger] message[/style]``
as console markup, and the console reads a bracketed word that starts with a
lower-case letter as a style: the logger's name vanished from EVERY line, the
trader pulse's ``farms_down=[usfarm,ushmds]`` read ``farms_down=``, and a
message holding "[/...]" ended the command in a traceback.

Through the real ``main()`` over a scratch log directory (``HOME`` is a
temporary directory for the run). The exit status of the text view is pinned
as it is: 1 when a line it shows is an ERROR or CRITICAL (a red line sets the
status), 0 otherwise; whether that is right is not decided here. ``--json
logs`` never printed through the console and is held to be unchanged.
"""
from __future__ import annotations

import json

import pytest

from agent_surface_harness import (RecordingSdk, no_role_from_the_shell,  # noqa: F401
                                   nothing_leaves_the_process, run_mmr)

PULSE = 'pulse ib_connected=True ib_upstream=True open_orders=0 farms_down=[usfarm,ushmds]'
CLOSING = 'closed the stream [/x] and went on'
PATH = 'could not read [/home/trader/.local/share/mmr/data/mmr.duckdb]'


def _logs(tmp_path, *lines: str) -> dict:
    """A home directory whose log directory holds one trader_service log."""
    directory = tmp_path / '.local' / 'share' / 'mmr' / 'logs'
    directory.mkdir(parents=True)
    (directory / 'trader_service_2026-12-13_10-00-00.log').write_text('\n'.join(lines) + '\n')
    return {'HOME': str(tmp_path)}


def _line(second: int, logger: str, level: str, message: str) -> str:
    return f'2026-12-13 10:00:{second:02d},123::{logger}::{level}::{message}'


def _run(argv, home):
    return run_mmr(argv, RecordingSdk(), environ=home)


def test_the_logger_name_and_the_farm_names_are_shown(tmp_path):
    """The measured case: the pulse line lost '[trading_runtime]' and the farms."""
    home = _logs(tmp_path, _line(0, 'trading_runtime', 'INFO', PULSE))
    result = _run(['logs', '--level', 'INFO'], home)
    assert f'2026-12-13 10:00:00 [    INFO] [trading_runtime] {PULSE}' in result.text
    assert result.returncode == 0


@pytest.mark.parametrize('message', [CLOSING, PATH, '[/]', 'restyled [bold red]x[/bold red] [conceal]y[/conceal]'])
def test_a_message_the_console_reads_as_a_tag_is_shown_whole_and_the_next_line_too(tmp_path, message):
    home = _logs(tmp_path, _line(0, 'ibreactivex', 'INFO', message), _line(1, 'trading_runtime', 'INFO', PULSE))
    result = _run(['logs', '--level', 'INFO'], home)
    assert f'[ibreactivex] {message}' in result.flat
    assert f'[trading_runtime] {PULSE}' in result.flat
    assert 'MarkupError' not in result.text and result.returncode == 0


def test_a_logger_name_that_reads_as_a_closing_tag_is_shown(tmp_path):
    home = _logs(tmp_path, _line(0, '/odd', 'WARNING', 'first'), _line(1, 'auto_executor', 'WARNING', 'second'))
    result = _run(['logs', '--level', 'DEBUG'], home)
    assert '[ WARNING] [/odd] first' in result.flat and '[auto_executor] second' in result.flat
    assert result.returncode == 0


@pytest.mark.parametrize('level, status', [('ERROR', 1), ('CRITICAL', 1), ('WARNING', 0), ('INFO', 0)])
def test_the_exit_status_of_the_text_view_is_what_it_was(tmp_path, level, status):
    """Control (passes before and after): pinned as it is today, not endorsed - a
    shown ERROR or CRITICAL line is a red line and sets the status, with or without
    words in brackets; the same lines under --json exit 0."""
    for name, words in (('plain', 'something happened'), ('bracketed', 'something [bracketed] happened')):
        home = _logs(tmp_path / name, _line(0, 'trading_runtime', 'WARNING', 'before'),
                     _line(1, 'trading_runtime', level, words))
        assert _run(['logs', '--level', 'INFO'], home).returncode == status
        assert _run(['--json', 'logs', '--level', 'INFO'], home).returncode == 0


@pytest.mark.parametrize('level, status', [('ERROR', 1), ('CRITICAL', 1), ('WARNING', 0), ('INFO', 0)])
def test_a_line_of_any_level_is_shown_whole_with_the_status_it_had(tmp_path, level, status):
    home = _logs(tmp_path, _line(0, 'trading_runtime', 'INFO', PULSE),
                 _line(1, 'trading_runtime', level, f'something [bracketed] happened {CLOSING}'))
    result = _run(['logs', '--level', 'INFO'], home)
    assert f'[{level:>8}] [trading_runtime] something [bracketed] happened {CLOSING}' in result.text
    assert result.returncode == status


def test_a_plain_line_reads_as_it_did(tmp_path):
    """Control: a line without a bracket in its message is printed as before, and a
    long message is still cut at 300 characters."""
    home = _logs(tmp_path, _line(0, 'trading_runtime', 'WARNING', 'market data RECOVERED'),
                 _line(1, 'trading_runtime', 'WARNING', 'x' * 400))
    result = _run(['logs'], home)
    assert '2026-12-13 10:00:00 [ WARNING]' in result.flat and 'market data RECOVERED' in result.flat
    assert 'x' * 300 + '...' in result.flat and 'x' * 301 not in result.flat
    assert result.returncode == 0


def test_the_json_view_is_unchanged(tmp_path):
    home = _logs(tmp_path, _line(0, 'trading_runtime', 'INFO', PULSE), _line(1, 'ibreactivex', 'ERROR', CLOSING))
    result = _run(['--json', 'logs', '--level', 'INFO'], home)
    source = 'trader_service_2026-12-13_10-00-00.log'
    assert json.loads(result.stdout) == {'title': 'Logs (2 entries)', 'data': [
        {'timestamp': '2026-12-13 10:00:00', 'module': 'trading_runtime', 'level': 'INFO', 'message': PULSE,
         'source': source},
        {'timestamp': '2026-12-13 10:00:01', 'module': 'ibreactivex', 'level': 'ERROR', 'message': CLOSING,
         'source': source}]}
    assert result.returncode == 0
