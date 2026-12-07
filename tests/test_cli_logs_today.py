"""`mmr logs --today` must find today's lines in a service log started earlier.

Service log files are stamped with the PROCESS START time
(``trader_service_2026-11-19_01-10-13.log``), so a service that has run past
midnight writes today's lines into a file whose name carries an older date.
Matching today's date against the FILENAME (the old behaviour) returned
"No log files found" for a stack that had been up more than a day.
"""

import argparse
import datetime as dt
import json
import os
import time

import trader.mmr_cli as cli


def _args(**kw):
    base = dict(tail=50, level='INFO', service=None, today=True)
    base.update(kw)
    return argparse.Namespace(**base)


def _write(path, lines, age_s=0):
    path.write_text(''.join(f'{ln}\n' for ln in lines), encoding='utf-8')
    t = time.time() - age_s
    os.utime(path, (t, t))


def _run(monkeypatch, capsys, home, **kw):
    monkeypatch.setenv('HOME', str(home))
    monkeypatch.setattr(cli, '_json_mode', True)
    cli._handle_logs(_args(**kw))
    out = capsys.readouterr().out.strip()
    return json.loads(out)['data'] if out.startswith('{') else out


def test_today_reads_lines_from_a_file_stamped_on_an_earlier_day(tmp_path, monkeypatch, capsys):
    logs = tmp_path / '.local' / 'share' / 'mmr' / 'logs'
    logs.mkdir(parents=True)
    today = dt.date.today()
    yesterday = today - dt.timedelta(days=1)
    _write(logs / f'trader_service_{(today - dt.timedelta(days=18)):%Y-%m-%d}_01-10-13.log', [
        f'{yesterday:%Y-%m-%d} 23:59:59,000::trading_runtime::INFO::yesterday line',
        f'{today:%Y-%m-%d} 00:00:01,000::trading_runtime::INFO::today line',
    ])
    entries = _run(monkeypatch, capsys, tmp_path)
    assert [e['message'] for e in entries] == ['today line']


def test_today_skips_files_untouched_for_more_than_a_day(tmp_path, monkeypatch, capsys):
    logs = tmp_path / '.local' / 'share' / 'mmr' / 'logs'
    logs.mkdir(parents=True)
    today = dt.date.today()
    # A stale file cannot hold a line written today, whatever it contains.
    _write(logs / 'trader_service_2026-01-01_00-00-00.log', [
        f'{today:%Y-%m-%d} 00:00:01,000::trading_runtime::INFO::impossible',
    ], age_s=3 * 86400)
    out = _run(monkeypatch, capsys, tmp_path)
    assert not isinstance(out, list)


def test_without_today_all_dates_are_kept(tmp_path, monkeypatch, capsys):
    logs = tmp_path / '.local' / 'share' / 'mmr' / 'logs'
    logs.mkdir(parents=True)
    _write(logs / 'trader_service_2026-01-01_00-00-00.log', [
        '2026-01-01 10:00:00,000::trading_runtime::INFO::old line',
    ], age_s=3 * 86400)
    entries = _run(monkeypatch, capsys, tmp_path, today=False)
    assert [e['message'] for e in entries] == ['old line']
