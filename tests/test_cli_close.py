"""`mmr close` targets a position by symbol; row numbers are REPL-only.

Field finding 2026-11-05: `close <row>` could never work as a one-shot command
(the row map only exists inside a REPL session), and rows are ordered by daily
P&L, so even where they "worked" they could point at a different position
between display and close. Non-interactive closes also crashed on input().
"""
import argparse
import json
from types import SimpleNamespace

import pandas as pd
import pytest

import trader.mmr_cli as cli
from trader.common.reactivex import SuccessFail


class _FakeMMR:
    def __init__(self):
        self.closed = []
        self._position_map = {}

    def portfolio(self):
        df = pd.DataFrame([{'symbol': 'F', 'conId': 9599491, 'position': 1.0},
                           {'symbol': 'T', 'conId': 37018770, 'position': 34.0}])
        self._position_map = {1: 'F', 2: 'T'}
        return df

    def positions(self):
        return self.portfolio()

    def close_position(self, symbol, quantity=None, con_id=None, _pos_size=None, **kw):
        self.closed.append((symbol, quantity, con_id))
        trade = SimpleNamespace(order=SimpleNamespace(orderId=1082),
                                orderStatus=SimpleNamespace(status='PreSubmitted'))
        return SuccessFail.success(obj=trade)


def _args(**kw):
    base = dict(target=None, conid=None, quantity=None, yes=False)
    base.update(kw)
    return argparse.Namespace(**base)


@pytest.fixture(autouse=True)
def _state(monkeypatch):
    monkeypatch.setattr(cli, '_exit_code', 0)
    monkeypatch.setattr(cli, '_json_mode', True)
    monkeypatch.setattr(cli, '_interactive', False)


def test_close_by_symbol_with_yes(capsys):
    mmr = _FakeMMR()
    cli._handle_close(mmr, _args(target='f', yes=True))
    assert mmr.closed == [('F', 1.0, 9599491)]
    out = json.loads(capsys.readouterr().out)
    assert out['success'] and out['order_id'] == 1082 and out['broker_status'] == 'PreSubmitted'
    assert cli._exit_code == 0


def test_close_by_conid(capsys):
    mmr = _FakeMMR()
    cli._handle_close(mmr, _args(conid=37018770, yes=True, quantity=10))
    assert mmr.closed == [('T', 10.0, 37018770)]


def test_row_number_refused_in_one_shot_mode(capsys):
    mmr = _FakeMMR()
    cli._handle_close(mmr, _args(target='1', yes=True))
    assert mmr.closed == []
    out = json.loads(capsys.readouterr().out)
    assert out['success'] is False and 'REPL' in out['message']
    assert cli._exit_code == 1


def test_row_number_works_in_repl(monkeypatch):
    monkeypatch.setattr(cli, '_interactive', True)
    mmr = _FakeMMR()
    mmr.portfolio()                       # the table the operator just looked at
    cli._handle_close(mmr, _args(target='2', yes=True))
    assert mmr.closed == [('T', 34.0, 37018770)]


def test_non_interactive_without_yes_is_refused_not_crashed(capsys):
    mmr = _FakeMMR()
    cli._handle_close(mmr, _args(target='F'))
    assert mmr.closed == []
    assert '--yes' in json.loads(capsys.readouterr().out)['message']
    assert cli._exit_code == 1


def test_oversized_close_is_clamped():
    mmr = _FakeMMR()
    cli._handle_close(mmr, _args(target='F', quantity=5, yes=True))
    assert mmr.closed == [('F', 1.0, 9599491)]


def test_unknown_symbol_fails():
    mmr = _FakeMMR()
    cli._handle_close(mmr, _args(target='ZZZZ', yes=True))
    assert mmr.closed == [] and cli._exit_code == 1


def test_close_all_requires_yes_and_supports_dry_run(capsys, monkeypatch):
    mmr = _FakeMMR()
    mmr.cancel_all = lambda: SuccessFail.success()
    cli._handle_close_all(mmr, argparse.Namespace(yes=False, dry_run=True))
    assert mmr.closed == []
    cli._handle_close_all(mmr, argparse.Namespace(yes=False, dry_run=False))
    assert mmr.closed == [] and cli._exit_code == 1


def test_parser_accepts_new_close_forms():
    p = cli.build_parser()
    a = p.parse_args(['close', 'F', '--yes', '--quantity', '2'])
    assert (a.target, a.yes, a.quantity) == ('F', True, 2.0)
    a = p.parse_args(['close', '--conid', '123', '-y'])
    assert a.conid == 123 and a.yes


# --- a position a strategy holds is closed by its executor (AUDIT B5.11) ------

def _handed_to_executor(status='SUBMITTED', order_ids=(3090,), detail=''):
    result = SuccessFail.success(obj=None)
    result.strategy_closes = [dict(strategy='g6_smoke', conid=9599491, quantity=11.0, status=status,
                                   order_ids=list(order_ids), intent_id='x', emergency_pending=False,
                                   detail=detail)]
    return result


def test_close_says_the_strategy_executor_took_it(capsys):
    mmr = _FakeMMR()
    mmr.close_position = lambda *a, **kw: _handed_to_executor()
    cli._handle_close(mmr, _args(target='F', yes=True))
    out = json.loads(capsys.readouterr().out)
    assert out['success'] is True and out['order_id'] is None
    assert out['strategy_closes'][0]['status'] == 'SUBMITTED'
    assert 'strategy g6_smoke: SUBMITTED, order(s) [3090]' in out['message']
    assert cli._exit_code == 0


def test_close_says_when_the_executor_could_not_send_it_yet(capsys):
    mmr = _FakeMMR()
    mmr.close_position = lambda *a, **kw: _handed_to_executor(
        status='DEFERRED', order_ids=(), detail='all 11 held are reserved by working reductions owned elsewhere')
    cli._handle_close(mmr, _args(target='F', yes=True))
    out = json.loads(capsys.readouterr().out)
    assert 'DEFERRED, NOT sent yet - all 11 held are reserved' in out['message']
    assert 'mmr strategies intents --strategy g6_smoke' in out['message']


def test_close_text_view_shows_the_direct_order_and_the_strategy_close(monkeypatch):
    printed = []
    monkeypatch.setattr(cli, '_json_mode', False)
    monkeypatch.setattr(cli.console, 'print', lambda *args, **kwargs: printed.append(' '.join(str(a) for a in args)))
    mmr = _FakeMMR()

    def close_position(*a, **kw):
        result = SuccessFail.success(obj=SimpleNamespace(order=SimpleNamespace(orderId=1082),
                                                         orderStatus=SimpleNamespace(status='PreSubmitted')))
        result.strategy_closes = _handed_to_executor().strategy_closes
        return result
    mmr.close_position = close_position
    cli._handle_close(mmr, _args(target='F', yes=True))
    text = '\n'.join(printed)
    assert 'order 1082' in text                                    # the operator's own shares
    assert '11 held by strategy g6_smoke: SUBMITTED, order(s) [3090]' in text


def test_a_plain_close_has_no_strategy_key(capsys):
    cli._handle_close(_FakeMMR(), _args(target='F', yes=True))
    assert 'strategy_closes' not in json.loads(capsys.readouterr().out)
