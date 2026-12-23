"""`mmr walk-forward` whose backtests fail, or whose windows start cold.

2026-12-23: `--grid '{"EMA": [10]}'` for a strategy with EMA_PERIOD. Every backtest failed, the
reason went to the log, and the report was six folds of "chose —" with exit status 0.
"""
import json

import pytest

from test_backtest_commission import _reply, stack, US  # noqa: F401 (fixture)
from trader import mmr_cli as cli


def _run(stack, monkeypatch, grid, *more, as_json=False):
    monkeypatch.setattr(cli, '_json_mode', as_json)
    monkeypatch.setattr(cli, '_exit_code', 0)
    cli._handle_walk_forward(cli.build_parser().parse_args(
        ['walk-forward', '-s', stack.strategy, '--class', 'Flip', '--conids', str(US), '--bar-size', '1 day', '--days', '60',
         '--train-days', '30', '--test-days', '15', '--grid', json.dumps(grid), *more]))
    return cli._exit_code


def test_a_parameter_the_strategy_has_not_is_named(stack, monkeypatch, capsys):
    assert _run(stack, monkeypatch, {'NO_SUCH': [1]}) == 1
    out = capsys.readouterr()
    said = ' '.join([*stack.said, out.out, out.err])
    assert 'backtest(s) failed; the first: ValueError' in said and "no parameter 'NO_SUCH'" in said


def test_and_so_it_is_to_a_program(stack, monkeypatch, capsys):
    assert _run(stack, monkeypatch, {'NO_SUCH': [1]}, as_json=True) == 1
    payload = _reply(capsys)['data']
    assert payload['failed_backtests'] == payload['folds'] and "'NO_SUCH'" in payload['first_failure']


@pytest.mark.parametrize('grid, said', [
    ({'EMA_PERIOD': 10}, 'EMA_PERIOD needs a list of values: {"EMA_PERIOD": [10]}'), ({'EMA_PERIOD': []}, 'needs a list'),
    ([1], 'it has to be an object'), ({}, 'it has to be an object')])
def test_a_grid_that_is_none_says_what_one_is(stack, monkeypatch, capsys, grid, said):
    assert _run(stack, monkeypatch, grid) == 1
    out = capsys.readouterr()
    assert said in ' '.join([*stack.said, out.out, out.err])


@pytest.mark.parametrize('stated, days', [((), 0), (('--warmup-days', '25'), 25), (('--warmup-days', '0'), 0)])
def test_the_warm_up_can_be_stated(stack, monkeypatch, capsys, stated, days):
    import trader.simulation.walk_forward as walk_forward
    asked, resolve = [], walk_forward.resolve_folds
    monkeypatch.setattr(walk_forward, 'resolve_folds', lambda *a, **k: asked.append(k['warmup_days']) or resolve(*a, **k))
    _run(stack, monkeypatch, {'NO_SUCH': [1]}, *stated, as_json=True)
    assert asked == [days] and _reply(capsys)['data']['warmup_days'] == days


def test_a_warm_up_below_nothing_is_refused(stack, monkeypatch):
    assert _run(stack, monkeypatch, {'NO_SUCH': [1]}, '--warmup-days', '-3') == 1
