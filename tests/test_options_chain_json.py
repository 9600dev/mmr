"""`mmr --json options chain` is a document, and the helpers that read it use it.
(CLIENT-9, review of 2026-12-22)

The handler drew its table on the console in every mode, so with ``--json`` standard output
was empty and the exit status 0. `implied_move` asked for exactly that document: it could
never use the option market, and answered from realized volatility - or, told to use nothing
else, with an AttributeError. `preflight` called a plan that has the chain endpoint "free",
because its question (a window with no strikes in it) is answered as a failure.
"""
from __future__ import annotations

import asyncio
import json
from types import SimpleNamespace

import pandas as pd
import pytest

from agent_surface_harness import (load_helpers, no_role_from_the_shell,  # noqa: F401 (fixtures)
                                   nothing_leaves_the_process, run_mmr)

EXPIRATION = '2027-01-15'


def _row(kind, strike, mid):
    return dict(ticker=f'O:X270115{kind[0].upper()}{strike:.0f}', type=kind, strike=strike, expiration=EXPIRATION,
                bid=mid - 0.1, ask=mid + 0.1, mid=mid, last=mid, volume=1.0, open_interest=1.0, iv=40.0, delta=0.5,
                gamma=0.0, theta=0.0, vega=0.0, break_even=strike + mid, underlying_price=100.0)


CHAIN = pd.DataFrame([_row('call', 100.0, 6.0), _row('put', 100.0, 5.5), _row('call', 105.0, 4.0),
                      _row('put', 105.0, 8.0)])


def _sdk(chain):
    def options_chain(symbol, expiration=None, contract_type=None, strike_min=None, strike_max=None):
        if isinstance(chain, Exception):
            raise chain
        return chain[(chain.strike >= (strike_min or 0)) & (chain.strike <= (strike_max or 1e9))].reset_index(drop=True)
    sdk = SimpleNamespace(options_chain=options_chain, options_expirations=lambda symbol: [EXPIRATION],
                          status=lambda: {'connected': False}, close=lambda: None)
    sdk.connect = lambda *a, **k: sdk
    return sdk


def test_the_chain_is_one_document_and_the_table_is_what_it_was():
    result = run_mmr(['--json', 'options', 'chain', 'X', '-e', EXPIRATION], _sdk(CHAIN))
    document = json.loads(result.stdout)
    assert result.returncode == 0 and EXPIRATION in document['title']
    assert [(row['type'], row['strike'], row['mid']) for row in document['data']] == [
        ('call', 100.0, 6.0), ('put', 100.0, 5.5), ('call', 105.0, 4.0), ('put', 105.0, 8.0)]
    table = run_mmr(['options', 'chain', 'X', '-e', EXPIRATION], _sdk(CHAIN))
    assert 'Options Chain: X' in table.flat and '105.00' in table.flat and '{' not in table.stdout


def _helpers(chain, monkeypatch):
    module, _ = load_helpers(respond=lambda run: run_mmr(run.cli_argv, _sdk(chain)))

    async def last_close(symbol):
        return 100.0

    async def daily_closes(symbol, days):
        return [100.0 * (1 + 0.005 * (-1) ** i) for i in range(60)], 'local'
    monkeypatch.setattr(module, '_last_close_local_or_remote', last_close)
    monkeypatch.setattr(module, '_daily_closes', daily_closes)
    return module.MMRHelpers


@pytest.mark.parametrize('prefer', ['auto', 'polygon'])
def test_the_implied_move_is_the_straddles(monkeypatch, prefer):
    move = asyncio.run(_helpers(CHAIN, monkeypatch).implied_move('X', expiration=EXPIRATION, prefer=prefer))
    assert (move['method'], move['atm_strike'], move['implied_move_pct']) == ('polygon_atm_straddle', 100.0, 11.5)


def test_an_answer_that_is_no_chain_is_said_and_not_an_attribute_error(monkeypatch):
    def killed(run):
        return SimpleNamespace(stdout='', stderr='Killed', returncode=137)
    helpers = _helpers(CHAIN, monkeypatch)
    module, _ = load_helpers(respond=killed)
    module._last_close_local_or_remote = helpers.implied_move.__globals__['_last_close_local_or_remote']
    move = asyncio.run(module.MMRHelpers.implied_move('X', expiration=EXPIRATION, prefer='polygon'))
    assert 'Killed' in move['error'] and 'AttributeError' not in move['error']


@pytest.mark.parametrize(('chain', 'tier'), [(CHAIN, 'paid'), (RuntimeError('NOT_AUTHORIZED: upgrade'), 'free')],
                         ids=['a plan with the chain', 'a plan without it'])
def test_preflight_tells_the_plan(monkeypatch, chain, tier):
    report = asyncio.run(_helpers(chain, monkeypatch).preflight())
    assert report['polygon_options'] == {'expirations_endpoint': True, 'chain_endpoint': tier == 'paid', 'tier': tier}
