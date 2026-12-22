"""`mmr propose` names the proposals for the same trade that are still pending.
(CLIENT-8, review of 2026-12-22)

The trading loop proposes what a scan finds and a person approves later. Nothing said that
the same instrument and side was already proposed, so every cycle that found it again added
one more, and a person approving the list bought it once per cycle.

It is a report beside a proposal that is made, never a condition of making it: the strategy
executor goes through the same `MMR.propose`, whose answer and calls are what they were.
"""
from __future__ import annotations

import datetime as dt
import json
import logging

import pytest

from agent_surface_harness import (load_loop_engine, no_role_from_the_shell,  # noqa: F401 (fixtures)
                                   nothing_leaves_the_process)
from approve_pipeline_fakes import CATALOGUE, FX, RecordingRpc, make_sdk
from trader import mmr_cli


@pytest.fixture
def sdk(tmp_path):
    logging.disable(logging.CRITICAL)
    try:
        yield make_sdk(str(tmp_path / 'proposals.duckdb'), RecordingRpc(CATALOGUE, fx=dict(FX)))
    finally:
        logging.disable(logging.NOTSET)


@pytest.fixture
def propose(sdk, monkeypatch, capsys):
    def _propose(*argv, json_mode=True):
        monkeypatch.setattr(mmr_cli, '_json_mode', json_mode)
        mmr_cli._handle_propose(sdk, mmr_cli.build_parser().parse_args(['propose', *argv]))
        out = capsys.readouterr().out
        return json.loads(out)['data'] if json_mode else ' '.join(out.split())
    return _propose


BUY_AMD = ('AMD', 'BUY', '--market', '--quantity', '10')


def test_the_same_instrument_and_side_is_named_and_the_proposal_is_made(sdk, propose):
    assert propose(*BUY_AMD)['pending_duplicates'] == []
    second = propose('AMD', 'BUY', '--limit', '90', '--amount', '500')
    assert second['proposal_id'] == 2 and second['status'] == 'PENDING'
    (other,) = second['pending_duplicates']
    assert (other['proposal_id'], other['action'], other['symbol'], other['quantity']) == (1, 'BUY', 'AMD', 10.0)
    assert [p.id for p in sdk._proposal_store().query(status='PENDING')] == [2, 1]
    assert [d['proposal_id'] for d in propose(*BUY_AMD)['pending_duplicates']] == [1, 2]


def test_for_people_it_is_one_line(propose):
    assert 'pending' not in propose(*BUY_AMD, json_mode=False).lower().replace('created (pending)', '')
    said = propose(*BUY_AMD, json_mode=False)
    assert 'Proposal #2 created (PENDING)' in said
    assert 'already pending for BUY AMD: #1' in said


@pytest.mark.parametrize('other', [
    ('AMD', 'SELL', '--market', '--quantity', '10'),                                   # the other side
    ('NVDA', 'BUY', '--market', '--quantity', '10'),                                   # another instrument
], ids=['the other side', 'another instrument'])
def test_another_trade_is_not_a_duplicate(propose, other):
    propose(*other)
    assert propose(*BUY_AMD)['pending_duplicates'] == []


def test_two_listings_of_one_ticker_are_two_instruments(propose):
    asx, nyse = ('--exchange', 'ASX', '--currency', 'AUD'), ('--exchange', 'NYSE', '--currency', 'USD')
    buy = ('BHP', 'BUY', '--market', '--quantity', '10')
    propose(*buy, *asx)
    assert propose(*buy, *nyse)['pending_duplicates'] == []
    assert [d['proposal_id'] for d in propose(*buy, *asx)['pending_duplicates']] == [1]


def test_a_proposal_that_is_no_longer_open_is_not_named(sdk, propose):
    propose(*BUY_AMD)
    propose(*BUY_AMD)
    store = sdk._proposal_store()
    store.update_status(1, 'REJECTED')
    store.db.execute('UPDATE trade_proposals SET created_at = ? WHERE id = 2',
                     [dt.datetime.now() - dt.timedelta(days=30)], fetch='none')        # past its time to live
    assert propose(*BUY_AMD)['pending_duplicates'] == []


def test_a_look_that_fails_is_null_and_the_proposal_is_reported(sdk, propose, monkeypatch):
    def fails(proposal_id):
        raise RuntimeError('database is locked')
    monkeypatch.setattr(sdk, 'pending_duplicates', fails)
    data = propose(*BUY_AMD)
    assert data['proposal_id'] == 1 and data['pending_duplicates'] is None
    assert 'could not be read' in propose(*BUY_AMD, json_mode=False)


def test_propose_itself_neither_looks_nor_refuses(sdk, monkeypatch):
    """What the strategy executor calls."""
    monkeypatch.setattr(sdk, 'pending_duplicates', lambda proposal_id: pytest.fail('propose asked for duplicates'))
    answers = [sdk.propose('AMD', 'BUY', quantity=10) for _ in range(2)]
    assert [answer[0] for answer in answers] == [1, 2] and all(len(answer) == 3 for answer in answers)


def test_the_loop_is_told_to_look_before_it_proposes():
    prompt = load_loop_engine().TradingLoop._build_cycle_prompt(1, 'momentum')
    analyze, propose_phase = prompt.split('## PHASE 2: ANALYZE')[1].split('## PHASE 3: PROPOSE')
    assert 'MMRHelpers.proposals()' in analyze
    assert 'not already held, no PENDING proposal for it on the same side' in analyze
    assert 'pending_duplicates' in propose_phase
