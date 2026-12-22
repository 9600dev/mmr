"""A dashboard page waits about two seconds for trader_service, whatever is pending. (CLIENT-5
and RECENT-2, review of 2026-12-22)

Every refresh described each pending proposal by itself: one opening of the trading database and
one catalogue request per row, and a contract request to IB for an option. A request nobody
answers cost the SDK's 30 s, again for the next row, and an approval waited behind them all.

The real SDK and proposal store; the RPC seam is the recording fake of
``approve_pipeline_fakes``, or the real client talking to a socket that never answers.
"""
from __future__ import annotations

import asyncio
import time

import duckdb
import pytest
import zmq
from fastapi.testclient import TestClient

import web.app as webapp
from approve_pipeline_fakes import AMD, CATALOGUE, FX, NVDA, RecordingRpc, make_sdk
from trader import sdk as sdk_module
from trader.messaging.clientserver import RPCClient
from trader.trading.proposal import ExecutionSpec, TradeProposal


class Rpc(RecordingRpc):
    def rpc(self, return_type=None, *, timeout=None):
        return super().rpc(return_type)


@pytest.fixture
def desk(tmp_path, monkeypatch):
    sdk = make_sdk(str(tmp_path / 'proposals.duckdb'), Rpc(CATALOGUE, fx=dict(FX)))
    monkeypatch.setattr(webapp, '_mmr', sdk)
    monkeypatch.setattr(webapp, '_get_mmr', lambda: sdk)
    monkeypatch.setattr(webapp, '_reset_mmr', lambda: None)
    monkeypatch.setattr(webapp, '_ACCESS_TOKEN', '')
    monkeypatch.setattr(webapp, '_REVIEW_CHECKS', {}, raising=False)
    return sdk


def _pending(sdk, count=1, **fields):
    fields = {'symbol': 'AMD', 'metadata': {'con_id': AMD.con_id}, **fields}
    return [sdk._proposal_store().add(TradeProposal(action='BUY', quantity=5.0, execution=ExecutionSpec(), **fields))
            for _ in range(count)]


def _asked(sdk):
    asked = [name for name, _, _ in sdk._client.calls]
    sdk._client.calls.clear()
    return asked


def _row(proposal_id):
    return next(row for row in webapp.fetch_proposals() if row['id'] == proposal_id)


def test_the_cost_of_a_refresh_does_not_grow_with_the_pending_proposals(desk, monkeypatch):
    opened = []
    connect = duckdb.connect
    monkeypatch.setattr(duckdb, 'connect', lambda *a, **k: opened.append(1) or connect(*a, **k))
    _pending(desk)
    webapp.fetch_proposals()
    opened.clear()
    webapp.fetch_proposals()
    for_one = len(opened)
    _pending(desk, 30)
    webapp.fetch_proposals()
    opened.clear(), _asked(desk)
    rows = webapp.fetch_proposals()
    assert len(rows) == 31 and not any(row.get('review_error') for row in rows)
    assert len(opened) == for_one and _asked(desk) == []


def test_a_check_dies_with_any_change_of_the_row_and_with_time(desk, monkeypatch):
    (pid,) = _pending(desk)
    assert _row(pid)['instrument'] == f'AMD · conId {AMD.con_id}' and _asked(desk) == ['resolve_symbol']
    assert 'review_error' not in _row(pid) and _asked(desk) == []
    desk._proposal_store().update_metadata(pid, {'note': 'x'})      # not the pin: a change all the same
    assert 'review_error' not in _row(pid) and _asked(desk) == ['resolve_symbol']
    desk._proposal_store().update_metadata(pid, {'con_id': NVDA.con_id})
    assert 'DIFFERS' in _row(pid)['review_error']
    desk._proposal_store().update_metadata(pid, {'con_id': AMD.con_id})
    assert 'review_error' not in _row(pid)
    _asked(desk)
    monkeypatch.setattr(sdk_module, 'REVIEW_CHECK_TTL_S', 0.0)
    webapp._REVIEW_CHECKS.clear()
    _row(pid), _row(pid)
    assert _asked(desk) == ['resolve_symbol'] * 2


OPTION = dict(symbol='AAPL', sec_type='OPT', metadata={
    'con_id': 700100, 'option': {'expiration': '2027-01-15', 'strike': 100.0, 'right': 'C'}})


@pytest.mark.parametrize('fields', [{}, OPTION], ids=['stock', 'option'])
def test_a_proposal_whose_check_could_not_be_made_cannot_be_approved_and_is_asked_about_again(desk, fields):
    (pid,) = _pending(desk, **fields)
    desk._client.faults = {name: TimeoutError('timed out') for name in ('resolve_symbol', 'resolve_contract')}
    for _ in range(2):
        assert 'could not be asked' in _row(pid)['review_error'] and _asked(desk)
        page = TestClient(webapp.app).get('/').text
        assert 'Cannot verify terms' in page and f'/proposals/{pid}/approve' not in page
        _asked(desk)
    desk._client.faults = {}
    if not fields:
        assert 'review_error' not in _row(pid)


def test_a_conid_the_catalogue_does_not_hold_can_still_be_approved(desk):
    """That is an answer: the page says so and approval resolves the pin at IB."""
    (pid,) = _pending(desk, metadata={'con_id': 123456})
    assert _row(pid)['instrument'].endswith('(listing unverified)') and 'review_error' not in _row(pid)


@pytest.fixture
def silent(desk):
    """The real client, connected to a service that accepts requests and answers none."""
    context = zmq.Context()
    service = context.socket(zmq.ROUTER)
    port = service.bind_to_random_port('tcp://127.0.0.1')
    client = RPCClient(zmq_server_address='tcp://127.0.0.1', zmq_server_port=port, timeout=30)
    asyncio.run(client.connect())
    desk._client = client
    yield client
    client.close()
    service.close(0)
    context.term()


def test_a_service_that_does_not_answer_costs_the_page_two_seconds(desk, silent):
    ids = _pending(desk, 3) + _pending(desk, 5, **OPTION)
    began = time.monotonic()
    page = TestClient(webapp.app).get('/').text
    took = time.monotonic() - began
    assert took < webapp.PAGE_READS_S + 2.0, took                 # the rest is this machine's own work
    assert page.count('Cannot verify terms') == len(ids) and '/approve' not in page
    assert 'timed out' in page                                    # the sections say why they are empty
    assert desk._client is silent and silent.timeout == 30        # an approval keeps the SDK's budget


def test_a_section_that_hangs_leaves_the_others_their_time(desk, monkeypatch):
    def nobody_answers(sdk):
        while True:
            sdk._rpc.rpc()                    # until its time is over, as a request without an answer
            time.sleep(0.05)
    monkeypatch.setattr(webapp, 'fetch_cash', lambda: webapp._call(nobody_answers))
    _pending(desk)
    sections, errors, _ = webapp._fetch_sections()
    assert 'cash' in errors and 'review_error' not in sections['proposals'][0]


def test_an_approval_in_progress_does_not_hold_the_page_up(desk):
    with webapp._mmr_lock:
        began = time.monotonic()
        _, errors, _ = webapp._fetch_sections()
        assert time.monotonic() - began < webapp.PAGE_READS_S + 1.0
    assert 'another request is using the connection' in errors['cash']
