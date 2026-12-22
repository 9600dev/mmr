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
import threading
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
    fields = {'action': 'BUY', **fields}
    return [sdk._proposal_store().add(TradeProposal(quantity=5.0, execution=ExecutionSpec(), **fields))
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


def _nobody_answers(sdk):
    sdk._client.faults = {name: TimeoutError('timed out') for name in ('resolve_symbol', 'resolve_contract')}


def test_an_option_whose_check_could_not_be_made_cannot_be_approved_and_is_asked_about_again(desk):
    (pid,) = _pending(desk, **OPTION)
    _nobody_answers(desk)
    for _ in range(2):
        assert 'could not be asked' in _row(pid)['review_error'] and _asked(desk)
        page = TestClient(webapp.app).get('/').text
        assert 'Cannot verify terms' in page and f'/proposals/{pid}/approve' not in page
        _asked(desk)


def test_a_stock_whose_check_could_not_be_made_can_be_approved_says_so_and_is_asked_about_again(desk):
    """It can be an exit: what the page does not know may not hold one back."""
    (pid,) = _pending(desk)
    _nobody_answers(desk)
    for _ in range(2):
        row = _row(pid)
        assert row['instrument'].endswith('(listing unverified)') and 'review_error' not in row
        assert 'could not be asked' in row['terms'] and 'timed out' in row['terms'] and _asked(desk)
        page = TestClient(webapp.app).get('/').text
        assert '(listing unverified)' in page and f'/proposals/{pid}/approve' in page
        _asked(desk)
    desk._client.faults = {}
    assert 'unverified' not in _row(pid)['instrument'] and 'could not be asked' not in _row(pid)['terms']


def test_a_sale_of_a_holding_is_approved_from_a_page_whose_catalogue_is_silent(desk):
    """The exit itself, from the button to the request trader_service gets."""
    (pid,) = _pending(desk, action='SELL')
    _nobody_answers(desk)
    client = TestClient(webapp.app)
    page = client.get('/').text
    assert f'action="/proposals/{pid}/approve"' in page and '(listing unverified)' in page
    desk._client.faults = {}
    token = page.split('name="csrf_token" value="')[1].split('"')[0]
    answer = client.post(f'/proposals/{pid}/approve', data={'csrf_token': token}, follow_redirects=False)
    assert 'approved' in answer.headers['location'] and 'failed' not in answer.headers['location']
    (sent,) = [(args, kwargs) for name, args, kwargs in desk._client.calls if name == 'place_expressive_order']
    assert 'SELL' in repr(sent) and desk._proposal_store().get(pid).status == 'EXECUTED'


def _rows_while_another_request_keeps_the_connection():
    held, let_go = threading.Event(), threading.Event()

    def approval():
        with webapp._mmr_lock:
            held.set()
            let_go.wait(4)
    other = threading.Thread(target=approval)
    other.start()
    try:
        assert held.wait(10)
        sections, _, _ = webapp._fetch_sections()
    finally:
        let_go.set()
        other.join()
    return {row['id']: row for row in sections['proposals']}


def test_while_another_request_keeps_the_connection_a_sale_can_still_be_approved(desk):
    """An approval can keep it for half a minute. Before CLIENT-5 the page waited for it and then
    showed the rows; it does not wait now, and shows them all the same."""
    (checked,) = _pending(desk, action='SELL')
    webapp.fetch_proposals()
    (new,), (wrong,) = _pending(desk, action='SELL'), _pending(desk, metadata={'con_id': 'AMD'})
    rows = _rows_while_another_request_keeps_the_connection()
    assert 'review_error' not in rows[checked] and 'review_error' not in rows[new]
    assert 'not an integer' in rows[wrong]['review_error']
    assert _row(new)['instrument'] == f'AMD · conId {AMD.con_id}'       # the shared connection is as it was


def test_while_another_request_keeps_the_connection_an_unconfirmed_option_is_blocked(desk):
    (confirmed,) = _pending(desk, **OPTION)
    assert 'review_error' not in _row(confirmed)
    (new,) = _pending(desk, **OPTION)
    rows = _rows_while_another_request_keeps_the_connection()
    assert 'review_error' not in rows[confirmed]                         # IB's answer of a moment ago, the row unchanged
    assert 'could not be asked' in rows[new]['review_error'] and 'another request' in rows[new]['review_error']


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
    stocks, options = _pending(desk, 3, action='SELL'), _pending(desk, 5, **OPTION)
    began = time.monotonic()
    page = TestClient(webapp.app).get('/').text
    took = time.monotonic() - began
    assert took < webapp.PAGE_READS_S + 2.0, took                 # the rest is this machine's own work
    assert page.count('Cannot verify terms') == len(options) and page.count('/approve"') == len(stocks)
    assert all(f'/proposals/{pid}/approve' in page for pid in stocks)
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
