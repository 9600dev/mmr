"""The refusal "execution journal degraded" says why (BUG-171; the report-only part of BUG-172).

When trader_service starts on an execution journal that holds one broker order
as two rows, the order tracker flags both rows, never acknowledges a replay
again and every opening is refused - and until this unit nothing an operator
reads said why: no log record at WARNING or above, a refusal that read
"execution journal degraded; new exposure is disabled", no field in
`mmr status`, a 30-second INFO line "still required; retrying" and a monitoring
guide that explains replay_required=True as a gateway that is not answering.

Report only. What is refused (openings) and what goes out (exits, cancels) is
unchanged: tests/test_exits_with_an_execution_journal_that_says_why.py is the
differential of exits. What is told now:

  1. at start the tracker logs ONE ERROR naming the client, the order number
     and the two rows;
  2. the refusal of an opening carries the tracker's own error text, in
     brackets after the words it always had;
  3. `Trader.status()` carries the execution journal's health and that text,
     `mmr status` prints it and `mmr verify` has a row for it;
  4. the 30-second retry line says, in this state, that a replay cannot clear
     it and why; the replay that was read and not acknowledged is one WARNING
     per connection, and the ERROR for an order the tracker could not read
     says that reading it will not be enough;
  5. the words added to the refusal carry no word by which a reply is filed,
     so the strategy executor files the refusal exactly as it filed it before -
     and a tracker error that DOES hold one (a storage error can say
     "connection") is left out of the refusal, which then reads as it always
     did;
  6. (decision 197, the part that waits for no answer) while a replay of the
     broker's executions is owed and nothing else is wrong, the refusal says
     that it is not confirmed yet and is retried within 30 s.
"""
import asyncio
import json
import logging
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest
from ib_async import Contract, Order

import trader.mmr_cli as mmr_cli
from test_execution_replay_session import (_identities_ambiguous, journal,  # noqa: F401 - `journal` is a fixture
                                           leave_one_order_as_two_journal_rows, unreadable_order)
from trader.data.event_store import EventStore
from trader.trading.order_lifecycle import OrderLifecycleTracker
from trader.trading.submission_outcome import CLOSE, OPEN, PROTECTIVE, classify_submission
from trader.trading.trading_runtime import Trader

TODAY = 'execution journal degraded; new exposure is disabled'
STORED_TWICE = ('ambiguous persisted broker identities: order 17 of client 7 is stored twice (one row with '
                'permanent id 1717 and 40 filled, one row with no permanent id and 0 filled); '
                'reconciliation required')
NOT_CONFIRMED = ("the replay of the broker's execution history is not confirmed yet; it is retried "
                 'within 30 s')
# Rule R9 of the fix plan: the words by which a reply is filed somewhere.
FILING_WORDS = ('UNKNOWN:', 'DEFERRED:', 'PARTIAL:', 'unknown', 'timeout', 'timed out', 'connection',
                'reject', 'refus', 'risk gate', 'margin', 'leverage')


def _restarted_on_two_rows(tmp_path) -> OrderLifecycleTracker:
    """The state of test_one_order_left_as_two_journal_rows_refuses_opens_from_the_next_restart_on,
    up to and including the restart."""
    store = EventStore(str(tmp_path / 'two-rows.duckdb'))
    before = OrderLifecycleTracker(store)
    leave_one_order_as_two_journal_rows(before)
    before.close(timeout=2)
    return OrderLifecycleTracker(store)


@pytest.fixture
def two_rows(tmp_path):
    """Built before the test's event loop runs (the helpers drive their own)."""
    tracker = _restarted_on_two_rows(tmp_path)
    yield tracker
    tracker.close(timeout=2)


def _trader(tracker, completed=()):
    """tests/test_replay_retry.py's trader: the real replay, retry tick and
    margin policy over a broker that answers its two history requests."""
    trader = object.__new__(Trader)
    trader.ib_account = 'DU_REPLAY'
    trader.order_tracker = tracker
    trader._execution_history_ready = False
    trader._execution_replay_lock = asyncio.Lock()
    trader._execution_replay_completed_epoch = None
    trader._execution_replay_failed = False
    trader._main_loop = None
    trader.disposables = []
    trader.scheduler = None
    trader.duckdb_path = None
    trader._journal_degraded = ''
    trader.risk_gate = None
    trader.client = SimpleNamespace(ib=SimpleNamespace(
        isConnected=lambda: True,
        reqCompletedOrdersAsync=AsyncMock(side_effect=lambda *a, **k: list(completed)),
        reqExecutionsAsync=AsyncMock(return_value=[]),
        trades=lambda: []))
    return trader


def _said(caplog, level, fragment):
    return [record.getMessage() for record in caplog.records
            if record.levelno == level and fragment in record.getMessage()]


# ═════════════════════════════════════════════════════════════════════════════════════════════
# 1. The tracker says it once, at start
# ═════════════════════════════════════════════════════════════════════════════════════════════

def test_a_restart_on_two_rows_logs_one_error_naming_the_order_and_both_rows(tmp_path, caplog):
    with caplog.at_level(logging.DEBUG):
        restarted = _restarted_on_two_rows(tmp_path)
    try:
        errors = [record.getMessage() for record in caplog.records if record.levelno >= logging.WARNING]
        assert len(errors) == 1, errors
        said, = _said(caplog, logging.ERROR, 'order 17 of client 7 is stored twice')
        # The order, its client, and both rows - the one the broker's permanent
        # id names and the one without.
        assert 'one row with permanent id 1717 and 40 filled' in said
        assert 'one row with no permanent id and 0 filled' in said
        assert 'permanent id 1717, SELL AAA' in said and 'permanent id 0, SELL AAA' in said
        assert 'a replay cannot clear this' in said and 'exits and cancels are served' in said
        assert restarted.health['error'] == STORED_TWICE
        assert restarted.replay_cannot_clear() == STORED_TWICE
        assert (restarted.health['healthy'], restarted.health['replay_required']) == (False, True)
    finally:
        restarted.close(timeout=2)


def test_a_healthy_start_logs_nothing_and_reads_healthy(journal, caplog):
    """The control: one order, one row, the same restart."""
    from test_execution_replay_session import stop_listed_as_completed
    from trader.trading.execution_replay import replay_execution_history
    asyncio.run(replay_execution_history(stop_listed_as_completed(with_its_receipt=True), journal.tracker))
    assert journal.tracker.flush(10.0), journal.tracker.health
    assert journal.tracker.mark_replay_complete() is True
    journal.tracker.close(timeout=2)
    with caplog.at_level(logging.DEBUG):
        restarted = OrderLifecycleTracker(journal.store)
    try:
        assert [record.getMessage() for record in caplog.records if record.levelno >= logging.WARNING] == []
        assert restarted.health['error'] == '' and restarted.replay_cannot_clear() == ''
        assert restarted.health['healthy'] is True
        trader = _trader(restarted)
        assert trader._execution_journal_status() == {
            'healthy': True, 'replay_required': False, 'replay_cannot_clear': False, 'error': ''}
    finally:
        restarted.close(timeout=2)


# ═════════════════════════════════════════════════════════════════════════════════════════════
# 2. and 3. The refusal and the status carry the tracker's text
# ═════════════════════════════════════════════════════════════════════════════════════════════

def _refused_opening(tmp_path, enter):
    """The review harness's trader (real gate, tracker, journal and placement
    chokepoint) holding 100 shares, in the state ``enter`` brings about: a BUY
    that adds to the position."""
    from review.test_review_order_contract import _coordinated_trader, _stock
    from trader.trading.risk_gate import RiskGate, RiskLimits
    trader = _coordinated_trader(tmp_path, held=100)
    trader.risk_gate = RiskGate(RiskLimits(), trader.event_store)
    try:
        enter(trader)
        opening = asyncio.run(trader.place_expressive_order(
            _stock(), 'BUY', 10, {'order_type': 'LIMIT', 'limit_price': 10.0}, algo_name='owner',
            client_intent_id='add-to-the-long'))
        status = Trader._execution_journal_status(trader)
        return opening, [(t.order.action, float(t.order.totalQuantity)) for t in trader.placed], status
    finally:
        trader.order_tracker.close(timeout=1)


def test_an_opening_refused_on_two_stored_rows_says_so(tmp_path):
    opening, sent, status = _refused_opening(tmp_path, _identities_ambiguous)
    assert not opening.is_success() and opening.not_submitted is True and sent == []
    assert f'{TODAY} ({STORED_TWICE})' in opening.error
    assert 'ambiguous persisted broker identities' in opening.error
    # ... and the status dictionary carries the same text.
    assert status == {'healthy': False, 'replay_required': True, 'replay_cannot_clear': True,
                      'error': STORED_TWICE}


def test_status_carries_the_block_and_a_trader_without_a_tracker_carries_none(tmp_path):
    from review.test_review_order_contract import _coordinated_trader
    trader = _coordinated_trader(tmp_path, held=100)
    try:
        _identities_ambiguous(trader)
        trader._ib_upstream_connected, trader._ib_upstream_error = True, None
        trader.data = object()
        status = trader.status()
        assert status['execution_journal'] == {'healthy': False, 'replay_required': True,
                                               'replay_cannot_clear': True, 'error': STORED_TWICE}
    finally:
        trader.order_tracker.close(timeout=1)
    bare = object.__new__(Trader)
    assert bare._execution_journal_status() is None


# ═════════════════════════════════════════════════════════════════════════════════════════════
# 5. Nothing is filed differently
# ═════════════════════════════════════════════════════════════════════════════════════════════

@pytest.mark.parametrize('added', [STORED_TWICE, NOT_CONFIRMED])
def test_the_words_added_to_the_refusal_carry_no_filing_word(added):
    assert [word for word in FILING_WORDS if word.lower() in added.lower()] == []
    assert Trader._execution_journal_refusal(object.__new__(Trader), {
        'healthy': False, 'replay_required': True,
        'error': added if added is STORED_TWICE else ''}) == f'{TODAY} ({added})'


def test_the_strategy_executor_files_the_refusal_with_the_new_words_as_it_files_today_s(tmp_path):
    """The executor files a failed reply through classify_submission, by the
    reply's mark and - without the mark - by its wording. The reply an opening
    gets in the two-rows state, and the same reply with the added words taken
    out again, are filed alike for every kind of submission and every
    combination of the other facts."""
    opening, _sent, _status = _refused_opening(tmp_path, _identities_ambiguous)
    now = str(opening.error)
    before = now.replace(f' ({STORED_TWICE})', '')
    assert before != now and TODAY in before and 'ambiguous' not in before
    for text_now, text_before in ((now, before), (f'{TODAY} ({NOT_CONFIRMED})', TODAY)):
        for kind in (OPEN, CLOSE, PROTECTIVE):
            for approve_started in (True, False):
                for raised in (True, False):
                    for not_submitted in (True, False):
                        for recovered in (True, False):
                            facts = (kind, approve_started, raised)
                            assert (classify_submission(*facts, text_now, not_submitted, recovered)
                                    == classify_submission(*facts, text_before, not_submitted, recovered)), facts


@pytest.mark.parametrize('error', [
    'Connection Error: the database has been closed',        # a storage error can say "connection"
    'IO Error: write timed out',
    'ambiguous broker order identity; status Unknown',
    'the audit row was rejected',
])
def test_a_tracker_error_that_holds_a_filing_word_is_left_out_of_the_refusal(error):
    """The refusal then reads as it always did; status() and the log carry the reason."""
    trader = object.__new__(Trader)
    health = {'healthy': False, 'replay_required': True, 'error': error}
    assert trader._execution_journal_refusal(health) == TODAY
    trader.order_tracker = SimpleNamespace(health=health)
    assert trader._execution_journal_status()['error'] == error


@pytest.mark.parametrize('health', [None, {'healthy': False}, {'healthy': False, 'error': 7},
                                    {'healthy': False, 'replay_required': False, 'error': ''},
                                    Mock()])
def test_with_nothing_to_add_the_refusal_is_today_s(health):
    """A degraded ORDER journal (no tracker reason), submissions waiting to be
    recorded, a tracker that does not state its health as a mapping."""
    assert Trader._execution_journal_refusal(object.__new__(Trader), health) == TODAY


# ═════════════════════════════════════════════════════════════════════════════════════════════
# 6. A replay that is owed and nothing else (decision 197, the part that reports)
# ═════════════════════════════════════════════════════════════════════════════════════════════

@pytest.mark.asyncio
async def test_while_a_replay_is_owed_the_refusal_says_it_is_not_confirmed_and_retried():
    trader = _trader(OrderLifecycleTracker(None))
    trader.client.ib.reqCompletedOrdersAsync = AsyncMock(side_effect=[asyncio.TimeoutError(), []])
    try:
        assert await trader._replay_broker_executions() is False
        refused = await trader.margin_checks(Contract(conId=1, secType='STK'), Order())
        assert not refused.approved and refused.reason == f'{TODAY} ({NOT_CONFIRMED})'
        assert refused.checks == {'execution_journal': 'unevaluable:durable-storage'}
        assert trader._execution_journal_status() == {
            'healthy': False, 'replay_required': True, 'replay_cannot_clear': False, 'error': ''}
        assert await trader._retry_execution_replay_if_required() is True
        assert (await trader.margin_checks(Contract(conId=1, secType='CASH'), Order())).approved
    finally:
        trader.order_tracker.close(timeout=1)


# ═════════════════════════════════════════════════════════════════════════════════════════════
# 4. The retry line, the unacknowledged replay, and the ERROR for an unread order
# ═════════════════════════════════════════════════════════════════════════════════════════════

@pytest.mark.asyncio
async def test_on_two_stored_rows_the_retry_line_says_a_replay_cannot_clear_it(two_rows, caplog):
    trader = _trader(two_rows)
    try:
        with caplog.at_level(logging.DEBUG):
            caplog.clear()      # the tracker's own ERROR at start is the first test's
            assert await trader._replay_broker_executions() is True, 'the replay itself reads the broker'
            assert trader.order_tracker.health['replay_required'] is True, 'and is not acknowledged'
            # One WARNING for this connection, naming the cause ...
            warned = _said(caplog, logging.WARNING, 'did NOT acknowledge it')
            assert len(warned) == 1 and STORED_TWICE in warned[0], warned
            assert 'A replay cannot clear this' in warned[0]
            # ... and the 30 s line no longer reads as if a retry could end it.
            for _ in range(3):
                task = trader._retry_execution_replay_if_required()
                assert task is not None, 'the replay still runs: it is what brings the broker\'s fills in'
                assert await task is True
            lines = _said(caplog, logging.INFO, 'broker execution replay still required; retrying')
            assert len(lines) == 3 and all('a replay cannot clear this state: ' + STORED_TWICE in line
                                           for line in lines), lines
            assert len(_said(caplog, logging.WARNING, 'did NOT acknowledge it')) == 1, 'repeats are DEBUG'
            assert len(_said(caplog, logging.DEBUG, 'still not acknowledged')) == 3
            assert not any(record.levelno >= logging.ERROR for record in caplog.records)
            # A new connection is told again.
            trader.client.ib = SimpleNamespace(**vars(trader.client.ib))
            assert await trader._replay_broker_executions() is True
            assert len(_said(caplog, logging.WARNING, 'did NOT acknowledge it')) == 2
    finally:
        trader.order_tracker.close(timeout=2)


@pytest.mark.asyncio
async def test_a_replay_that_is_merely_owed_keeps_its_plain_retry_line(caplog):
    trader = _trader(OrderLifecycleTracker(None))
    trader.client.ib.reqCompletedOrdersAsync = AsyncMock(side_effect=[asyncio.TimeoutError(), []])
    try:
        with caplog.at_level(logging.DEBUG):
            assert await trader._replay_broker_executions() is False
            assert await trader._retry_execution_replay_if_required() is True
        line, = _said(caplog, logging.INFO, 'broker execution replay still required; retrying')
        assert line == 'broker execution replay still required; retrying'
        assert _said(caplog, logging.WARNING, 'did NOT acknowledge it') == []
    finally:
        trader.order_tracker.close(timeout=1)


@pytest.mark.asyncio
async def test_a_replay_the_tracker_had_not_finished_journaling_is_one_warning(caplog):
    """The acknowledgement that fails with nothing refused and nothing stored
    twice (BUG-172's state: the tracker has not drained what it was handed)."""
    tracker = OrderLifecycleTracker(None)
    trader = _trader(tracker)
    tracker.flush = lambda timeout: False
    tracker.mark_replay_complete = lambda: False
    tracker._queue.unfinished_tasks = 2
    try:
        with caplog.at_level(logging.DEBUG):
            assert await trader._replay_broker_executions() is True
            assert await trader._replay_broker_executions() is True
        warned = _said(caplog, logging.WARNING, 'did NOT acknowledge it')
        assert len(warned) == 1, warned
        assert '2 observation(s) of it were still waiting to be journaled' in warned[0]
        assert 'retried every 30s' in warned[0] and 'cannot clear' not in warned[0]
    finally:
        tracker._queue.unfinished_tasks = 0
        tracker.close(timeout=1)


@pytest.mark.asyncio
async def test_the_error_for_an_order_that_could_not_be_read_says_reading_it_will_not_be_enough(two_rows, caplog):
    """D02's ERROR ends "until a replay has read every order the broker lists".
    On two stored rows that is not so, and the line says it."""
    trader = _trader(two_rows)
    trader.client.ib.trades = lambda: [unreadable_order()]
    try:
        with caplog.at_level(logging.DEBUG):
            assert await trader._replay_broker_executions() is True
        said, = _said(caplog, logging.ERROR, 'broker execution replay is NOT complete')
        assert 'the order tracker could not read order 17' in said
        assert f'That will not be enough here, and a replay cannot clear the rest: {STORED_TWICE}' in said
    finally:
        trader.order_tracker.close(timeout=2)


@pytest.mark.asyncio
async def test_the_error_for_an_unread_order_is_unchanged_where_nothing_is_stored_twice(caplog):
    trader = _trader(OrderLifecycleTracker(None))
    trader.client.ib.trades = lambda: [unreadable_order()]
    try:
        with caplog.at_level(logging.DEBUG):
            assert await trader._replay_broker_executions() is True
        said, = _said(caplog, logging.ERROR, 'broker execution replay is NOT complete')
        assert said.endswith('until a replay has read every order the broker lists (retried every 30s)')
        assert _said(caplog, logging.WARNING, 'did NOT acknowledge it') == []
    finally:
        trader.order_tracker.close(timeout=1)


# ═════════════════════════════════════════════════════════════════════════════════════════════
# 3. `mmr verify` and `mmr status`
# ═════════════════════════════════════════════════════════════════════════════════════════════

TWO_ROWS_BLOCK = {'healthy': False, 'replay_required': True, 'replay_cannot_clear': True, 'error': STORED_TWICE}


@pytest.mark.parametrize('block, status, fragments', [
    ({'healthy': True, 'replay_required': False, 'replay_cannot_clear': False, 'error': ''}, 'PASS', ['healthy']),
    (TWO_ROWS_BLOCK, 'FAIL', [STORED_TWICE, 'cannot open a position', 'exits and cancels are served',
                              "a replay of the broker's executions cannot clear this"]),
    ({'healthy': False, 'replay_required': True, 'replay_cannot_clear': False, 'error': 'disk I/O error'},
     'FAIL', ['disk I/O error', 'cannot open a position']),
    ({'healthy': False, 'replay_required': True, 'replay_cannot_clear': False, 'error': ''},
     'WARN', ['is not confirmed yet', 'retries it every 30 s']),
    ({'healthy': False, 'replay_required': False, 'replay_cannot_clear': False, 'error': ''},
     'WARN', ['order submissions are waiting to be recorded']),
])
def test_verify_has_a_row_for_the_execution_journal(monkeypatch, tmp_path, block, status, fragments):
    from test_gateway_recovery_cli import _checks
    checks = _checks(monkeypatch, tmp_path, {'ib_connected': True, 'ib_upstream_connected': True,
                                             'execution_journal': block})
    row, = [row for row in checks if row['check'] == 'execution_journal']
    assert row['status'] == status and all(fragment in row['detail'] for fragment in fragments), row
    if status != 'FAIL':
        assert 'cannot clear' not in row['detail']
    assert mmr_cli.execution_journal_row(block) == (row['status'], row['detail'])


@pytest.mark.parametrize('stated', [{}, {'execution_journal': None}, {'execution_journal': 'degraded'}])
def test_verify_has_no_such_row_for_a_service_that_states_none(monkeypatch, tmp_path, stated):
    from test_gateway_recovery_cli import _checks
    checks = _checks(monkeypatch, tmp_path, {'ib_connected': True, 'ib_upstream_connected': True, **stated})
    assert [row for row in checks if row['check'] == 'execution_journal'] == []


def _status(monkeypatch, capsys, service_status, argv=('status',), connected=True):
    """`mmr status` as the CLI runs it: the parser, the dispatcher, the console."""
    monkeypatch.delenv('MMR_ROLE', raising=False)
    monkeypatch.setattr(mmr_cli, '_json_mode', mmr_cli._json_mode)      # dispatch leaves --json behind
    mmr = Mock()
    mmr.status.return_value = {'connected': True, 'account': 'DUM000001', 'positions': 0} if connected else {
        'connected': False}
    if isinstance(service_status, Exception):
        mmr.link_status.side_effect = service_status
    else:
        mmr.link_status.return_value = service_status       # MMR.link_status: the service's own status, or None
    assert mmr_cli.dispatch(mmr, mmr_cli.build_parser().parse_args(list(argv))) is True
    captured = capsys.readouterr()
    return mmr, ' '.join(captured.out.split())


def test_mmr_status_says_why_the_execution_journal_is_not_healthy(monkeypatch, capsys):
    _mmr, out = _status(monkeypatch, capsys, {'execution_journal': TWO_ROWS_BLOCK})
    assert 'NOT healthy' in out and 'Execution journal:' in out
    for fragment in ('order 17 of client 7 is stored twice', 'cannot open a position',
                     'exits and cancels are served', 'cannot clear this'):
        assert fragment in out, out


def test_mmr_status_shows_a_healthy_execution_journal_in_its_table_and_prints_nothing_more(monkeypatch, capsys):
    _mmr, out = _status(monkeypatch, capsys, {'execution_journal': {
        'healthy': True, 'replay_required': False, 'replay_cannot_clear': False, 'error': ''}})
    assert 'execution_journal' in out and 'healthy' in out
    assert 'NOT healthy' not in out and 'Execution journal:' not in out


def test_mmr_status_json_carries_the_block(monkeypatch, capsys):
    _mmr, out = _status(monkeypatch, capsys, {'execution_journal': TWO_ROWS_BLOCK}, argv=('--json', 'status'))
    document = json.loads(out)
    found = document.get('execution_journal') or (document.get('data') or {}).get('execution_journal')
    assert found == TWO_ROWS_BLOCK, document


@pytest.mark.parametrize('service_status', [{}, {'execution_journal': 'degraded'}, None,
                                            TimeoutError('trader_service did not answer')])
def test_mmr_status_is_as_it_was_for_a_service_that_states_none(monkeypatch, capsys, service_status):
    _mmr, out = _status(monkeypatch, capsys, service_status)
    assert 'execution_journal' not in out and 'Execution journal' not in out and 'positions' in out


def test_mmr_status_does_not_ask_a_trader_service_it_could_not_reach(monkeypatch, capsys):
    mmr, out = _status(monkeypatch, capsys, {'execution_journal': TWO_ROWS_BLOCK}, connected=False)
    mmr.link_status.assert_not_called()
    assert 'Execution journal' not in out
