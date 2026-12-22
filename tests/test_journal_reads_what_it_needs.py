"""The order journal's history grows for ever; what is asked of it every
second must not grow with it (TRADER-6, review of 2026-12-22).

Every open stop asks for its own execution receipts once a second, and the
delivery thread asks what it still owes the event store. Both read, and the
first decoded, every row there ever was.
"""
import json
import time
from types import SimpleNamespace

import pytest

from trader.trading import order_lifecycle
from trader.trading.order_lifecycle import OrderLifecycleTracker


class Ledger:
    """An event store that writes down what it is handed, in order."""

    def __init__(self, path):
        self.duckdb_path = path
        self.seen = []

    def append_once(self, event, identity):
        self.seen.append(identity)


@pytest.fixture
def tracker(tmp_path):
    built = OrderLifecycleTracker(Ledger(str(tmp_path / 'mmr.duckdb')))
    yield built
    built.close(timeout=5)


def _receipt(tracker, order_id, name):
    with tracker._journal.transaction() as conn:
        conn.execute('INSERT INTO broker_execution_receipts VALUES (?, ?)',
                     [name, json.dumps(dict(execId=name, orderId=order_id, shares=1.0))])


def test_only_the_receipts_asked_for_are_decoded(tracker, monkeypatch):
    for index in range(40):
        _receipt(tracker, 100 + index % 20, f'exec-{index}')
    decoded = []
    monkeypatch.setattr(order_lifecycle, 'json', SimpleNamespace(
        dumps=json.dumps, loads=lambda text: decoded.append(text) or json.loads(text)))
    found = tracker.execution_receipts([103, 107, 999])
    assert [row['execId'] for row in found] == ['exec-3', 'exec-7', 'exec-23', 'exec-27']
    assert len(decoded) == 4
    assert tracker.execution_receipts([]) == []
    assert len(tracker.execution_receipts()) == 40


def test_events_owed_are_delivered_in_the_order_they_were_written(tracker):
    """Not in the order of their identities: a proposal's events are told
    apart by their sequence in the event store."""
    written = ['z:submitted', 'm:fill', 'a:submitted', 'k:dead', 'b:fill']
    payload = json.dumps(dict(event_type='ORDER_FILLED', timestamp='2026-12-22T00:00:00+00:00', strategy_name='s',
                              conid=1, symbol='AMD', action='BUY', quantity=1.0, price=1.0, order_id=1,
                              metadata={}))
    payload = payload.replace('ORDER_FILLED', order_lifecycle.EventType.ORDER_FILLED.value)
    with tracker._journal.transaction() as conn:
        conn.execute("INSERT INTO broker_event_outbox VALUES ('0:old', ?, 1)", [payload])
        for identity in written:
            conn.execute('INSERT INTO broker_event_outbox(identity, payload) VALUES (?, ?)', [identity, payload])
    # The tracker's own thread delivers, and is the only one that does: a call
    # of _deliver() beside it hands an event over twice.
    tracker._delivery_wake.set()
    until = time.monotonic() + 30
    while tracker._pending_outbox() and time.monotonic() < until:
        time.sleep(0.01)
    assert tracker._event_store.seen == written
    assert not tracker._pending_outbox()


@pytest.mark.parametrize('query', [
    'SELECT 1 FROM broker_event_outbox WHERE delivered=0 LIMIT 1',
    'SELECT identity, payload FROM broker_event_outbox WHERE delivered=0 ORDER BY rowid LIMIT 128',
])
def test_what_is_owed_is_found_without_reading_what_was_delivered(tracker, query):
    with tracker._journal.transaction() as conn:
        plan = ' '.join(str(row['detail']) for row in conn.execute('EXPLAIN QUERY PLAN ' + query))
    assert 'outbox_owed' in plan and 'TEMP B-TREE' not in plan, plan
