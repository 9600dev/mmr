"""The other automatic release by absence needs its record too (BUG-38, rule 5).

Owner decision 17b (2026-12-13): "an automatic release needs its audit row"
(the question behind it: "when the row cannot be written the shares stay
reserved"). The server retires a reservation on its ABSENCE from the broker's
view in two cases. The send this session never saw (``phantom-own-session``)
is pinned in tests/test_phantom_settlement_audit.py and tests/invariants/
test_order_journal_model.py. This file holds the second: a claim recorded
before reservations carried their instrument, under this client id, absent
after the replay (``legacy-own-client-absent-after-replay``). It used to be
retired through ``settle_reservations`` with no audit row, and released in
memory even when that write raised.

Everything here runs the real Trader, coordinator, tracker and SQLite journal
of tests/review/test_review_order_contract.py with the clock injected.
"""
import contextlib
import time

import pytest

import trader.data.server_order_journal as journal_module
from review.test_review_order_contract import _coordinated_trader, _stock
from trader.trading import trading_runtime

T0 = 1_800_000_000.0
CLIENT_ID = 7
OUTAGES = ['the-audit-write-fails', 'the-journal-cannot-be-reached']


class _Clock:
    def __init__(self, now):
        self.now = now

    def time(self):
        return self.now

    def __getattr__(self, name):
        return getattr(time, name)


@pytest.fixture
def clock(monkeypatch):
    clock = _Clock(T0)
    monkeypatch.setattr(trading_runtime, 'time', clock)
    monkeypatch.setattr(journal_module, 'time', clock)
    return clock


@pytest.fixture
def make_server(tmp_path, clock):
    """Each call is a new trader_service process over the same journal file."""
    servers = []

    def make(held=40):
        server = _coordinated_trader(tmp_path, held=held)
        sequence = iter(range(1 + 100 * len(servers), 100 + 100 * len(servers)))
        server.client.ib.client.getReqId = lambda: next(sequence)
        server.client.ib.trades = lambda: []            # ib_async holds no Trade of its own
        server._ib_upstream_connected = True            # status() reads these
        server._ib_upstream_error = ''
        server.data = None
        servers.append(server)
        return server

    yield make
    for server in servers:
        server.order_tracker.close(timeout=1)
        journal = getattr(server, '_server_order_journal', None)
        if journal is not None:
            journal.journal.close()


@pytest.fixture
def server(make_server):
    return make_server()


def _raising(error):
    def fail(*args, **kwargs):
        raise error
    return fail


@contextlib.contextmanager
def _outage(server, kind):
    """The two ways the journal fails to take a record: its audit write
    raises (reads still answer), or it cannot be reached at all (the
    process's own census answers the capacity question)."""
    journal = server.server_order_journal()
    with pytest.MonkeyPatch.context() as patch:
        if kind == 'the-audit-write-fails':
            patch.setattr(journal, 'record_settlement', _raising(OSError('database is locked')))
        else:
            patch.setattr(server, 'server_order_journal', _raising(OSError('sidecar unavailable')))
        yield journal


def _close(server, intent='independent-close', quantity=40):
    return server.place_expressive_order(
        _stock(), 'SELL', quantity, {'order_type': 'LIMIT', 'limit_price': 9.5}, client_intent_id=intent)


LEGACY = 'legacy-own-client-absent-after-replay'


def _legacy_claim(server):
    """A claim migrated from before scopes existed: a physical identity under
    this client id and nothing else."""
    journal = server.server_order_journal()
    journal.claim('legacy', 'old-payload', server.ib_account)
    journal.reserve_order('legacy', 17, CLIENT_ID)
    journal.finish('legacy', 'SUBMITTED')
    return journal


@pytest.mark.asyncio
async def test_a_legacy_claim_absent_after_the_replay_is_retired_together_with_its_record(server, clock):
    journal = _legacy_claim(server)
    server._execution_replay_completed_epoch = clock.now - 10

    assert await server.unobserved_reduction_quantity(_stock(), 'SELL') == 0

    audit, = journal.settlements(server.ib_account)
    assert (audit['intent_id'], audit['client_id'], audit['order_id']) == ('legacy', CLIENT_ID, 17)
    assert audit['actor'] == 'trader_service:automatic' and audit['reason'].startswith(LEGACY)
    assert audit['evidence'] == dict(rule=LEGACY, reserved_at=T0, replay_completed_epoch=T0 - 10,
                                     client_id=CLIENT_ID, boot_id=trading_runtime._BOOT_ID)
    assert journal.reservations(server.ib_account) == []
    assert await server.unobserved_reduction_quantity(_stock(), 'SELL') == 0
    assert len(journal.settlements(server.ib_account)) == 1, 'retired once'
    assert (await _close(server)).is_success()


@pytest.mark.asyncio
@pytest.mark.parametrize('outage', OUTAGES)
async def test_a_legacy_claim_whose_retirement_cannot_be_recorded_keeps_reserving(server, clock, outage):
    """A claim with no scope of its own reserves on every instrument, as it
    did before the replay: no record, no release, on that evaluation and on
    the next. The first evaluation that can write retires it, once."""
    journal = _legacy_claim(server)
    server._execution_history_ready = False                # the census is filled before the replay completes
    with pytest.raises(RuntimeError, match='until the broker open-order and execution replay completes'):
        await server.unobserved_reduction_quantity(_stock(), 'SELL')
    server._execution_history_ready = True

    with _outage(server, outage):
        for _ in range(2):
            with pytest.raises(RuntimeError, match='^UNKNOWN: legacy competing order has no proven instrument or '
                                                   'direction .*its retirement could not be recorded'):
                await server.unobserved_reduction_quantity(_stock(), 'SELL')
        close = await _close(server)
        census = await server.list_order_reservations()

    assert not close.is_success() and not server.placed, 'an exit went out on a release with no record'
    assert [(row['intent_id'], row['settled']) for row in census] == [('legacy', False)]
    assert journal.settlements(server.ib_account) == []
    assert [row['settled'] for row in journal.reservations(server.ib_account)] == [0]
    assert server.status()['unsettled_reservations'] == 1

    assert await server.unobserved_reduction_quantity(_stock(), 'SELL') == 0
    audit, = journal.settlements(server.ib_account)
    assert audit['reason'].startswith(LEGACY) and audit['evidence']['rule'] == LEGACY
    assert (await _close(server, 'after-the-outage')).is_success()
