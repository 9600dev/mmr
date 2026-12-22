"""Bounded display reads and the separation of broker and database work."""
import asyncio
import json
from types import SimpleNamespace
from unittest.mock import Mock

import duckdb
import pytest

from trader.data.duckdb_store import DatabaseBusyError, DuckDBConnection, DuckDBDataStore
from trader.data.position_groups import PositionGroupStore
from trader.data.proposal_store import ProposalStore
from trader.data.universe import Universe, UniverseAccessor
from trader.messaging.trader_service_api import TraderServiceApi
from trader.sdk import MMR
from trader.trading.proposal import TradeProposal


def test_timing_is_optional_and_contains_no_paths_sql_or_payloads(tmp_path, monkeypatch, capsys):
    monkeypatch.delenv('MMR_DB_TIMINGS', raising=False)
    db = DuckDBConnection.get_instance(str(tmp_path / 'private.duckdb'))
    db.execute('CREATE TABLE confidential (x VARCHAR)')
    assert 'MMR_DB_TIMING' not in capsys.readouterr().err

    monkeypatch.setenv('MMR_DB_TIMINGS', '1')
    real = duckdb.connect
    attempts = []

    def held_once(*args, **kwargs):
        attempts.append(kwargs)
        if len(attempts) == 1:
            raise duckdb.IOException('Could not set lock on file "private.duckdb": Conflicting lock is held')
        return real(*args, **kwargs)

    monkeypatch.setattr(duckdb, 'connect', held_once)
    assert db.read_report('SELECT ? AS confidential', ['secret']) == [('secret',)]
    with pytest.raises(duckdb.Error):
        db.read_report("INSERT INTO confidential VALUES ('secret')")
    assert all(a == {'read_only': True} for a in attempts)
    output = capsys.readouterr()
    assert not output.out
    assert all(word not in output.err for word in ('private.duckdb', 'secret', 'confidential', 'SELECT', 'INSERT'))
    good, bad = [json.loads(line.removeprefix('MMR_DB_TIMING ')) for line in output.err.splitlines()]
    assert good['ok'] and good['retries'] == 1 and good['backoff_ms'] > 0
    assert good['operation'] == test_timing_is_optional_and_contains_no_paths_sql_or_payloads.__name__
    assert not bad['ok'] and 'rollback_ms' in bad
    for row in (good, bad):
        assert {'lock_ms', 'open_ms', 'begin_ms', 'callback_ms', 'close_ms', 'total_ms'} <= row.keys()


def test_a_busy_report_cannot_return_an_empty_book_or_block_indefinitely(tmp_path, monkeypatch):
    db = DuckDBConnection.get_instance(str(tmp_path / 'busy.duckdb'))
    with db._lock, pytest.raises(DatabaseBusyError, match='local'):
        db.read_report('SELECT 1', max_wait_s=0)
    monkeypatch.setattr(duckdb, 'connect', Mock(side_effect=duckdb.IOException('Could not set lock on file')))
    with pytest.raises(DatabaseBusyError, match='report'):
        db.read_report('SELECT 1', max_wait_s=0)


def test_reading_an_uninitialized_catalogue_does_not_create_or_migrate_it(tmp_path):
    path = tmp_path / 'uninitialized.duckdb'
    catalogue = UniverseAccessor(str(path), 'Universes', report=True)
    history = DuckDBDataStore(str(path), report=True)
    assert catalogue.get_all() == [] and history.series_summary().empty
    assert not path.exists()
    db = DuckDBConnection.get_instance(str(path))
    db.execute('CREATE TABLE other (value INTEGER)')
    assert catalogue.get_all() == [] and history.series_summary().empty
    assert db.read_report('SHOW TABLES') == [('other',)]
    db.execute('CREATE TABLE object_store (wrong VARCHAR)')
    with pytest.raises(duckdb.Error):
        catalogue.get_all()


def test_one_snapshot_per_catalogue_and_per_group_listing(tmp_path, monkeypatch):
    path = str(tmp_path / 'main.duckdb')
    writer = UniverseAccessor(path, 'Universes')
    for name in ('portfolio', 'zz', 'ASX', '_hidden', 'NASDAQ', 'aa'):
        writer.update(Universe(name, []))
    groups = PositionGroupStore(path)
    groups.create_group('empty')
    groups.create_group('watch')
    for symbol in ('ZZ', 'AA'):
        groups.add_member('watch', symbol)
    calls = []
    real = groups.db.execute_atomic

    def tracked(fn, **kwargs):
        calls.append(kwargs['read_only'])
        return real(fn, **kwargs)

    monkeypatch.setattr(groups.db, 'execute_atomic', tracked)
    names = UniverseAccessor(path, 'Universes', report=True).list_universes_count()
    assert list(names) == ['NASDAQ', 'ASX', 'portfolio', 'aa', 'zz']
    rows = PositionGroupStore(path, report=True).list_groups()
    assert [(g.name, g.members) for g in rows] == [('empty', []), ('watch', ['AA', 'ZZ'])]
    assert calls == [True, True]


def _client(remote, store):
    mmr = MMR.__new__(MMR)
    mmr._client = SimpleNamespace(is_setup=True, rpc=lambda **kwargs: remote)
    mmr.portfolio = lambda: None
    mmr._proposal_store = store
    return mmr


def test_session_and_sizing_count_all_pending_amounts_including_older_rows(tmp_path):
    path = str(tmp_path / 'proposals.duckdb')
    store = ProposalStore(path)
    store.add(TradeProposal('OLD', 'BUY', amount=123.25))
    for _ in range(51):
        store.add(TradeProposal('SMALL', 'BUY', amount=10.5))
    store.add(TradeProposal('SHARES', 'BUY', quantity=2))
    rejected = store.add(TradeProposal('REJECTED', 'BUY', amount=100000))
    assert store.try_transition(rejected, 'PENDING', 'REJECTED')
    service = TraderServiceApi(SimpleNamespace(duckdb_path=path))
    total = asyncio.run(service.get_pending_proposal_value())
    assert total == 123.25 + 51 * 10.5
    remote = SimpleNamespace(get_account_values=lambda: {}, get_pending_proposal_value=lambda: total)
    local = Mock(return_value=store)
    mmr = _client(remote, local)
    report = mmr._portfolio_state_with_currencies(reporting=True)[0]
    assert not report.rpc_errors and report.pending_proposal_value == total
    local.assert_not_called()
    assert mmr._portfolio_state_with_currencies()[0].pending_proposal_value == total
    local.assert_called_once()
    del remote.get_pending_proposal_value
    assert mmr._portfolio_state_with_currencies(reporting=True)[0].pending_proposal_value == total


def test_a_failed_session_rpc_is_visible_and_does_not_read_a_different_book():
    remote = SimpleNamespace(get_account_values=lambda: {},
                             get_pending_proposal_value=Mock(side_effect=DatabaseBusyError('held')))
    local = Mock()
    state = _client(remote, local)._portfolio_state_with_currencies(reporting=True)[0]
    assert state.rpc_errors == ['proposal_store: DatabaseBusyError: held']
    local.assert_not_called()


@pytest.mark.parametrize('down', [ConnectionError('trader_service is not reachable'),
                                  TimeoutError('RPC get_pending_proposal_value timed out after 5s')])
def test_with_the_service_down_the_session_reads_the_local_proposals(tmp_path, down):
    """`mmr session` needs no service: the pending amount read 0 while a proposal for 5,000
    waited in the store beside it. (RECENT-4, review of 2026-12-22)"""
    store = ProposalStore(str(tmp_path / 'proposals.duckdb'))
    store.add(TradeProposal('AMD', 'BUY', amount=5_000.0))
    remote = SimpleNamespace(get_account_values=Mock(side_effect=down),
                             get_pending_proposal_value=Mock(side_effect=down))
    state = _client(remote, lambda: store)._portfolio_state_with_currencies(reporting=True)[0]
    assert state.pending_proposal_value == 5_000.0
    assert not [error for error in state.rpc_errors if error.startswith('proposal_store')]


def test_universe_shortcut_only_uses_a_connected_local_service_in_the_selected_container(monkeypatch):
    from unittest.mock import AsyncMock
    from trader import cli_front
    from trader.container import Container

    argv = ['--json', 'u', 'list']
    config = {'zmq_rpc_server_address': 'localhost', 'zmq_rpc_server_port': 1}
    monkeypatch.setattr(Container, 'instance', classmethod(lambda cls: SimpleNamespace(config=lambda: config)))
    factory = Mock()
    monkeypatch.setattr('trader.messaging.clientserver.RPCClient', factory)
    client = factory.return_value
    client.connect = AsyncMock()
    client.wait_ready.return_value = True
    rpc = client.rpc.return_value
    rpc.get_status.return_value = {'ib_upstream_connected': True}
    monkeypatch.setattr(cli_front.os.path, 'exists', lambda p: False)
    assert cli_front._simple_read(argv, {}) is None
    monkeypatch.setattr(cli_front.os.path, 'exists', lambda p: p == '/.dockerenv')
    for var in ('MMR_ROLE', 'MMR_PYTEST', 'MMR_CONFIG_DIR', 'MMR_ALLOW_HOST_DB', 'TRADER_CONFIG'):
        assert cli_front._simple_read(argv, {var: '1'}) is None
    for extra in [argv + ['--debug'], ['--json', 'u', 'delete'], ['--json', 'u', 'show']]:
        assert cli_front._simple_read(extra, {}) is None
    config['zmq_rpc_server_address'] = 'other'
    assert cli_front._simple_read(argv, {}) is None
    factory.assert_not_called()
    config['zmq_rpc_server_address'] = 'localhost'
    for bad in [None, [], {'a': False}, {'a': -1}]:
        rpc.get_universes.return_value = bad
        assert cli_front._simple_read(argv, {}) is None
    rpc.get_universes.return_value = {'us': 2, 'empty': 0}
    for alias in ('u', 'universe'):
        assert json.loads(cli_front._simple_read(['--json', alias, 'list'], {})) == {
            'data': {'us': 2, 'empty': 0}, 'title': 'Universes'}
    rpc.get_universes.side_effect = TimeoutError()
    assert cli_front._simple_read(argv, {}) is None
