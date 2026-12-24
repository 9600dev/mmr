"""Only fixed, successful, current reads can bypass the one-shot CLI."""
import contextlib
import json
import os
import socket
import sys
import threading
import time
from types import SimpleNamespace
from unittest.mock import Mock

import pandas as pd
import pytest

from trader import cli_reports as wire
from trader import report_worker as worker


@pytest.mark.parametrize('command', [
    'session set base 500', 'session reset', 'proposals expire', 'proposals --all',
    'proposals --limit -2', 'proposals --limit +2', 'proposals --limit 0', 'proposals --limit bad',
    'proposals --limit 1 --all', 'strategies disable x', 'strat reload', 'u add foo F', 'data download',
    'session --debug', 'data summary --help', 'portfolio-risk --bad', 'approve 1', 'close F', 'orders',
])
def test_ineligible_commands_always_use_normal_cli(command):
    assert wire.report_name(['--json', *command.split()]) is None


def test_only_plain_json_in_the_default_container(monkeypatch):
    monkeypatch.setattr(wire.sys, 'platform', 'linux')
    monkeypatch.setattr(wire.os.path, 'exists', lambda p: p == '/.dockerenv')
    assert wire.default_install({})
    for name in ['MMR_ROLE', 'MMR_PYTEST', 'MMR_CONFIG_DIR', 'TRADER_CONFIG', 'MMR_ROOT', 'MMR_DB_TIMINGS',
                 'MMR_CONNECT_PROBE_S', 'MMR_DILL_STRICT', 'MMR_NO_REPORT_WORKER', 'MMR_ALLOW_HOST_DB']:
        assert not wire.default_install({name: '1'})
    assert not wire.default_install({'MMR_ROLE': ''})
    assert not wire.report_name(['session'])
    assert wire.report_name(['--json', 'proposals', '--limit', '500']) == 'pending'
    assert wire.report_name(['--json', 'u', 'list']) == 'universes'
    assert wire.report_name(['--json', 'universe', 'list']) == 'universes'
    assert wire.report_name(['--json', 'data', 'summary']) == 'history'
    assert wire.report_name(['--json', 'strategies']) == 'strategies'
    assert wire.report_name(['--json', 'prisk']) == 'risk'


def test_only_the_empty_book_skips_proposal_handling(monkeypatch):
    monkeypatch.setattr(worker.Container, 'instance', lambda: SimpleNamespace(config=lambda: {'duckdb_path': 'x'}))
    count = Mock(side_effect=[0, 1, 0])
    monkeypatch.setattr(worker, 'pending_count', count)
    client = Mock(side_effect=AssertionError('no broker call for a local listing'))
    assert json.loads(worker.render('pending', client)) == {'data': [], 'title': 'Proposals (PENDING)'}
    assert worker.render('pending', client) is None
    assert worker.render('pending', client)
    assert count.call_count == 3


def test_current_session_only_and_upstream_required():
    view = Mock()
    service = view._rpc.rpc.return_value
    service.get_status.return_value = {'ib_upstream_connected': True}
    view.session_status.side_effect = [{'portfolio': {'rpc_errors': [], 'value': i}} for i in (10, 11)]
    for i in (10, 11):
        answer = json.loads(worker.render('session', lambda: view))
        assert answer['data']['portfolio']['value'] == i
    view.session_status.side_effect = [{'portfolio': {'rpc_errors': ['busy']}}]
    assert worker.render('session', lambda: view) is None
    service.get_status.return_value = {'ib_upstream_connected': False}
    assert worker.render('risk', lambda: view) is None
    view.risk_report.assert_not_called()


def test_empty_strategy_roster_defers_to_cli_and_replies_are_strict_json(monkeypatch):
    view = Mock()
    view._rpc.rpc.return_value.get_status.return_value = {'ib_upstream_connected': True}
    view.strategies.return_value = pd.DataFrame()
    assert worker.render('strategies', lambda: view) is None
    view.risk_report.return_value = {'value': float('nan')}
    assert json.loads(worker.render('risk', lambda: view))['data'] == {'value': None}


def test_connection_reuse_is_thread_local_and_does_not_share_sdk_views(monkeypatch):
    connected = []

    class SDK:
        def __init__(self, **_):
            self.positions = []

        def connect(self, probe):
            assert probe
            self._client = Mock()
            connected.append(self._client)

        @property
        def _rpc(self):
            return self._client

    monkeypatch.setattr(worker, 'MMR', SDK)
    reports = worker.Reports(None, None)
    a = reports.client()
    a.positions.append('earlier')
    b = reports.client()
    assert b is not a and not b.positions and a._client is b._client
    other = threading.Thread(target=reports.client)
    other.start()
    other.join()
    assert len(connected) == 2 and connected[0] is not connected[1]
    reports.close()
    for connection in connected:
        connection.close.assert_called_once()


@pytest.fixture
def local_wire(monkeypatch, tmp_path):
    # A socket from the OS, scoped to this test, including on macOS.
    listener = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    sock_path = str(tmp_path / 'r')
    if len(sock_path.encode()) > 100:
        sock_path = f'/tmp/mmr-test-{os.getpid()}-{id(listener)}'
    listener.bind(sock_path)
    listener.listen(1)
    listener.settimeout(2)
    monkeypatch.setattr(wire, 'ADDRESS', sock_path)
    monkeypatch.setattr(wire, 'default_install', lambda _: True)
    if sys.platform != 'linux':
        monkeypatch.setattr(wire, 'same_user', lambda _: True)
    try:
        yield listener
    finally:
        listener.close()
        os.unlink(sock_path)


def _exchange(listener, handle):
    errors = []

    def answer():
        try:
            with listener.accept()[0] as peer:
                handle(peer)
        except Exception as exc:
            errors.append(exc)

    thread = threading.Thread(target=answer)
    thread.start()
    result = wire.request(['--json', 'session'], {})
    thread.join(timeout=3)
    assert not thread.is_alive() and not errors
    return result


def test_real_socket_freshness_and_config_change(local_wire, tmp_path, monkeypatch):
    path = tmp_path / 'trader.yaml'
    path.write_text('first')
    reports = worker.Reports(path, worker._version(path))
    payload = json.dumps({'title': 'Session Status', 'data': {'large': 'x' * 200000}})
    monkeypatch.setattr(worker, 'render', lambda key, _: payload if key == 'session' else None)
    assert _exchange(local_wire, reports.respond) == payload

    def changed(*_):
        path.write_text('new configuration')
        return payload

    monkeypatch.setattr(worker, 'render', changed)
    assert _exchange(local_wire, reports.respond) is None
    monkeypatch.setattr(worker, 'render', lambda *_: pytest.fail('stale config'))
    assert _exchange(local_wire, reports.respond) is None


def _sync_a_module(monkeypatch, tmp_path):
    """What `./docker.sh -s` does to a running worker: a loaded file is replaced, its old
    modification time kept (docker cp keeps it)."""
    path = tmp_path / 'synced.py'
    path.write_text('NEW = 1')
    os.utime(path, (1, 1))
    monkeypatch.setitem(sys.modules, 'trader.synced', SimpleNamespace(__file__=str(path)))


def test_a_worker_whose_code_was_replaced_answers_nothing_more(local_wire, tmp_path, monkeypatch):
    path = tmp_path / 'trader.yaml'
    path.write_text('first')
    reports = worker.Reports(path, worker._version(path))
    payload = json.dumps({'title': 'Session Status', 'data': {}})
    monkeypatch.setattr(worker, 'render', lambda *_: payload)
    assert _exchange(local_wire, reports.respond) == payload
    _sync_a_module(monkeypatch, tmp_path)
    assert _exchange(local_wire, reports.respond) is None      # the caller runs the new code itself


def test_a_replaced_file_that_is_gone_counts_as_changed(monkeypatch, tmp_path):
    assert not worker._code_changed()
    monkeypatch.setitem(sys.modules, 'trader.gone', SimpleNamespace(__file__=str(tmp_path / 'gone.py')))
    assert worker._code_changed()


def test_the_worker_starts_again_on_the_new_code(local_wire, tmp_path, monkeypatch):
    """In the same process: five exits in a row would open the supervisor's circuit-breaker."""
    path = tmp_path / 'trader.yaml'
    path.write_text('first')
    monkeypatch.setattr(worker.Container, 'create', Mock())
    monkeypatch.setattr(worker, 'render', lambda *_: json.dumps({'title': 'Session Status', 'data': {}}))
    _sync_a_module(monkeypatch, tmp_path)
    serving = threading.Thread(target=worker.serve, args=(local_wire, path), daemon=True)
    serving.start()
    assert wire.request(['--json', 'session'], {}) is None
    serving.join(timeout=3)
    assert not serving.is_alive()

    started_again = Mock()
    monkeypatch.setattr(worker, 'serve', Mock())
    monkeypatch.setattr(worker.socket, 'socket', Mock(return_value=Mock(__enter__=Mock(), __exit__=Mock(return_value=None))))
    monkeypatch.setattr(worker, 'command_line_logging', Mock())
    monkeypatch.setattr(worker.logging, 'disable', Mock())
    monkeypatch.setattr(worker.os, 'execv', started_again)
    worker.main()
    started_again.assert_called_once_with(sys.executable, [sys.executable, '-m', 'trader.report_worker'])


@pytest.mark.parametrize('payload', [b'incomplete', b'broken\n', b'[]\n', b'{"title":"Wrong","data":{}}\n',
                                     b'{"title":"Session Status","data":[]}\n', b'\xff\n'])
def test_invalid_reply_never_appears_on_stdout(local_wire, capsys, payload):
    def answer(peer):
        assert peer.recv(32) == b'session'
        peer.sendall(payload)
    assert _exchange(local_wire, answer) is None
    assert not capsys.readouterr().out


def test_unknown_request_and_wrong_peer_are_refused(tmp_path, monkeypatch):
    path = tmp_path / 'trader.yaml'
    path.touch()
    reports = worker.Reports(path, worker._version(path))
    render = Mock()
    monkeypatch.setattr(worker, 'render', render)
    for uid_ok, key in [(True, b'approve'), (False, b'session')]:
        monkeypatch.setattr(wire, 'same_user', lambda peer: uid_ok)
        server, client = socket.socketpair()
        with client:
            client.sendall(key)
            client.shutdown(socket.SHUT_WR)
            reports.respond(server)
    render.assert_not_called()


def _crowd(listener, path, callers, **bounds):
    """How many of so many callers at the same moment are answered, and when the last of them knew."""
    listener.listen(64)
    listener.settimeout(None)

    def serving():
        with contextlib.suppress(OSError):                   # the fixture closes the socket under it
            worker.serve(listener, path, **bounds)
    threading.Thread(target=serving, daemon=True).start()
    answers, began = [], time.monotonic()
    threads = [threading.Thread(target=lambda: answers.append(wire.request(['--json', 'session'], {}))) for _ in range(callers)]
    for each in threads:
        each.start()
    for each in threads:
        each.join(5)
    return sum(answer is not None for answer in answers), len(answers), time.monotonic() - began


def test_a_crowd_waits_a_moment_and_is_not_sent_to_start_a_process_each(local_wire, tmp_path, monkeypatch):
    path = tmp_path / 'trader.yaml'
    path.write_text('first')
    monkeypatch.setattr(worker.Container, 'create', Mock())
    monkeypatch.setattr(worker, 'render', lambda *_: time.sleep(0.01) or json.dumps({'title': 'Session Status', 'data': {}}))
    answered, asked, _took = _crowd(local_wire, path, 48)
    assert answered == asked == 48


def test_who_waited_too_long_is_sent_away_and_costs_nothing(local_wire, tmp_path, monkeypatch):
    path, rendered = tmp_path / 'trader.yaml', []
    path.write_text('first')
    monkeypatch.setattr(worker.Container, 'create', Mock())
    monkeypatch.setattr(worker, 'render', lambda *_: rendered.append(1) or time.sleep(0.5) or json.dumps({'title': 'Session Status', 'data': {}}))
    answered, asked, took = _crowd(local_wire, path, 24, workers=2, waiting=10)
    assert asked == 24 and 2 <= answered <= len(rendered) <= 6 and took < wire.TIMEOUT + 1
