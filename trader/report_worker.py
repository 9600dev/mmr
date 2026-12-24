"""Optional Docker helper for local CLI reads. No general dispatcher or writes.

Each thread owns one RPC connection. Every request gets a fresh SDK view so
that position maps, proposals, prices and reports never survive a request.
Slow reads get a bounded number of slots and never run on a broker thread.
"""
import logging
import os
import socket
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

_STARTED = time.time()    # before the imports below: see _code_changed

from trader import cli_reports as wire
from trader import mmr_cli as cli
from trader.common.logging_helper import command_line_logging
from trader.container import Container
from trader.data.proposal_store import pending_count
from trader.sdk import MMR


def _version(path):
    info = path.stat()
    return info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns


def _code_changed():
    """Has a ``trader`` file this process runs been replaced since it started?

    `./docker.sh -s` does that under a running worker, which would go on
    answering with the code it loaded. The change time and not the modification
    time: a copy into a container keeps the latter."""
    for name, module in list(sys.modules.items()):
        if name != '__main__' and name.partition('.')[0] != 'trader':
            continue
        path = getattr(module, '__file__', None)
        try:
            if path and os.stat(path).st_ctime > _STARTED:
                return True
        except OSError:
            return True
    return False


def render(key, client):
    """Return one JSON document or defer to the CLI for its normal diagnostics."""
    title, _ = wire.REPORTS[key]
    if key == 'history':
        table = cli._data_summary_table(as_json=True)
        return None if table is None else cli._frame_json(table, title)
    if key == 'pending':
        # A nonempty book must take the CLI's normal path, including expiry.
        if pending_count(Container.instance().config()['duckdb_path']) != 0:
            return None
        return cli._frame_json(None, title)

    mmr = client()
    # Keep the CLI's upstream check for risk. A failed probe, a disconnected
    # service or a partial session snapshot all go back to the ordinary CLI.
    status = mmr._rpc.rpc(return_type=dict).get_status()
    if status.get('ib_upstream_connected') is not True:
        return None
    if key == 'session':
        data = mmr.session_status()
        if data['portfolio']['rpc_errors']:
            return None
    elif key == 'risk':
        data = mmr.risk_report()
        from trader.trading.portfolio_risk import NO_STORED_PRICES
        # A check it could not make: the command reads again, unless there is nothing to read.
        if any(NO_STORED_PRICES not in said for said in data.get('unavailable') or ()):
            return None
    elif key == 'universes':
        data = mmr._rpc.rpc(return_type=dict).get_universes()
        if not isinstance(data, dict) or not all(
                isinstance(k, str) and type(v) is int and v >= 0 for k, v in data.items()):
            return None
    elif key == 'strategies':
        table = mmr.strategies()
        if table is None or table.empty:
            return None
        frame, _ = cli._strategy_listing(table)
        return cli._frame_json(frame, title)
    else:
        return None
    return cli._json_dumps({'data': data, 'title': title})


class Reports:
    """One generation of the configuration, with one connection per thread."""

    def __init__(self, path, version):
        self.path = path
        self.version = version
        self.local = threading.local()
        self.clients = set()
        self.lock = threading.Lock()

    def stale(self):
        return _version(self.path) != self.version or _code_changed()

    def client(self):
        view = MMR(timeout=1)
        existing = getattr(self.local, 'connection', None)
        if existing is None:
            view.connect(probe=True)
            self.local.connection = view._rpc
            with self.lock:
                self.clients.add(view._rpc)
        else:
            view._client = existing
        return view

    def close(self):
        # Called only after all worker threads have drained.
        for client in self.clients:
            client.close()
        self.clients.clear()

    def respond(self, peer, came=None):
        with peer:
            try:
                if came is not None and time.monotonic() - came > wire.TIMEOUT / 2:
                    return                  # it is about to give up: it does so now, and the next one is not kept waiting
                peer.settimeout(wire.TIMEOUT)
                if not wire.same_user(peer):
                    return
                with peer.makefile('rb') as stream:
                    key = stream.read(32).decode('ascii')
                if key not in wire.REPORTS or self.stale():
                    return
                document = render(key, self.client)
                if document is None or self.stale():
                    return
                payload = document.encode('utf-8') + b'\n'
                if len(payload) <= wire.MAX_BYTES:
                    peer.sendall(payload)
            except (OSError, UnicodeError):
                # A caller can disappear at any time. No partial document
                # gets printed by the client.
                return
            except Exception as exc:
                logging.warning('CLI report deferred to normal command (%s)', type(exc).__name__)


def serve(listener, path, workers=6, waiting=60):
    """Answer until the code of this process has been replaced on disk."""
    # No unbounded work queue. Overload and a changed config simply defer
    # to the original CLI while the previous generation drains. A report takes
    # 10 ms of this process and the CLI a second of the machine: the seventh
    # of many at once was sent away at once, and 64 `proposals` at the same
    # moment took 9.7 s instead of 1.6 (paper stack, 2026-12-24).
    slots = threading.BoundedSemaphore(workers + waiting)
    while True:
        version = _version(path)
        Container.create(str(path))
        reports = Reports(path, version)
        try:
            with ThreadPoolExecutor(max_workers=workers) as pool:
                while _version(path) == version:
                    peer, _ = listener.accept()
                    if not slots.acquire(blocking=False):
                        peer.close()
                        continue
                    job = pool.submit(reports.respond, peer, time.monotonic())
                    job.add_done_callback(lambda _: slots.release())
                    if _code_changed():
                        return
        finally:
            reports.close()


def main():
    if not wire.default_install(os.environ):
        return
    logging.disable(logging.INFO)
    restore = command_line_logging('reports')
    try:
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as listener:
            listener.bind(wire.ADDRESS)
            listener.listen(64)             # a caller that finds this full is sent away
            serve(listener, Path.home() / '.config/mmr/trader.yaml')
    finally:
        restore()
    # The new code, in the same process: an exit here would count towards the
    # supervisor's circuit-breaker.
    os.execv(sys.executable, [sys.executable, '-m', 'trader.report_worker'])


if __name__ == '__main__':
    main()
