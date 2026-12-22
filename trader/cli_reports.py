"""Container-only transport for a fixed set of fresh JSON reports.

Linux abstract Unix sockets stay in the container network namespace and
disappear with the worker. Both ends check the kernel's peer uid. The request
is one fixed report name. No shell text, CLI arguments, credentials, SQL or
Python objects travel to the worker.
"""
import json
import os
import socket
import struct
import sys
import time

ADDRESS = '\0mmr.cli.reports.v1'
MAX_BYTES = 4 * 1024 * 1024
TIMEOUT = 1.5
REPORTS = {
    'session': ('Session Status', dict),
    'risk': ('Portfolio Risk Report', dict),
    'strategies': ('Strategies (live from strategy_service)', list),
    'history': ('Data Summary', list),
    'universes': ('Universes', dict),
    'pending': ('Proposals (PENDING)', list),
}
_COMMANDS = {
    ('session',): 'session',
    ('portfolio-risk',): 'risk',
    ('prisk',): 'risk',
    ('strategies',): 'strategies',
    ('strat',): 'strategies',
    ('data', 'summary'): 'history',
    ('u', 'list'): 'universes',
    ('universe', 'list'): 'universes',
    ('proposals',): 'pending',
}


def report_name(argv):
    if not argv or argv[0] != '--json':
        return None
    if len(argv) == 4 and argv[1:3] == ['proposals', '--limit']:
        # Only empty pending lists can be served without the ordinary expiry sweep.
        limit = argv[3]
        if limit.isascii() and limit.isdecimal() and len(limit) <= 9 and int(limit) > 0:
            return 'pending'
    return _COMMANDS.get(tuple(argv[1:]))


def default_install(environ):
    if sys.platform != 'linux' or not os.path.exists('/.dockerenv'):
        return False
    if any(k in environ for k in ('MMR_ROLE', 'MMR_PYTEST', 'MMR_CONFIG_DIR', 'MMR_ROOT',
                                   'MMR_CONNECT_PROBE_S', 'MMR_DB_TIMINGS', 'MMR_DILL_STRICT')):
        return False
    default = os.path.expanduser('~/.config/mmr/trader.yaml')
    return (environ.get('TRADER_CONFIG', default) == default
            and environ.get('MMR_ALLOW_HOST_DB') != '1' and environ.get('MMR_NO_REPORT_WORKER') != '1')


def same_user(peer):
    option = getattr(socket, 'SO_PEERCRED', None)
    if option is None:
        return False
    creds = peer.getsockopt(socket.SOL_SOCKET, option, struct.calcsize('iII'))
    return struct.unpack('iII', creds)[1] == os.geteuid()


def _receive(peer, deadline):
    # A single newline-terminated JSON document. A truncated response or a
    # stalled worker must leave stdout untouched for the normal CLI.
    buf = bytearray()
    while len(buf) <= MAX_BYTES:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return None
        peer.settimeout(remaining)
        chunk = peer.recv(65536)
        if not chunk:
            return None
        buf.extend(chunk)
        if buf.endswith(b'\n') and len(buf) <= MAX_BYTES:
            return buf[:-1].decode('utf-8')
    return None


def request(argv, environ):
    key = report_name(argv)
    if key is None or not default_install(environ):
        return None
    try:
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as peer:
            deadline = time.monotonic() + TIMEOUT
            peer.settimeout(TIMEOUT)
            peer.connect(ADDRESS)
            if not same_user(peer):
                return None
            peer.sendall(key.encode('ascii'))
            peer.shutdown(socket.SHUT_WR)
            document = _receive(peer, deadline)
        if document:
            title, kind = REPORTS[key]
            payload = json.loads(document)
            if (isinstance(payload, dict) and set(payload) == {'title', 'data'} and payload['title'] == title
                    and isinstance(payload['data'], kind)):
                return document
    except (OSError, ValueError, RecursionError):
        pass
    return None
