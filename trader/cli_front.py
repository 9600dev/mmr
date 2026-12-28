"""The front door of the ``mmr`` command.

On a Docker install the DuckDB files live in the container volume, and the
host CLI re-runs every command that reads or writes them inside the container
(``mmr_cli._maybe_proxy_to_container``). That decision used to be made by the
whole CLI: Python started, ``trader.mmr_cli`` was imported (pandas, ib_async,
DuckDB, the SDK: 0.6 s), the parser was built - and then the command was
handed to a container that does all of it again. Measured on 2026-12-22,
``mmr --json proposals`` from the host: 1.95 s, of which 0.9 s was the host
deciding to hand over.

``main`` makes that one decision with the standard library and a YAML read,
and only in the plain case, where the answer cannot differ from the whole
CLI's:

* nothing in the environment changes who may run the command or which files
  are in force (``_STAY_VARIABLES``): a role is judged by the whole CLI, which
  owns the role table, BEFORE anything reaches the container (BUG-74);
* the command line starts with a database-backed command (``--json`` /
  ``--debug`` before it are the parser's own global options) and asks for no
  help text;
* the default ``trader.yaml`` exists and names a ``duckdb_path`` whose
  directory carries the Docker stack's marker;
* a container runtime is on the path and the MMR container is running.

In every other case it imports ``trader.mmr_cli`` and calls its ``main``,
which decides as it always did. A command line the parser would refuse is
refused by the same parser, in the container, with the same exit status.

Nothing here may import a module of ``trader`` at module level: the point of
the file is what it does not load.
"""
import os
import sys
from typing import List, Mapping, Optional, Tuple

# The commands that read or write the DuckDB files. ONE definition:
# ``mmr_cli._DB_BACKED_COMMANDS`` is this set.
DB_BACKED_COMMANDS = frozenset({
    'backtest', 'bt', 'data', 'propose', 'proposals', 'reject', 'session', 'group',
    'portfolio-diff', 'pdiff', 'portfolio-risk', 'prisk', 'backtests', 'bts',
    'sweep', 'walk-forward', 'bt-sweep', 'universe', 'u', 'history', 'strategies', 'strat',
    'approve',
})

# Commands that read the database only for the members of a universe named on
# their line: `mmr ideas --universe X` typed on the host of a Docker install was
# refused with a ShadowedDatabaseError. ``news-universe`` always names one.
UNIVERSE_READERS = frozenset({'ideas', 'scan-ideas', 'watch', 'w', 'stream'})


def reads_a_universe(command: Optional[str], argv: List[str]) -> bool:
    """Does this line name a universe, in any spelling argparse takes (``-u X``,
    ``-uX``, ``--universe=X``, ``--univ X``)? Or, of ``fees``, a proposal, which
    is a row of the same database: what an order was charged is asked of the
    trader, and stays on the host."""
    if command == 'news-universe':
        return True
    if command == 'fees':
        return any(len(token) > 2 and '--proposal'.startswith(token.split('=', 1)[0]) for token in argv)
    return command in UNIVERSE_READERS and any(
        (token.startswith('-u') if not token.startswith('--')
         else len(token) > 3 and '--universe'.startswith(token.split('=', 1)[0])) for token in argv)


def _words(argv: List[str]) -> Tuple[str, ...]:
    """The command and its action: the first two tokens that are no option."""
    return tuple([token for token in argv if not token.startswith('-')][:2])


def writes_in_the_checkout(argv: List[str]) -> bool:
    """`strategies create` writes a source file and reads no database. Handed
    over, it wrote the file inside the container: not in the checkout, where it
    would be edited, and gone at the next sync or rebuild (found 2026-12-22)."""
    return _words(argv) in (('strategies', 'create'), ('strat', 'create'))


CHECKOUT = os.path.dirname(os.path.dirname(os.path.realpath(__file__)))

# What the in-container command is told of the strategy file its line names:
# ``<sha256>:<path>`` of the copy on this machine (``note_on_the_typed_source``).
TYPED_SOURCE = 'MMR_TYPED_SOURCE'


def _named_source(argv: List[str]) -> Optional[Tuple[Optional[int], str, str]]:
    """``(index, what stands before the path in that token, the file)`` for the
    strategy source of this machine a line names. The container has a copy of
    the checkout; a file typed from elsewhere is looked for here first."""
    words = _words(argv)
    if words[:1] not in (('backtest',), ('bt',), ('bt-sweep',), ('walk-forward',)) and words not in (
            ('strategies', 'gauntlet'), ('strat', 'gauntlet'), ('strategies', 'deploy'), ('strat', 'deploy')):
        return None
    for index, token in enumerate(argv):
        before, _, path = token.rpartition('=') if token.startswith('--') else ('', '', token)
        if not path.endswith('.py'):
            continue
        path = os.path.expanduser(path)
        for found in (path, os.path.join(CHECKOUT, path)):
            if os.path.isfile(found):
                return index, f'{before}=' if before else '', os.path.realpath(found)
    if words[1:] == ('deploy',):                # by name: strategies/NAME.py
        for token in argv:
            found = os.path.join(CHECKOUT, 'strategies', f'{token}.py')
            if not token.startswith('-') and os.path.isfile(found):
                return None, '', os.path.realpath(found)
    return None


def prepared_for(runtime: str, name: str, argv: List[str]) -> Tuple[List[str], List[str]]:
    """``(docker exec options, argv)`` for a line that names a file of THIS machine.

    The CSV of `universe import` and the manifest of `sweep run` are written
    into the container and named there: they were 'not found'. A strategy
    source is not - the services run the container's copy, and so must what
    tests it - but its fingerprint goes along, so that the command can say when
    the two differ. Any other line is returned as it is, with no option."""
    argv = list(argv)
    if _words(argv) in (('universe', 'import'), ('u', 'import'), ('sweep', 'run')):
        import subprocess
        import uuid
        for index, token in enumerate(argv):
            path = os.path.expanduser(token)
            if token.startswith('-') or not os.path.isfile(path):
                continue
            directory, file = f'/tmp/mmr-from-host-{uuid.uuid4().hex[:12]}', os.path.basename(path)
            with open(path, 'rb') as content:
                sent = subprocess.run(
                    [runtime, 'exec', '-i', '-u', 'trader', name, 'sh', '-c',
                     'mkdir -p "$1" && cat > "$1/$2"', 'sh', directory, file],
                    stdin=content, capture_output=True, text=True, timeout=60)
            if sent.returncode != 0:
                print(f'{token} could not be handed to the container {name}: {sent.stderr.strip()}', file=sys.stderr)
                raise SystemExit(1)
            argv[index] = f'{directory}/{file}'
        return [], argv
    named = _named_source(argv)
    if named is None:
        return [], argv
    import hashlib
    index, before, path = named
    inside = os.path.relpath(path, CHECKOUT)
    if not inside.startswith('..'):
        path = inside
        if index is not None and os.path.normpath(argv[index][len(before):]) != inside:
            argv[index] = before + inside           # typed from another directory, or in full
    with open(named[2], 'rb') as content:
        digest = hashlib.sha256(content.read()).hexdigest()
    return ['-e', f'{TYPED_SOURCE}={digest}:{path}'], argv


def note_on_the_typed_source(environ: Mapping[str, str]) -> Optional[str]:
    """In the container: the sentence for a strategy file whose copy here is not
    the one on the machine the command was typed on, or None."""
    digest, _, path = environ.get(TYPED_SOURCE, '').partition(':')
    if not digest or not path:
        return None
    import hashlib
    try:
        with open(path, 'rb') as content:
            here = hashlib.sha256(content.read()).hexdigest()
    except OSError:
        return (f'{path} is on your machine and not in the container. A strategy belongs in strategies/ of the '
                f'checkout; `./run.sh sync` copies the checkout in.')
    if here == digest:
        return None
    return (f'{path} on your machine is not the copy in the container, and the container\'s is the one used here. '
            f'`./run.sh sync` copies yours in.')


# The parser's global options (``mmr_cli.build_parser``): they may stand before
# the command. Anything else there is left to the parser.
_GLOBAL_OPTIONS = frozenset({'--json', '--debug', '-d'})

# Set (to anything), each of these makes the whole CLI decide:
#   MMR_ROLE         the role gate is asked before the proxy, by the CLI
#   MMR_PYTEST       a test run: tests drive mmr_cli's own proxy
#   MMR_CONFIG_DIR   the configuration directory may not be the default
#   TRADER_CONFIG    another trader.yaml is in force
_STAY_VARIABLES = ('MMR_ROLE', 'MMR_PYTEST', 'MMR_CONFIG_DIR', 'TRADER_CONFIG')

# The same text as ``trader.container.DEFAULT_CONFIG_DIR`` and
# ``trader.data.duckdb_store.SHADOWED_DB_MARKER`` (tests/test_cli_front.py
# holds both: importing either module is what this file exists to avoid).
DEFAULT_TRADER_YAML = '~/.config/mmr/trader.yaml'
SHADOWED_DB_MARKER = '.db_in_container_volume'

CONTAINER_WORKDIR = '/home/trader/mmr'


def command_of(argv: List[str]) -> Optional[str]:
    """The command an argv names, or None when the parser has to say.

    None for an argv that asks for help anywhere (the host prints it), that
    puts anything but a global option before its command, or that has no
    command.
    """
    if any(token in ('-h', '--help') for token in argv):
        return None
    for token in argv:
        if token in _GLOBAL_OPTIONS:
            continue
        if token.startswith('-'):
            return None
        return token
    return None


def _duckdb_path(trader_yaml: str) -> Optional[str]:
    """``duckdb_path`` of a trader.yaml as the Container reads it, or None."""
    import yaml
    with open(trader_yaml, 'r') as handle:
        document = yaml.load(handle, Loader=getattr(yaml, 'CSafeLoader', yaml.SafeLoader))
    if not isinstance(document, dict):
        return None
    value = document.get('duckdb_path')
    if not isinstance(value, str) or not value.strip():
        return None
    return os.path.expanduser(value)


def hand_over_to(argv: List[str], environ: Mapping[str, str]) -> Optional[Tuple[str, str]]:
    """``(runtime, container)`` when this command line is plainly the
    container's, else None (the whole CLI decides).

    Every clause is one the whole CLI's own proxy has, read the same way; the
    extra ones (``_STAY_VARIABLES``, the default file) only ever answer None.
    """
    command = command_of(argv)
    if command not in DB_BACKED_COMMANDS and not reads_a_universe(command, argv):
        return None
    if writes_in_the_checkout(argv):
        return None
    if any(name in environ for name in _STAY_VARIABLES):
        return None
    if environ.get('MMR_ALLOW_HOST_DB') == '1' or environ.get('MMR_NO_CONTAINER_PROXY') == '1':
        return None
    if os.path.exists('/.dockerenv'):
        return None
    trader_yaml = os.path.expanduser(DEFAULT_TRADER_YAML)
    if not os.path.isfile(trader_yaml):
        return None
    db_path = _duckdb_path(trader_yaml)
    if not db_path:
        return None
    marker = os.path.join(os.path.dirname(os.path.abspath(db_path)), SHADOWED_DB_MARKER)
    if not os.path.exists(marker):
        return None                     # not shadowed: the host DB is the live one
    import shutil
    import subprocess
    runtime = shutil.which('docker') or shutil.which('podman')
    if not runtime:
        return None
    name = environ.get('MMR_CONTAINER', 'mmr-mmr-1')
    running = subprocess.run([runtime, 'ps', '-q', '-f', f'name=^{name}$'],
                             capture_output=True, text=True, timeout=10)
    if not running.stdout.strip():
        return None
    return runtime, name


def _forwarded_role_args() -> List[str]:
    """``docker exec`` options that hand this shell's role to the proxied command.

    ``['-e', 'MMR_ROLE']`` - the NAME only, so docker copies the value from this
    process's environment and no role is ever written into an argv - when the
    variable is set, else nothing (an operator's argv is unchanged). The
    in-container CLI then judges the command as the same role this one did;
    without it that CLI has no role and runs everything as operator. Nothing
    else travels: never ``MMR_APPROVER_KEY``.
    """
    return ['-e', 'MMR_ROLE'] if 'MMR_ROLE' in os.environ else []


def _run_proxied(docker: str, name: str, argv: List[str], *, forward_stdin: bool = True) -> int:
    """Run ``mmr <argv>`` in the container without a TTY, relaying signals.

    ``docker exec`` without ``-t`` does not forward signals: killing the client
    (a caller's timeout, Ctrl-C in a pipeline) used to leave the mmr process
    running inside the container, still holding the DuckDB lock. The inner
    shell records its pid (then ``exec``s mmr, so the pid IS mmr's) and the
    SIGINT/SIGTERM/SIGHUP we receive is re-sent to it. SIGKILL of this process
    cannot be relayed. Returns the in-container exit status.
    """
    import signal
    import subprocess
    import uuid
    named, argv = prepared_for(docker, name, argv)
    pidfile = f'/tmp/mmr-proxy-{uuid.uuid4().hex[:12]}.pid'
    base = [docker, 'exec', '-u', 'trader', '-w', CONTAINER_WORKDIR, name]
    inner = ['sh', '-c', f'echo $$ > {pidfile}; exec mmr "$@"', 'mmr', *argv]
    # Only the command itself carries the role (see _forwarded_role_args); the
    # signal relay and the pidfile cleanup below run no mmr.
    interactive = ['-i'] if forward_stdin else []
    proc = subprocess.Popen([docker, 'exec', *interactive, *base[2:-1], *_forwarded_role_args(), *named, name, *inner])

    def _relay(sig: int) -> None:
        try:
            subprocess.run(
                [*base, 'sh', '-c', f'p=$(cat {pidfile} 2>/dev/null) && kill -{int(sig)} "$p"'],
                capture_output=True, timeout=10)
        except Exception:
            pass

    received: List[int] = []
    received_at: List[float] = [0.0]

    def _handler(signum, _frame):
        if not received:
            import time as _t
            received_at[0] = _t.monotonic()
        received.append(signum)
        _relay(signum)

    previous = {s: signal.signal(s, _handler) for s in (signal.SIGINT, signal.SIGTERM, signal.SIGHUP)}
    import time
    killed = False
    try:
        while True:
            try:
                rc = proc.wait(timeout=0.5)
                break
            except subprocess.TimeoutExpired:
                # Escalate if the relayed signal was ignored for 10 s.
                if received and not killed and time.monotonic() - received_at[0] > 10:
                    _relay(signal.SIGKILL)
                    killed = True
    finally:
        for s, h in previous.items():
            signal.signal(s, h)
        try:
            subprocess.run([*base, 'rm', '-f', pidfile], capture_output=True, timeout=10)
        except Exception:
            pass
    if received and rc == 0:
        return 128 + received[0]
    return rc if rc >= 0 else 128 - rc


def _cached_market_hours(argv, environ):
    """The exact argument-free JSON read can use the validated timeline.

    Role-restricted invocations, extra flags, cold or damaged timelines
    all take the normal path through the parser and the direct calendars.
    """
    if ('MMR_ROLE' in environ or 'MMR_PYTEST' in environ
            or argv not in (['--json', 'market-hours'], ['--json', 'mh'])):
        return None
    import datetime as dt
    import json
    from trader.data import market_hours_timeline as cache
    try:
        now = dt.datetime.now(dt.timezone.utc)
        timeline = cache.load()
        if cache.usable(timeline, now, cache.MARKET_CALENDARS, cache.MARKET_SESSION_CALENDARS):
            rows = cache.rows_at(timeline, now, cache.MARKET_CALENDARS)
            if rows is not None:
                return json.dumps({'data': rows, 'title': 'Market Hours'}, allow_nan=False)
    except Exception:
        pass  # The full CLI reports cache and configuration errors.
    return None


def _simple_read(argv, environ):
    """Short paths for plain JSON reads on a current, connected service.

    An empty working set needs no quotes. Any working order, old service,
    warning, role constraint or custom arguments use the normal CLI. A
    failed probe never becomes evidence that the account is flat.
    """
    if 'MMR_ROLE' in environ or 'MMR_PYTEST' in environ:
        return None
    catalogue = argv in (['--json', 'u', 'list'], ['--json', 'universe', 'list'])
    if catalogue:
        # Only after the normal proxy has selected the target container.
        # An offline shell or custom config must see its own database.
        config = os.path.expanduser(DEFAULT_TRADER_YAML)
        if (not os.path.exists('/.dockerenv') or 'MMR_CONFIG_DIR' in environ
                or environ.get('TRADER_CONFIG', config) != config
                or environ.get('MMR_ALLOW_HOST_DB') == '1'):
            return None
    elif len(argv) != 2 or argv[0] != '--json' or argv[1] not in ('positions', 'pos', 'orders'):
        return None
    import asyncio
    import json
    import logging

    previous = logging.root.manager.disable
    client = None
    try:
        logging.disable(logging.INFO)
        from trader.container import Container
        from trader.messaging.clientserver import RPCClient
        cfg = Container.instance().config()
        if catalogue and cfg['zmq_rpc_server_address'] not in ('127.0.0.1', 'localhost', '0.0.0.0', 'tcp://127.0.0.1'):
            return None
        client = RPCClient(zmq_server_address=cfg['zmq_rpc_server_address'],
                           zmq_server_port=cfg['zmq_rpc_server_port'], timeout=2)
        asyncio.run(client.connect())
        if not client.wait_ready(min(0.25, float(environ.get('MMR_CONNECT_PROBE_S', '2')))):
            return None
        status = client.rpc(return_type=dict).get_status()
        if status.get('ib_upstream_connected') is not True:
            return None
        if catalogue:
            counts = client.rpc(return_type=dict).get_universes()
            if isinstance(counts, dict) and all(isinstance(k, str) and type(v) is int and v >= 0
                                                for k, v in counts.items()):
                return json.dumps({'data': counts, 'title': 'Universes'})
            return None
        if argv[1] == 'orders':
            count = status.get('open_orders')
            if type(count) is int and count == 0:
                return json.dumps({'data': [], 'title': 'Orders'})
        else:
            rows = json.loads(client.rpc(return_type=str).get_position_records())
            if isinstance(rows, list):
                return json.dumps({'data': rows, 'title': 'Positions'}, allow_nan=False)
    except Exception:
        # All operations above are read-only. Leave diagnostics and the
        # configured connect timeout to the ordinary command.
        return None
    finally:
        logging.disable(previous)
        if client is not None:
            client.close()
    return None


def hand_over_if_plain(argv: Optional[List[str]] = None) -> None:
    """Hand a plainly container-bound command line to the container and END
    this process with its exit status; return when the whole CLI has to decide.

    Whatever goes wrong while deciding is "the whole CLI decides": it meets the
    same condition and says what it always said.
    """
    # numpy's OpenBLAS starts a thread per core on import, and they spin: of the
    # 1.5 s of processor time of `mmr orders` 1.1 s was that (14 cores,
    # 2026-12-22). Before numpy is imported, and for the children of a sweep,
    # which are a process per core already. A value that is set is kept.
    os.environ.setdefault('OPENBLAS_NUM_THREADS', '1')
    argv = list(sys.argv[1:] if argv is None else argv)
    # The host and the role gate still select the destination. Only the
    # default in-container CLI can ask its local worker for a report.
    cached = None
    if sys.platform == 'linux' and argv[:1] == ['--json'] and os.path.exists('/.dockerenv'):
        from trader.cli_reports import request
        cached = request(argv, os.environ)
    cached = cached or _cached_market_hours(argv, os.environ) or _simple_read(argv, os.environ)
    if cached is not None:
        print(cached)
        sys.exit(0)
    try:
        handed = hand_over_to(argv, os.environ)
    except Exception:
        return
    if handed is None:
        return
    runtime, name = handed
    if sys.stdin.isatty() and sys.stdout.isatty():
        # With a pty, Ctrl-C / hangup reach the in-container process directly.
        named, argv = prepared_for(runtime, name, argv)
        os.execvp(runtime, [runtime, 'exec', '-i', '-t', '-u', 'trader', '-w', CONTAINER_WORKDIR,
                            *_forwarded_role_args(), *named, name, 'mmr', *argv])
        return                          # unreachable unless execvp is stubbed
    sys.exit(_run_proxied(runtime, name, argv))


INTERRUPTED = 'Interrupted.'
INTERRUPTED_ORDER = ('A request that had already been sent is not taken back: check `mmr orders` and `mmr positions` '
                     'before typing it again.')
# The commands that can have changed something at the broker when they are cut short.
_ACTS_AT_THE_BROKER = frozenset({
    'buy', 'sell', 'cancel', 'cancel-all', 'to-market', 'close', 'c', 'protect', 'close-all-positions',
    'resize-positions', 'resize', 'approve', 'options', 'strategies', 'strat', 'reservations'})


def wide_unless_stated() -> None:
    """A file or a pipe is taken for 80 columns, and a table is cut to fit: `mmr data
    summary > file` lost what did not, and so did every table an agent reads through
    the skill's helper. COLUMNS=0, which a shell without a terminal hands on, is no
    width either."""
    if sys.stdout is not None and not sys.stdout.isatty() and not os.environ.get('COLUMNS', '').strip().strip('0'):
        os.environ['COLUMNS'] = '220'


def main():
    """The ``mmr`` console script. Ctrl+C ends it with a line and status 130,
    as a shell expects, where it printed the stack of wherever it stood."""
    wide_unless_stated()
    try:
        hand_over_if_plain()
        from trader.mmr_cli import main as whole_cli
        return whole_cli()
    except KeyboardInterrupt:
        acts = command_of(sys.argv[1:]) in _ACTS_AT_THE_BROKER
        print(f'\n{INTERRUPTED}' + (f' {INTERRUPTED_ORDER}' if acts else ''), file=sys.stderr)
        for stream in (sys.stdout, sys.stderr):
            try:
                stream.flush()
            except Exception:
                pass
        # Not sys.exit(): it waits for the threads of a cut-short request.
        os._exit(130)


if __name__ == '__main__':
    main()
