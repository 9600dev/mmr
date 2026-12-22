from enum import IntEnum
from functools import wraps
from logging import Logger
from rich.logging import RichHandler
from rich.traceback import install
from types import FrameType
from typing import cast, Dict, List

import contextlib
import copy
import datetime as dt
import fcntl
import inspect
import logging
import logging.config
import logging.handlers
import os
import queue
import re
import sys
import threading
import time
import warnings
import yaml


# Session timestamp generated once per process at import time.
_session_timestamp = dt.datetime.now().strftime('%Y-%m-%d_%H-%M-%S')

# Below DEBUG: for per-event chatter (every portfolio mark, ...) that would
# otherwise dominate the service logs at their default DEBUG level. Not
# emitted unless a logger is explicitly set to TRACE (``level: TRACE`` in
# logging.yaml — the name is registered here, before dictConfig runs).
TRACE = 5
logging.addLevelName(TRACE, 'TRACE')


# The operational log directory: bind-mounted into the container, tailed by the
# monitors, and the single place `mmr verify` / triage looks.
_DEFAULT_LOG_DIR = os.path.expanduser('~/.local/share/mmr/logs')

# Overridable so a NON-operational process can be kept out of it. The host and
# the container share this directory (it is the bind-mount source), so a host
# pytest run wrote its output alongside live-service logs — hundreds of files,
# and test fixtures that deliberately contain strings like 'STALE exit claim'
# and 'placement refused'. Grepping the operational logs then turned up test
# noise indistinguishable at a glance from real trading events (AUDIT_ROADMAP
# G7). tests/conftest.py sets this to a temp dir; the container never sets it.
MMR_LOG_DIR = os.path.abspath(
    os.path.expanduser(os.environ.get('MMR_LOG_DIR') or _DEFAULT_LOG_DIR))


def _redirect_if_overridden(filename: str) -> str:
    """Map a configured log path under the DEFAULT dir into MMR_LOG_DIR.

    The handler filenames come from logging.yaml (e.g.
    ``~/.local/share/mmr/logs/debug.log``), not from MMR_LOG_DIR — so pointing
    the constant elsewhere would redirect nothing without this rewrite.
    """
    if MMR_LOG_DIR == _DEFAULT_LOG_DIR:
        return filename
    if filename == _DEFAULT_LOG_DIR or filename.startswith(_DEFAULT_LOG_DIR + os.sep):
        return os.path.join(MMR_LOG_DIR, os.path.relpath(filename, _DEFAULT_LOG_DIR))
    return filename

# Logs that live in MMR_LOG_DIR but must NOT be session-stamped. debug.log is
# the single complete cross-session triage file (see docs/MONITORING.md) — a
# per-process timestamp would fragment it into thousands of partial files,
# which is exactly what it exists to avoid.
_UNSTAMPED_LOGS = frozenset({'debug.log'})


def _stamp_log_filenames(config: dict) -> dict:
    """Expand ~ in log paths, ensure directory exists, and inject session timestamp."""
    for handler_config in config.get('handlers', {}).values():
        filename = handler_config.get('filename', '')
        if not filename:
            continue
        # Expand ~ to home directory, then honour an MMR_LOG_DIR override so a
        # non-operational process (pytest) cannot write into the live log dir.
        filename = _redirect_if_overridden(os.path.expanduser(filename))
        # Add session timestamp to log files in the mmr log directory
        if (filename.endswith('.log')
                and MMR_LOG_DIR in filename
                and os.path.basename(filename) not in _UNSTAMPED_LOGS):
            base = filename[:-4]
            filename = f'{base}_{_session_timestamp}.log'
        handler_config['filename'] = filename
    # Ensure log directory exists
    os.makedirs(MMR_LOG_DIR, exist_ok=True)
    return config


class SharedRotatingFileHandler(logging.handlers.RotatingFileHandler):
    """A rotating file that several processes write: it rolls once when it is
    full, and every process follows.

    The stock handler rolls when the file IT has open is full. After one
    process had rolled debug.log each of the others still had the full file
    open and rolled again, each roll shifting the backups by one: with four
    writers and three backups the 64 MB of history was deleted within seconds.
    Until its own roll a process also went on writing to the renamed file, so
    the log was split by process.
    """

    def _path_names_another_file(self) -> bool:
        """Has the file this process has open been renamed or removed?"""
        if self.stream is None:
            return False
        opened = os.fstat(self.stream.fileno())
        try:
            named = os.stat(self.baseFilename)
        except FileNotFoundError:
            return True
        return (named.st_dev, named.st_ino) != (opened.st_dev, opened.st_ino)

    def _reopen(self) -> None:
        self.stream.close()
        self.stream = self._open()

    def shouldRollover(self, record: logging.LogRecord) -> bool:
        if self._path_names_another_file():
            self._reopen()
        if self.stream is not None:
            self.stream.seek(0, os.SEEK_END)        # the others have written since
        return super().shouldRollover(record)

    def doRollover(self) -> None:
        # One process at a time: the lock is on the full file itself, held by a
        # descriptor of its own because the roll closes the stream. A process
        # that waited here finds that the path names the new file.
        full = os.dup(self.stream.fileno())
        try:
            with contextlib.suppress(OSError):      # no such lock on this file system
                fcntl.flock(full, fcntl.LOCK_EX)
            if self._path_names_another_file():
                self._reopen()
                if os.fstat(self.stream.fileno()).st_size < self.maxBytes:
                    return
            super().doRollover()
        finally:
            os.close(full)


def _share_unstamped_logs(config: dict) -> None:
    """The logs every process writes roll as shared files, whatever rotating
    handler the configuration names: an existing logging.yaml names the stock one."""
    for handler_config in config.get('handlers', {}).values():
        if (os.path.basename(handler_config.get('filename', '')) in _UNSTAMPED_LOGS
                and handler_config.get('class') == 'logging.handlers.RotatingFileHandler'):
            handler_config['class'] = f'{__name__}.{SharedRotatingFileHandler.__name__}'


def _drop_unwritable_handlers(config: dict) -> List[str]:
    """Drop file handlers whose target can't be opened, return their names.

    dictConfig raises on the FIRST unopenable handler, and the caller's only
    recourse is basicConfig() — so one unwritable path used to silently take
    down the entire logging config (console, service logs, errors.log) with
    it. That is exactly what happened when the services ran as root and left
    a root-owned debug log that `mmr` CLI runs (uid trader) could not open.
    Degrade per-handler instead: the rest of the config still applies.
    """
    dropped: List[str] = []
    for name, handler_config in list(config.get('handlers', {}).items()):
        filename = handler_config.get('filename', '')
        if not filename:
            continue
        try:
            parent = os.path.dirname(filename) or '.'
            os.makedirs(parent, exist_ok=True)
            if os.path.exists(filename):
                # Authoritative check — this is the access the handler takes.
                with open(filename, 'a', encoding='utf8'):
                    pass
            elif not os.access(parent, os.W_OK | os.X_OK):
                raise PermissionError(13, 'Permission denied', parent)
            # Deliberately does NOT create a missing file: the handler owns
            # that decision (and may be configured with delay: true).
        except OSError as e:
            dropped.append(name)
            del config['handlers'][name]
            print(f'logging: handler {name!r} disabled — cannot write {filename}: {e}')

    if dropped:
        # Purge the dropped names from every handler list, or dictConfig
        # fails again on the dangling reference.
        sections = [config.get('root', {})] + list(config.get('loggers', {}).values())
        for section in sections:
            handlers = section.get('handlers')
            if handlers:
                section['handlers'] = [h for h in handlers if h not in dropped]
    return dropped


def _dedupe_propagated_handlers(config: dict) -> Dict[str, List[str]]:
    """Remove handlers a logger would ALSO reach through propagation.

    A handler attached both to a propagating logger and to an ancestor (root,
    usually) receives every record twice — Python calls the logger's handlers,
    then each ancestor's, without checking for repeats. logging.yaml shipped
    exactly that for ``error_file_handler`` (on every service logger AND on
    root), so every ERROR landed in ``errors_<ts>.log`` twice; on 2026-11-05
    that made each IB error look like it was being logged repeatedly. Doing
    this in code (not only in the template) fixes existing
    ``~/.config/mmr/logging.yaml`` copies too. Semantics are otherwise
    unchanged: the record still reaches the handler, once, via the ancestor.

    Returns {logger_name: [removed handler names]} for the loggers changed.
    """
    loggers = config.get('loggers') or {}
    root_handlers = list((config.get('root') or {}).get('handlers') or [])
    original = {name: list((lc or {}).get('handlers') or []) for name, lc in loggers.items()}
    removed: Dict[str, List[str]] = {}
    for name, logger_config in loggers.items():
        if not logger_config or not logger_config.get('propagate', True):
            continue
        own = original[name]
        if not own:
            continue
        inherited: set = set()
        parts = name.split('.')
        reaches_root = True
        for i in range(len(parts) - 1, 0, -1):
            ancestor = '.'.join(parts[:i])
            if ancestor not in loggers:
                continue
            inherited.update(original[ancestor])
            if not (loggers[ancestor] or {}).get('propagate', True):
                reaches_root = False
                break
        if reaches_root:
            inherited.update(root_handlers)
        dupes = [h for h in own if h in inherited]
        if dupes:
            logger_config['handlers'] = [h for h in own if h not in inherited]
            removed[name] = dupes
    return removed


# Service-file handlers are routed by LOGGER name, but several loggers are
# shared between processes (``ib_history`` is used by data_service AND by
# strategy_service's IBHistoryWorker). Without a guard, the strategy_service
# process created its own ``data_service_<its timestamp>.log`` — a file named
# for a service that never wrote it, one of the reasons a single start left
# several overlapping file sets behind. Each of these handlers now refuses
# records only in a process POSITIVELY identified as a DIFFERENT service; a
# process whose role is unknown (CLI, pytest, ad-hoc scripts) keeps the old
# behaviour, so a service launched an unexpected way never loses its own log.
_SERVICE_HANDLERS = {
    'trader_service_handler': 'trader_service',
    'strategy_service_handler': 'strategy_service',
    'data_service_handler': 'data_service',
}


def _process_role() -> str:
    """'trader_service' / 'strategy_service' / 'data_service', or '' if this
    process is not one of the services (``python -m trader.<role>`` or
    ``python trader/<role>.py``)."""
    main = sys.modules.get('__main__')
    spec = getattr(main, '__spec__', None)
    candidates = []
    if spec is not None and getattr(spec, 'name', None):
        candidates.append(spec.name.rsplit('.', 1)[-1])
    if sys.argv and sys.argv[0]:
        candidates.append(os.path.splitext(os.path.basename(sys.argv[0]))[0])
    for candidate in candidates:
        if candidate in _SERVICE_HANDLERS.values():
            return candidate
    return ''


class ServiceRoleFilter(logging.Filter):
    """Drop records in a process identified as a different service."""

    def __init__(self, role: str = '', process_role: str | None = None):
        super().__init__()
        self.role = role
        self.process_role = _process_role() if process_role is None else process_role

    def filter(self, record: logging.LogRecord) -> bool:
        return not self.process_role or self.process_role == self.role


def _attach_service_role_filters(config: dict, process_role: str | None = None) -> None:
    handlers = config.get('handlers') or {}
    filters = config.setdefault('filters', {})
    for handler_name, role in _SERVICE_HANDLERS.items():
        handler_config = handlers.get(handler_name)
        if handler_config is None:
            continue
        filter_name = f'_mmr_service_role_{role}'
        spec = {'()': ServiceRoleFilter, 'role': role}
        if process_role is not None:
            spec['process_role'] = process_role
        filters[filter_name] = spec
        attached = list(handler_config.get('filters') or [])
        if filter_name not in attached:
            attached.append(filter_name)
        handler_config['filters'] = attached


# ---------------------------------------------------------------------------
# Log retention
# ---------------------------------------------------------------------------

LOG_RETENTION_ENV = 'MMR_LOG_RETENTION_DAYS'
DEFAULT_LOG_RETENTION_DAYS = 14

# A session-stamped log or one of its rotations:
#   trader_service_2026-11-05_13-11-32.log, errors_2026-07-27_21-15-54.log.3
_STAMPED_LOG = re.compile(r'^(?P<base>.+)_(?P<stamp>\d{4}-\d{2}-\d{2}_\d{2}-\d{2}-\d{2})\.log(?:\.\d+)?$')


def log_retention_days() -> int:
    """``MMR_LOG_RETENTION_DAYS`` (default 14). 0 disables pruning.

    Raises:
        ValueError: the value is not a non-negative integer.
    """
    raw = os.environ.get(LOG_RETENTION_ENV, '').strip()
    if not raw:
        return DEFAULT_LOG_RETENTION_DAYS
    try:
        days = int(raw)
    except ValueError:
        raise ValueError(f'{LOG_RETENTION_ENV}={raw!r} is not an integer number of days') from None
    if days < 0:
        raise ValueError(f'{LOG_RETENTION_ENV}={raw!r} must be >= 0 (0 disables pruning)')
    return days


def _open_log_paths() -> set:
    """Absolute paths of every file a handler in THIS process holds/targets."""
    paths = set()
    loggers = [logging.getLogger()] + [
        lg for lg in logging.Logger.manager.loggerDict.values() if isinstance(lg, logging.Logger)]
    for lg in loggers:
        for handler in lg.handlers:
            base = getattr(handler, 'baseFilename', None)
            if base:
                paths.add(os.path.abspath(base))
    return paths


def prune_old_logs(log_dir: str | None = None,
                   max_age_days: int | None = None,
                   now: float | None = None,
                   logger: logging.Logger | None = None) -> List[str]:
    """Delete session-stamped log files whose whole session went quiet > N days ago.

    Every process stamps its own file set (``<name>_<YYYY-MM-DD_HH-MM-SS>.log``
    plus rotations ``.log.N``) and nothing ever removed them: 4,038 files /
    1.6GB by 2026-11-05. Retention is decided per SESSION (all files sharing a
    stamp), by the newest mtime in that group — so a long-running service that
    is still writing its pulse keeps its rarely-written ``errors_<ts>.log``
    (deleting a file another live process holds open would silently send its
    future lines to an unlinked inode). Never touched: this process's own
    session, any file a handler here has open, and unstamped files
    (``debug.log``, ``pycron_cron.log``, ... rotate in place under their own
    bounds).

    Args:
        log_dir: directory to prune (default ``MMR_LOG_DIR``).
        max_age_days: retention in days (default ``log_retention_days()``);
            0 disables pruning.
        now: epoch seconds to measure age from (tests).
        logger: where to report (default this module's logger).

    Returns:
        The deleted paths. A file that cannot be deleted is reported at WARNING
        and skipped — log housekeeping must not take a service down.
    """
    log = logger or logging.getLogger(__name__)
    directory = os.path.abspath(log_dir or MMR_LOG_DIR)
    days = log_retention_days() if max_age_days is None else max_age_days
    if days < 0:
        raise ValueError(f'max_age_days must be >= 0, got {days!r}')
    if days == 0 or not os.path.isdir(directory):
        return []
    cutoff = (time.time() if now is None else now) - days * 86400.0
    protected = _open_log_paths()

    sessions: Dict[str, List[tuple]] = {}
    with os.scandir(directory) as entries:
        for entry in entries:
            match = _STAMPED_LOG.match(entry.name)
            if not match or not entry.is_file(follow_symlinks=False):
                continue
            try:
                mtime = entry.stat(follow_symlinks=False).st_mtime
            except FileNotFoundError:
                continue
            sessions.setdefault(match.group('stamp'), []).append((entry.path, mtime))

    deleted: List[str] = []
    failed = 0
    freed = 0
    for stamp, files in sessions.items():
        if stamp == _session_timestamp:
            continue
        if max(mtime for _, mtime in files) >= cutoff:
            continue
        if any(os.path.abspath(path) in protected for path, _ in files):
            continue
        for path, _ in files:
            try:
                size = os.path.getsize(path)
                os.remove(path)
            except FileNotFoundError:
                continue
            except OSError as e:
                failed += 1
                log.warning('log retention: could not delete %s: %s', path, e)
                continue
            deleted.append(path)
            freed += size
    if deleted or failed:
        log.info('log retention: deleted %d session log file(s) (%.1f MB) idle > %d days in %s%s',
                 len(deleted), freed / 1e6, days, directory,
                 f'; {failed} could not be deleted' if failed else '')
    return deleted


class LogLevels(IntEnum):
    CRITICAL = 50
    FATAL = CRITICAL
    ERROR = 40
    WARNING = 30
    WARN = WARNING
    INFO = 20
    DEBUG = 10
    TRACE = 5
    NOTSET = 0


global_loggers: Dict[str, Logger] = {}

# The logging configuration is applied ONCE per process (BUG-448). Some thirty
# modules ask for their logger at import, several of them are first imported
# inside a function (the proposal store, the order-lifecycle tracker, the
# backtester in the CLI), and until 2026-12-15 every NEW name read the YAML and
# ran dictConfig again: every handler closed and rebuilt, every configured level
# reset. Whatever had been set at run time was undone at that moment -
# `trader_service --debug` lost its verbose IB logging the first time the
# service read a proposal, a service started with TRADER_NODEBUG stopped being
# quiet, a handler added by hand (pytest's capture) was gone. The first
# application sets up every logger the configuration names, so a later name
# has nothing to gain from a second one.
_configuration_applied = False
_configuration_lock = threading.RLock()


def setup_logging(default_path='',
                  module_name='root',
                  default_level=logging.DEBUG,
                  env_key='LOG_CFG',
                  suppress_external_info=False,
                  reapply=False) -> Logger:
    """The logger for ``module_name``; the first call in a process also applies
    the logging configuration.

    Later calls only hand out loggers, whatever name they ask for: a level or a
    handler set while the process runs stays as it was set. ``reapply=True``
    asks for the configuration to be read and applied again on purpose (a test
    that replaced it and puts the session's back; nothing in production does).
    """
    global global_loggers, _configuration_applied

    if not default_path:
        from trader.container import ensure_config_dir
        default_path = str(ensure_config_dir() / 'logging.yaml')

    warnings.filterwarnings(
        'ignore',
        message='The zone attribute is specific to pytz\'s interface; please migrate to a new time zone provider. For more details on how to do so, see https://pytz-deprecation-shim.readthedocs.io/en/latest/migration.html'  # noqa: E501
    )

    # rich tracebacks
    # install(show_locals=False)

    # ipython repl has a nasty habit of being polluted with debug crap from parso
    logging.getLogger('parso.python.diff').setLevel(logging.WARNING)
    logging.getLogger('parso').setLevel(logging.WARNING)
    logging.getLogger('parso.cache.pickle').setLevel(logging.WARNING)
    logging.getLogger('asyncio').setLevel(logging.WARNING)

    if module_name in global_loggers and not reapply:
        return global_loggers[module_name]

    with _configuration_lock:
        if _configuration_applied and not reapply:
            # Already applied in this process: hand out the logger and touch
            # nothing else.
            global_loggers[module_name] = logging.getLogger(module_name)
            return global_loggers[module_name]
        # Marked before the work: a module imported while the configuration is
        # being built (a handler class, a filter) asks for its logger too.
        _configuration_applied = True

        warnings.simplefilter(action='ignore', category=FutureWarning)
        if suppress_external_info:
            suppress_external()
        path = default_path
        value = os.getenv(env_key, None)
        if value:
            path = value
        if os.path.exists(path):
            with open(path, 'rt') as f:
                try:
                    config = yaml.safe_load(f.read())
                    _stamp_log_filenames(config)
                    _share_unstamped_logs(config)
                    _drop_unwritable_handlers(config)
                    _dedupe_propagated_handlers(config)
                    _attach_service_role_filters(config)
                    logging.config.dictConfig(config)
                except Exception as e:
                    print(e)
                    print('Error in Logging Configuration. Using default configs')
                    logging.basicConfig(level=default_level)
        else:
            logging.basicConfig(level=default_level)
            print('Failed to load configuration file. Using default configs')

        global_loggers[module_name] = logging.getLogger(module_name)
        return global_loggers[module_name]


# ---------------------------------------------------------------------------
# A service's log is written in a thread
# ---------------------------------------------------------------------------
# A service logs on its event loop, and each record was written and flushed to
# three files and the console before the next callback ran. The files are on a
# host bind mount: while it stalled, so did the loop - order events, RPC replies
# and exits with it. In a service the handlers of the configuration are now
# handed their records by one thread.
#
# The handlers stay where they are and what they are; only ``handle`` of each is
# answered by the writer. So a logger's and a handler's level, a filter and
# propagation decide on the thread that logs, as they did, ``baseFilename`` is
# still found by the retention, and a handler that is not the configuration's
# (pytest's caplog, one a vendor client attaches) is written where it was. A
# process that is killed loses what was still waiting.

def _configured_handlers() -> List[logging.Handler]:
    """The handlers logging.yaml declares: dictConfig names each of its own."""
    named = (logging.getHandlerByName(name) for name in logging.getHandlerNames())
    return [handler for handler in named if handler is not None]


def _with_its_text(record: logging.LogRecord) -> logging.LogRecord:
    """A copy of the record whose text is made now: what an argument says can
    change before it is written. One copy for all handlers of the record."""
    made = record.__dict__.get('_mmr_with_its_text')
    if made is None:
        try:
            text = record.getMessage()
        except Exception:       # noqa: BLE001 - the handler reports a bad format, as it did
            return record
        made = copy.copy(record)
        made.msg, made.args = text, None
        record.__dict__['_mmr_with_its_text'] = made
    return made


class _LogWriter:
    #: Records waiting to be written, one for each handler that takes it. Above
    #: LIMIT only an ERROR is still taken, above ERROR_LIMIT nothing: the thread
    #: that logs never waits. What was not taken is counted and said.
    LIMIT = 20_000
    ERROR_LIMIT = 40_000
    #: Seconds the end waits for what is still waiting.
    DRAIN_S = 5.0

    def __init__(self, handlers: List[logging.Handler]):
        self._handlers = handlers
        self._waiting: queue.SimpleQueue = queue.SimpleQueue()      # its put never waits
        self._count = threading.Lock()          # held for an addition, never for a write
        self._lost = self._lost_errors = 0
        self._thread = threading.Thread(target=self._write_until_the_end, name='log-writer', daemon=True)

    def start(self) -> None:
        for handler in self._handlers:
            handler.__dict__['handle'] = self._taking_for(handler)
        self._thread.start()

    def _taking_for(self, handler: logging.Handler):
        def handle(record: logging.LogRecord):
            passed = handler.filter(record)
            if isinstance(passed, logging.LogRecord):       # a filter may answer another record
                record = passed
            if passed:
                error = record.levelno >= logging.ERROR
                if self._waiting.qsize() < (self.ERROR_LIMIT if error else self.LIMIT):
                    self._waiting.put((handler, _with_its_text(record)))
                else:
                    with self._count:
                        self._lost += 1
                        self._lost_errors += error
            return passed
        return handle

    def _write_until_the_end(self) -> None:
        while True:
            handler, record = self._waiting.get()
            if handler is not None:
                self._write(handler, record)
            if self._lost and self._waiting.qsize() <= self.LIMIT // 2:
                self._say_what_was_lost()
            if handler is None:
                return

    @staticmethod
    def _write(handler: logging.Handler, record: logging.LogRecord) -> None:
        with contextlib.suppress(Exception):    # emit reports its own errors; this thread has to go on
            handler.acquire()
            try:
                handler.emit(record)
            finally:
                handler.release()

    def _say_what_was_lost(self) -> None:
        with self._count:
            lost, errors = self._lost, self._lost_errors
            self._lost = self._lost_errors = 0
        record = logging.LogRecord(
            __name__, logging.ERROR, __file__, 0,
            '%d log records were not written (%d of them at ERROR or above): the log could not be written for a '
            'while and too many were waiting', (lost, errors), None)
        for handler in self._handlers:
            if record.levelno >= handler.level and handler.filter(record):
                self._write(handler, record)

    def finish(self) -> None:
        """Write what is waiting, for ``DRAIN_S`` at most, and give the handlers back."""
        self._waiting.put((None, None))
        self._thread.join(self.DRAIN_S)
        if not self._thread.is_alive():
            for handler in self._handlers:
                handler.__dict__.pop('handle', None)
            return
        # The write that does not come back holds its handler. logging's own
        # end of the process flushes and closes every handler and would wait
        # for it without a bound.
        for handler in self._handlers:
            handler.__dict__.update(dict.fromkeys(('acquire', 'release', 'flush', 'close'), lambda: None))
        print(f'logging: {self._waiting.qsize()} log record(s) were still waiting to be written after '
              f'{self.DRAIN_S:g}s and are lost', file=sys.stderr)


_log_writer: _LogWriter | None = None


@contextlib.contextmanager
def log_writes_in_a_thread():
    """While this lasts the configuration's handlers write in a thread of their
    own. The three services run in it; nothing else does."""
    global _log_writer
    finish_log_writes()
    _log_writer = _LogWriter(_configured_handlers())
    _log_writer.start()
    try:
        yield
    finally:
        finish_log_writes()


def finish_log_writes() -> None:
    """The end of ``log_writes_in_a_thread``; to be called before ``os._exit``,
    which runs no ``finally``. Harmless when there is nothing to end."""
    global _log_writer
    writer, _log_writer = _log_writer, None
    if writer is not None:
        writer.finish()


# ---------------------------------------------------------------------------
# The command line's own log
# ---------------------------------------------------------------------------
# Until 2026-12-15 every `mmr` command and the interactive prompt switched
# Python's logging OFF for the whole process (logging.disable(CRITICAL)) to
# keep tables and the --json document clean. That threw the records away: the
# ERROR `approve` logs when an order went out that the proposal ledger does
# not show, and the SDK's warnings, were written nowhere when an operator
# typed the command (BUG-447). A command now keeps its screen exactly as
# clean - no record reaches ANY handler while it runs - and what it logs at
# WARNING or above goes to one file of the command line's own.
#
# Why not let the records through to the files the configuration declares: a
# command's process has its own session-stamped set of the service-named
# files, the role filter above lets a process of unknown role write them, and
# the three monitor scripts follow the newest NON-EMPTY strategy_service_* /
# trader_service_* file - a command would become the file they read.
#
# The file is not session-stamped: it rotates in place under its own bound,
# like debug.log, and log retention (which removes stamped sessions) leaves it
# alone on purpose. It is shared by every process that writes it and keeps the
# stock handler, which is not multi-process safe (SharedRotatingFileHandler,
# above, is): at WARNING and above it rolls rarely.
COMMAND_LINE_LOG = 'cli.log'
COMMAND_LINE_LOG_LEVEL = logging.WARNING
_COMMAND_LINE_LOG_BYTES = 10 * 1024 * 1024
_COMMAND_LINE_LOG_BACKUPS = 3


class _CommandLineFile(logging.handlers.RotatingFileHandler):
    """The command line's file. A record that cannot be written is dropped
    without a word: the stock handler prints a traceback on standard error,
    and the screen of a command is not the place for it."""

    def handleError(self, record: logging.LogRecord) -> None:
        pass


class _CommandLineCapture(logging.Filter):
    """On EVERY logger while a command runs: keep the record in the command
    line's file when it is a warning or worse, and hand it to no handler.

    A filter on the logger a record is logged ON, not on handlers: a handler
    that is attached later (a vendor client puts a stdout handler on its own
    logger when it is first imported, in the middle of a command) is never
    reached either, and nothing falls through to logging's last-resort
    handler on standard error.
    """

    def __init__(self, handler: logging.Handler | None):
        super().__init__()
        self.handler = handler

    def filter(self, record: logging.LogRecord) -> bool:
        handler = self.handler
        if handler is not None and record.levelno >= handler.level:
            try:
                handler.handle(record)
            except Exception:       # noqa: BLE001 - a log line never stops a command
                pass
        return False


def _command_line_file(command: str, log_dir: str | None) -> logging.Handler | None:
    """The handler for the command line's file, or None when the file cannot
    be written (the records are then dropped, as they all were before)."""
    directory = os.path.abspath(log_dir or MMR_LOG_DIR)
    path = os.path.join(directory, COMMAND_LINE_LOG)
    try:
        os.makedirs(directory, exist_ok=True)
        if os.path.exists(path):
            with open(path, 'a', encoding='utf8'):
                pass
        elif not os.access(directory, os.W_OK | os.X_OK):
            return None
        # delay: the file is made by the first record, so a command that logs
        # nothing leaves nothing behind.
        handler = _CommandLineFile(path, maxBytes=_COMMAND_LINE_LOG_BYTES,
                                   backupCount=_COMMAND_LINE_LOG_BACKUPS, encoding='utf8', delay=True)
    except OSError:
        return None
    handler.setLevel(COMMAND_LINE_LOG_LEVEL)
    # The command NAME, never its arguments: `approve --approver-key ...` is a
    # command line, and this file is on the shared log directory.
    label = ' '.join(str(command).split()).replace('%', '%%') or '?'
    handler.setFormatter(logging.Formatter(
        f'%(asctime)s::%(name)s::%(levelname)s::[mmr {label} pid=%(process)d] %(message)s'))
    return handler


def _every_logger() -> List[Logger]:
    return [logging.getLogger()] + [
        lg for lg in list(logging.Logger.manager.loggerDict.values()) if isinstance(lg, logging.Logger)]


_command_line_restore = None


def command_line_logging(command: str, log_dir: str | None = None):
    """Keep a command's screen clean without throwing its log records away.

    From this call until the returned function is called, no log record of
    this process reaches a handler - the console, the files the configuration
    declares (so no service-named file is written by a command), a handler
    added later - and every record at WARNING or above is written to
    ``cli.log`` in the log directory, each line carrying ``command`` and the
    process id. Loggers created meanwhile are covered too.

    Args:
        command: the command's NAME (``approve``), for the line's label. Never
            pass the arguments: they can hold a key.
        log_dir: where the file is (default ``MMR_LOG_DIR``).

    Returns:
        A function that puts logging back as it was (for a caller that goes on
        living in the process: a test, an embedding). Calling it twice is
        harmless; a second ``command_line_logging`` ends the first.
    """
    global _command_line_restore
    if _command_line_restore is not None:
        _command_line_restore()

    handler = _command_line_file(command, log_dir)
    capture = _CommandLineCapture(handler)
    previous_class = logging.getLoggerClass()

    def _init(self, name, level=logging.NOTSET):
        previous_class.__init__(self, name, level)
        self.addFilter(capture)

    captured_class = type('_CommandLineLogger', (previous_class,), {'__init__': _init})
    logging.setLoggerClass(captured_class)
    for existing in _every_logger():
        existing.addFilter(capture)

    def restore() -> None:
        global _command_line_restore
        if _command_line_restore is not restore:
            return
        _command_line_restore = None
        if logging.getLoggerClass() is captured_class:
            logging.setLoggerClass(previous_class)
        for known in _every_logger():
            known.removeFilter(capture)
        capture.handler = None
        if handler is not None:
            handler.close()

    _command_line_restore = restore
    return restore


def set_log_level(module_name: str, level: LogLevels):
    global global_loggers
    if module_name in global_loggers:
        global_loggers[module_name].setLevel(level)

def set_external_log_level(level: LogLevels):
    logging.getLogger('ib_async.wrapper').setLevel(level)
    logging.getLogger('ib_async.client').setLevel(level)
    logging.getLogger('ib_async.ib').setLevel(level)

def set_all_log_level(level: LogLevels):
    set_external_log_level(level)
    logging.getLogger().setLevel(level)

def suppress_external():
    set_external_log_level(LogLevels.ERROR)

def suppress_all():
    suppress_external()
    logging.getLogger().setLevel(logging.ERROR)

def verbose():
    set_all_log_level(LogLevels.DEBUG)

def get_callstack(frames: int = 0) -> List[str]:
    def walk_stack(frame: FrameType, counter: int = 1) -> List[str]:
        mod = inspect.getmodule(frame)
        m = mod.__name__ if mod else ''
        if frames > 0 and counter == frames:
            return [str(m + '.' + frame.f_code.co_name)]

        if frame.f_back:
            return [str(m + '.' + frame.f_code.co_name)] + walk_stack(frame.f_back, counter + 1)
        else:
            return [m + '.' + str(frame.f_code.co_name)]

    current_frame = inspect.currentframe()
    if current_frame and current_frame.f_back:
        return walk_stack(cast(FrameType, current_frame.f_back))
    return []


def log_callstack_debug(frames: int = 0, module_filter: str = ''):
    callstack = get_callstack(frames)
    if callstack:
        if module_filter:
            callstack = [a for a in callstack if module_filter in a]
        result = ' <- '.join(callstack)
        logging.debug(result)

def _secret_argument_name(name: str) -> bool:
    lowered = str(name).lower()
    return any(marker in lowered for marker in ('key', 'secret', 'password', 'token', 'credential'))


def log_method(func):
    global logging

    @wraps(func)
    def wrapper(*args, **kwargs):
        func_args = inspect.signature(func).bind(*args, **kwargs).arguments
        # Secret-looking arguments are logged as present/absent, never by value:
        # place_order_simple carries `approver_key`, and this line lands in
        # debug.log on the shared bind mount — exactly where the context the
        # key is withheld from can read it.
        func_args_str = ", ".join(
            f"{name} = {'<redacted>' if value else '<empty>'}" if _secret_argument_name(name)
            else f"{name} = {value!r}"
            for name, value in func_args.items() if name != 'self')
        logging.debug(f"{func.__module__}.{func.__qualname__}({func_args_str})")
        return func(*args, **kwargs)

    return wrapper
