"""The trader's half of the gateway recovery that is not a pure decision.

A gateway logged out of IBKR with its API port up (2026-12-10) can only be
restarted from inside the gateway container, by its watchdog; only
trader_service hears IB say the session is lost. The two meet in one directory
both containers already share (``<tws_settings>/.mmr-recovery``): trader_service
states what its connection shows in ``upstream_state``, one line, every pulse;
the watchdog reads it. The decisions are in ``gateway_recovery.py`` (pure,
contracted, mutation-tested). This module holds the two stateful pieces the
Trader owns, kept out of ``trading_runtime.py`` so they can be tested without
a Trader:

``UpstreamWatch``  what ONE trader_service process knows about the gateway's
                   IBKR session: per-connection evidence and the spell /
                   sequence bookkeeping. No I/O and no clock of its own -
                   every time is passed in.
``MarkerWriter``   the only code that touches the shared directory: one atomic
                   write at a time on a thread of its own, the newest statement
                   wins, never raises, never on the event loop.

Three rules that are easy to break and matter:

* The trader NEVER creates the directory. It is the watchdog's (it holds the
  cooldown stamp), and a directory created first under another uid would make
  the watchdog's own ``mktemp`` fail - "restart state unavailable; not
  intervening" - for BOTH of its triggers.
* A test run never gets the default directory: it is the one the RUNNING
  gateway's watchdog reads, and the suite calls ``_log_pulse()`` on bare
  Traders. Under ``MMR_PYTEST`` there is no default.
* Nothing here can permit a restart. A file in the shared directory can ask
  (the statement) and can withhold (the operator's ``hold``); what a gateway
  may do comes from the gateway container's environment alone.

No ``deal`` decorators here (the precedent is ``ib_farms.py``).
"""

from __future__ import annotations

import asyncio
import logging
import os
import re
import tempfile
import threading
import time
from typing import Any, Callable, Dict, NamedTuple, Optional, Tuple

from trader.trading import gateway_recovery as recovery

Assessment, Evidence, Statement = recovery.Assessment, recovery.Evidence, recovery.Statement

DEFAULT_DIRECTORY = '~/.local/share/mmr/tws_settings/.mmr-recovery'
DIRECTORY_ENV = 'MMR_GATEWAY_RECOVERY_DIR'
STATEMENT_FILE = 'upstream_state'           # written here, read by the gateway's watchdog
WATCHDOG_FILE = 'watchdog_state'            # written by the watchdog; information only
RESTART_LOG = 'restart_log'                 # appended by the watchdog; information only
HOLD_FILE = 'hold'                          # created by the operator
REPEAT_ALERT_S = 1800.0                     # an ERROR that still stands is said again this often
WATCHDOG_SILENT_CHECKS = 3                  # this many check intervals without a new line: nobody is reading


def lost_after_seconds(raw: Any, live: bool) -> int:
    """``gateway_lost_after_s``: 0 = assess and publish nothing; otherwise whole
    seconds, 60..86400 on paper and 600..86400 on live (anything shorter is a
    paper drill setting).  Anything else refuses to start the service."""
    low = recovery.NEED_MIN_LIVE_S if live else recovery.NEED_MIN_S
    try:
        if isinstance(raw, bool):
            raise ValueError
        value = float(raw)
        if value != value or value in (float('inf'), float('-inf')) or value != int(value):
            raise ValueError
    except (TypeError, ValueError):
        raise ValueError(
            f'gateway_lost_after_s={raw!r} is not a whole number of seconds (0 switches the IBKR-session '
            f'statement for the gateway watchdog off; otherwise {low}..{recovery.NEED_MAX_S})') from None
    seconds = int(value)
    if seconds != 0 and not low <= seconds <= recovery.NEED_MAX_S:
        raise ValueError(
            f'gateway_lost_after_s={raw!r} is outside {low}..{recovery.NEED_MAX_S} seconds for a '
            f'{"live" if live else "paper"} trader_service (0 switches it off'
            + ('; less than 600 is a paper drill setting)' if live else ')'))
    return seconds


def marker_directory(environ: Optional[Dict[str, str]] = None) -> Optional[str]:
    """Where the statement goes, or None when this process must not publish.

    The default is the directory the RUNNING gateway's watchdog reads, so a
    test run never gets it: under pytest (``MMR_PYTEST``) there is no default,
    only an explicit ``MMR_GATEWAY_RECOVERY_DIR``.
    """
    env = os.environ if environ is None else environ
    override = (env.get(DIRECTORY_ENV) or '').strip()
    if override:
        return os.path.expanduser(override)
    if env.get('MMR_PYTEST'):
        return None
    return os.path.expanduser(DEFAULT_DIRECTORY)


class WatchdogState(NamedTuple):
    """The one line of ``watchdog_state``: what the gateway's monitor last concluded."""
    at: int                  # epoch s, by the GATEWAY's clock
    gateway: str             # paper | live | both | unknown
    policy: str              # restart | report | off
    reason: str
    interval: int            # s between its checks (300; less only in a paper drill)
    checks: int
    verdict: str


_WATCHDOG = re.compile(r'mmr-watchdog-v1 at=([0-9]{1,10}) gateway=(paper|live|both|unknown) '
                       r'policy=(restart|report|off) reason=([a-z-]{1,30}) interval=([0-9]{1,4}) '
                       r'checks=([0-9]) verdict=([a-z-]{1,40})')
_RESTART = re.compile(r'mmr-restart-v1 at=([0-9]{1,10}) cause=(upstream|api-port) action=(restart|would-restart) '
                      r'gateway=(paper|live|both|unknown) policy=(restart|report|off) checks=([0-9]) :: (.{1,220})')


# Every verdict the gateway's monitor can publish in ``watchdog_state``, by what
# it means for a statement that is DUE (lost, old enough, read at three
# checks). This is what trader_service tells the operator the watchdog will do,
# so it has to be what the watchdog does: until 2026-12-11 the trader went on
# saying "the watchdog restarts the gateway container once it has read this at
# 3 consecutive checks" while the watchdog said `not intervening` at every one
# of them - for good, with no `Peer` in jts.ini or an invalid cooldown stamp.
# tests/test_gateway_watchdog_reference.py holds WATCHDOG_VERDICTS to the
# verdicts the script can publish: a new one there fails until it is
# classified here.
#
# Nothing stands in the way that the policy and the hold file do not already
# say. (`held` is the watchdog's reading of a hold file the trader reads for
# itself: it may be gone since the check.)
WATCHDOG_PROCEEDING = ('started', 'off', 'no-statement', 'says-ok', 'says-down', 'says-partial', 'counting', 'held',
                       'would-restart', 'restart-requested')
# It reads the statement and cannot use it.
WATCHDOG_UNUSABLE = ('stale', 'foreign', 'invalid', 'clock')
# The restart is being withheld: what is in the way, and what ends that on a
# gateway that restarts.
WATCHDOG_OBSTACLES: Dict[str, Tuple[str, str]] = {
    'unreachable': (
        "at its last check IBKR's login server could not be reached from the gateway container, so a restart - "
        'also one made by hand - could not log in',
        'It restarts the gateway once the server has answered at %d consecutive checks' % recovery.REACH_CHECKS),
    'reach-unknown': (
        "it cannot tell whether IBKR's login server is reachable from the gateway container (no usable Peer in the "
        "gateway's jts.ini, or its probe cannot run; the gateway log says which)",
        'Nothing will be restarted until that is fixed'),
    'settling': (
        "IBKR's login server has only just become reachable from the gateway container, and the gateway gets one "
        'more check to recover by itself',
        'It restarts the gateway at its next check if this still stands'),
    'bad-restart-state': (
        'it cannot read its cooldown stamp (.mmr-recovery/last_restart is not a valid stamp)',
        'Nothing will be restarted, by either of its triggers, until that file is repaired or removed'),
    'restart-state-unavailable': (
        'it cannot write its cooldown stamp in .mmr-recovery',
        'Nothing will be restarted, by either of its triggers, until it can'),
    'cooldown': (
        'it is inside the 30-minute cooldown of its last restart of the gateway',
        'It restarts the gateway when the cooldown ends, if this still stands'),
    # Published while the closed checks are being COUNTED. A port restart that
    # is due and that the block the two triggers share declines is published
    # with the block's reason and read by it - `bad-restart-state`,
    # `restart-state-unavailable` and `cooldown` as their entries here; `clock`
    # as a line the monitor could not put a time on (WATCHDOG_NO_CLOCK, below)
    # or, when its clock failed at that one reading and answered at the next,
    # as WATCHDOG_UNUSABLE - so the sentence below is not said beside a monitor
    # that has just declined to. (Until the second review of 2026-12-11 the
    # monitor published a declined restart's reason for the session trigger
    # only, and this WAS said, for good with an invalid stamp.)
    'api-port-closed': (
        "it found the gateway's API port closed at its last check, and it reads this statement only while the port "
        'is open',
        'Its API-port trigger restarts the gateway after three such checks'),
    'probe-unavailable': (
        'its own probe of the API port cannot run (`probe unavailable` in the gateway log), so it is not reading '
        'this statement',
        'Nothing will be restarted, by either of its triggers, until that is fixed'),
}
WATCHDOG_VERDICTS = frozenset(WATCHDOG_PROCEEDING) | frozenset(WATCHDOG_UNUSABLE) | frozenset(WATCHDOG_OBSTACLES)

# `at=0` in ``watchdog_state`` is not a time. It is what the monitor writes
# when it cannot read the gateway container's clock (``date`` failed, or
# answered with something that is not a time): its word for "I have no clock",
# whatever verdict stands beside it. Read as a time it is a line from 1970 -
# "NO gateway watchdog is reading it ... or its monitor is not running", and
# `mmr verify` advising a restart of the gateway container "to load the new
# monitor" (a phone login on live) - beside a monitor that IS running and has
# just said why it does nothing. That is what the trader said, for a declined
# restart of EITHER trigger, until the final review of 2026-12-11.
#
# Without a clock the monitor restarts nothing: it does not count a statement
# whose age it cannot tell, and the block the two triggers share declines. How
# OLD such a line is cannot be told from it, so this says what the monitor
# last wrote, not that it is still running.
WATCHDOG_NO_CLOCK = ("the gateway watchdog has no clock (the gateway container's `date` failed, or did not answer "
                     'with a time, when it last wrote its state): nothing will be restarted, by either of its '
                     'triggers, until it has one')


def watchdog_withholds(verdict: str) -> str:
    """On a gateway that restarts: why, with this verdict, it is not restarting
    now, and what ends that. '' when nothing is being withheld."""
    if verdict in WATCHDOG_UNUSABLE:
        return ('the watchdog cannot use this statement (it last read it as %s): nothing will be restarted until '
                'that is fixed' % verdict)
    obstacle = WATCHDOG_OBSTACLES.get(verdict)
    if obstacle is None:
        return ''
    return 'the watchdog is withholding the restart: %s. %s' % obstacle


def watchdog_would_withhold(verdict: str) -> str:
    """On a gateway that only reports: the sentence saying that an ARMED one
    would not be restarting either, and why ('' when it would). Report mode is
    how the operator learns what arming would do; an obstacle found there is
    the thing to fix before arming - and "could not be reached" also says what
    a restart made by hand would meet."""
    obstacle = WATCHDOG_OBSTACLES.get(verdict)
    return '' if obstacle is None else 'Armed, it would be withholding the restart as well: %s' % obstacle[0]


# The end of the trader's "logged out" ERROR: what a person can do about it.
# In every case but one that is a restart of the gateway container. The one is
# a login server that is out of reach from the gateway container: the same
# line has just said that a restart made by hand could not log in either, and
# until 2026-12-11 it went on to recommend one.
BY_HAND = ('By hand: `docker restart` the ib-gateway container (on a live account the new login needs the IBKR '
           'Mobile approval)')
NOT_BY_HAND = ('Do not restart the gateway by hand while that lasts: the new login could not complete either, and '
               'the session may resume by itself once the server can be reached')
# ... and what not to do in any case. The reflex is to restart the service
# that is complaining. A new trader_service has heard no 1100: it states `ok`,
# every status flag reads healthy again, and the recovery is disarmed for this
# outage (evidence belongs to one connection - docs/AUDIT_ROADMAP.md J1).
NOT_THE_TRADER = ('Do not restart trader_service instead: a new process has not heard the 1100, so it would report '
                  'a healthy gateway and state nothing for the watchdog')


def operator_advice(prospect: str) -> str:
    """The sentences that end "the gateway has been logged out of IBKR ...",
    for what that line has just said the watchdog will do."""
    by_hand = NOT_BY_HAND if WATCHDOG_OBSTACLES['unreachable'][0] in prospect else BY_HAND
    return '%s. %s.' % (by_hand, NOT_THE_TRADER)


def look_first(prospect: str) -> str:
    """The sentence that ends "... `lost`, but not yet for long enough to be
    acted on ...", for what that line has just said the watchdog would do. A
    sign of life started the count again, so the gateway may not be logged
    out at all: look before restarting anything - and do not restart it into
    a login server the same line has just said is out of reach."""
    if WATCHDOG_OBSTACLES['unreachable'][0] in prospect:
        return 'Check the gateway (VNC). %s.' % NOT_BY_HAND
    return 'Check the gateway (VNC) and restart it by hand if it is logged out.'


def parse_watchdog_state(text: Any) -> Optional[WatchdogState]:
    """``watchdog_state`` read strictly: exactly one line of the format, or None."""
    if not isinstance(text, str):
        return None
    match = _WATCHDOG.fullmatch(text.rstrip('\n'))
    if match is None:
        return None
    return WatchdogState(int(match.group(1)), match.group(2), match.group(3), match.group(4),
                         int(match.group(5)), int(match.group(6)), match.group(7))


class RestartRecord(NamedTuple):
    at: int
    cause: str               # upstream | api-port
    action: str              # restart | would-restart
    gateway: str
    statement: str           # the trader's statement the request was made on, verbatim; '-' for api-port


def last_restart_record(text: Any, action: str = 'restart') -> Optional[RestartRecord]:
    """The newest line of ``restart_log`` with that action; None when there is none."""
    if not isinstance(text, str):
        return None
    for line in reversed(text.splitlines()):
        match = _RESTART.fullmatch(line)
        if match is not None and match.group(3) == action:
            return RestartRecord(int(match.group(1)), match.group(2), match.group(3), match.group(4), match.group(7))
    return None


class Observation(NamedTuple):
    assessment: Assessment
    statement: Statement
    alert: str               # '' | 'lost' | 'unasserted' | 'over'  - what to say now


class UpstreamWatch:
    """What ONE trader_service process knows about the gateway's IBKR session."""

    def __init__(self, boot: str, mode: str, need_s: int) -> None:
        self.boot, self.mode, self.need_s = boot, mode, need_s
        self._lost: Optional[Tuple[Any, float, float]] = None   # (IB object, monotonic, epoch) of the FIRST unanswered 1100
        self._farm_ok: Optional[Tuple[Any, float]] = None       # (IB object, monotonic) of the last "farm is OK"
        self._previous: Optional[Tuple[float, float]] = None    # (held_s, monotonic) of the last LOST observation
        self._spell = 0                                         # +1 each time a LOST spell begins
        self._seq = 0
        self._said = ''                                         # the ERROR this 1100 has had: '' | lost | unasserted
        self._said_at = 0.0

    # -- events (called from Trader._on_ib_error / _on_farm_ok; attribute writes only) --

    def lost(self, connection: Any, monotonic: float, epoch: float) -> None:
        """1100. Only the first of a spell sets the clock (up to six arrive)."""
        if self._lost is None or self._lost[0] is not connection:
            self._lost = (connection, monotonic, epoch)
            self._said = ''

    def restored(self) -> None:
        """1101 / 1102."""
        self._lost = None

    def farm_ok(self, connection: Any, monotonic: float) -> None:
        self._farm_ok = (connection, monotonic)

    def lost_since(self, connection: Any) -> Optional[Tuple[float, float]]:
        """(monotonic, epoch) of the first unanswered 1100 delivered by ``connection``."""
        lost = self._lost
        return (lost[1], lost[2]) if lost is not None and lost[0] is connection else None

    # -- the pulse (and the moments something is withdrawn) --

    def evidence(self, connection: Any, socket_connected: bool, link_answering: Optional[bool],
                 farms_s: Optional[float], tick_s: Optional[float], monotonic: float) -> Evidence:
        """Only what THIS connection was told counts; while the socket is down
        nothing does (the 1100 and the farm list are the previous connection's)."""
        lost = self._lost
        ok = self._farm_ok
        return Evidence(
            socket_connected=socket_connected is True,
            link_answering=link_answering,
            lost_s=(monotonic - lost[1]) if lost is not None and lost[0] is connection else None,
            farms_s=farms_s,
            farm_ok_s=(monotonic - ok[1]) if ok is not None and ok[0] is connection else None,
            tick_s=tick_s,
        )

    def observe(self, evidence: Evidence, monotonic: float, epoch: float) -> Observation:
        """Assess, number the statement, and say whether a line is due in the log."""
        assessment = recovery.assess(evidence)
        if assessment.state == recovery.LOST:
            previous = self._previous
            if previous is None or not recovery.continues(previous[0], monotonic - previous[1],
                                                          assessment.held_s):
                self._spell = self._spell % recovery.MAX_SPELL + 1       # another spell
            self._previous = (assessment.held_s, monotonic)
        else:
            self._previous = None
        self._seq = self._seq % recovery.MAX_SEQ + 1
        now = int(min(max(epoch, float(recovery.MAX_HELD)), float(recovery.MAX_EPOCH)))
        statement = recovery.statement_of(assessment, self.mode, self.boot, self._spell, self._seq, now, self.need_s)
        return Observation(assessment, statement, self._alert(evidence, assessment, monotonic))

    def _alert(self, evidence: Evidence, assessment: Assessment, monotonic: float) -> str:
        unanswered = evidence.lost_s if evidence.socket_connected else None
        mature = assessment.state == recovery.LOST and assessment.held_s >= self.need_s
        wanted = 'lost' if mature else ('unasserted' if unanswered is not None and unanswered >= self.need_s else '')
        if wanted:
            # Once when it starts, again when it changes kind, and every half hour while it stands.
            if self._said != wanted or monotonic - self._said_at >= REPEAT_ALERT_S:
                self._said, self._said_at = wanted, monotonic
                return wanted
            return ''
        if self._said and unanswered is None:
            self._said = ''
            return 'over'
        return ''


def _describe(ex: BaseException, directory: str) -> str:
    """One stable text per kind of failure. The WARNING is said when the
    problem CHANGES, and the system's own message names a different temporary
    file at every attempt: read as it stands, a directory this process cannot
    write would be one WARNING per pulse for ever."""
    reason = getattr(ex, 'strerror', None)
    if reason:
        return f'{type(ex).__name__}: {reason}: {directory}'
    return f'{type(ex).__name__}: {ex}'


class MarkerWriter:
    """Writes the statement file.  One write at a time, on its own short-lived
    thread; while one is out the newest statement waits and older ones are
    dropped, so a "lost" can never land on top of the "ok" that followed it.
    Never blocks the caller (unless there is no running loop: start-up,
    shutdown, a synchronous test - then it writes where it stands) and never
    raises."""

    def __init__(self, directory: Optional[str], log: Any = None) -> None:
        self.directory = directory
        self.log = log or logging.getLogger('gateway_marker')
        self._pending: Optional[str] = None
        self._thread: Optional[threading.Thread] = None
        self._lock = threading.Lock()
        self._problem: Optional[str] = None
        self.seen: Dict[str, Any] = {}           # what the last write found beside the statement
        self.on_seen: Optional[Callable[[Dict[str, Any]], None]] = None

    # -- blocking half (the writer thread, start-up, shutdown) --

    def write(self, text: str) -> Dict[str, Any]:
        """Replace the statement atomically, then read what the watchdog left.
        Returns ``{'error', 'watchdog', 'restart_log', 'hold', 'read_at'}``."""
        result: Dict[str, Any] = {'error': None, 'watchdog': None, 'restart_log': None, 'hold': False,
                                  'read_at': time.time()}
        directory = self.directory
        if not directory:
            result['error'] = 'off'
            return result
        temporary = None
        try:
            if not os.path.isdir(directory):
                # The directory is the watchdog's: creating it here under another uid
                # would lock the watchdog out of its own cooldown stamp.
                raise FileNotFoundError(f'{directory} does not exist (the gateway watchdog creates it)')
            handle, temporary = tempfile.mkstemp(prefix=f'.{STATEMENT_FILE}.', dir=directory)
            try:
                os.write(handle, text.encode('ascii'))
                os.fsync(handle)
                os.fchmod(handle, 0o644)         # the gateway's user must be able to read it
            finally:
                os.close(handle)
            os.replace(temporary, os.path.join(directory, STATEMENT_FILE))
            temporary = None
        except (OSError, ValueError) as ex:
            result['error'] = _describe(ex, directory)
            if temporary is not None:
                try:
                    os.unlink(temporary)
                except OSError:
                    pass
            return result
        try:
            path = os.path.join(directory, WATCHDOG_FILE)
            if os.path.isfile(path):             # only ever a regular file
                with open(path, 'r', encoding='ascii', errors='replace') as state:
                    result['watchdog'] = state.read(512)
        except OSError:
            pass
        try:
            # Only the tail: the log grows by a line per restart request.
            path = os.path.join(directory, RESTART_LOG)
            if os.path.isfile(path):
                with open(path, 'rb') as tail:
                    tail.seek(0, os.SEEK_END)
                    tail.seek(max(0, tail.tell() - 4096))
                    result['restart_log'] = tail.read().decode('ascii', errors='replace')
        except OSError:
            pass
        result['hold'] = os.path.lexists(os.path.join(directory, HOLD_FILE))
        return result

    # -- non-blocking half (the event loop) --

    def submit(self, text: str) -> None:
        try:
            try:
                loop: Optional[asyncio.AbstractEventLoop] = asyncio.get_running_loop()
            except RuntimeError:
                loop = None
            thread: Optional[threading.Thread] = None
            with self._lock:
                if self._thread is not None:
                    self._pending = text         # the thread writes it next; an older waiting one is dropped
                    return
                if loop is not None:
                    self._pending = text
                    thread = self._thread = threading.Thread(target=self._run, args=(loop,), name='gateway-marker',
                                                             daemon=True)
            if thread is None:                   # start-up, shutdown, a synchronous test
                self._finish(self.write(text))
                return
            try:
                thread.start()
            except BaseException:
                # A thread that never ran never clears the busy state: left as
                # it is, every later statement would wait for it for good.
                with self._lock:
                    self._thread, self._pending = None, None
                raise
        except Exception as ex:                  # the pulse must never die of this
            self.log.warning('gateway recovery statement not written: %s', ex)

    def _run(self, loop: asyncio.AbstractEventLoop) -> None:
        while True:
            with self._lock:
                text, self._pending = self._pending, None
                if text is None:
                    # The thread clears its own busy state. (A writer that left
                    # this to a loop callback stopped for good when a loop
                    # closed with a write outstanding.)
                    self._thread = None
                    return
            try:
                result = self.write(text)
            except Exception as ex:
                result = {'error': f'{type(ex).__name__}: {ex}', 'watchdog': None, 'restart_log': None,
                          'hold': False, 'read_at': time.time()}
            try:
                loop.call_soon_threadsafe(self._finish, result)      # Trader state is touched on the loop
            except RuntimeError:                 # the loop is gone (shutdown): finish here
                self._finish(result)

    def drain(self, timeout: float = 2.0) -> bool:
        """Wait (in a worker thread - never on the loop) until nothing is out or
        waiting.  For shutdown, so the last statement is the one on disk."""
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            with self._lock:
                if self._thread is None and self._pending is None:
                    return True
            time.sleep(0.01)
        return False

    def _finish(self, result: Dict[str, Any]) -> None:
        try:
            problem = result.get('error')
            if problem != self._problem:
                if problem and problem != 'off':
                    self.log.warning(
                        'cannot write the gateway recovery statement (%s): the gateway watchdog will NOT restart '
                        'the gateway for a lost IBKR upstream session until this is fixed', problem)
                elif self._problem and self._problem != 'off':
                    self.log.info('the gateway recovery statement is being written again')
                self._problem = problem
            self.seen = result
            callback = self.on_seen
            if callback is not None:
                callback(result)
        except Exception as ex:
            self.log.warning('gateway recovery: reading the watchdog state failed: %s', ex)
