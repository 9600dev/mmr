"""Is the gateway logged out of IBKR while its API port is up?

The state this decides (2026-12-10, paper, 1 h 45 min in the middle of the US
session): the gateway lost its IBKR session and ended behind a login dialog it
never dismissed. Its API port stayed open, so the Docker healthcheck and the
in-container watchdog read healthy; it kept answering the liveness probe
locally, so ``ib_answering`` stayed True; the socket between trader_service and
the gateway never dropped, so the reconnect loop had nothing to do. Only IB's
own messages said so - 1100 "connectivity lost", never answered, and every
class of data farm reported broken - and only trader_service hears those.

Pure decisions only: no clock, no file, no socket, no logging.

* Trader side: ``assess`` / ``continues`` / ``statement_of`` / ``render``.
  The Trader gathers the evidence at each pulse, calls these, and hands the
  rendered statement to a writer thread (``trader/trading/gateway_marker.py``),
  which puts one line in the directory both containers share.
* Gateway side: the watchdog is bash (the gateway image is not ours and has
  no Python). ``parse`` / ``effective_policy`` / ``watchdog_step`` /
  ``watchdog_gate`` are its SPECIFICATION, not code it runs. Sandbox tests
  (``tests/test_ib_gateway_watchdog_session.py``) and a differential test
  (``tests/test_gateway_watchdog_reference.py``) hold
  ``scripts/ib_gateway_watchdog.sh`` to them, and ``STATEMENT_PATTERN`` is
  compared with the script's ``UPSTREAM_RE`` character for character. Two
  implementations of one rule is the shape that produced the flip residual and
  the bar-quality mask; the remedy is the same as there.

THE CONTRACT RULE FOR THIS MODULE (the first in the repository with it):
contracts are ``deal.pre`` / ``deal.ensure`` with ``deal.safe`` and nothing
else. Never ``deal.has()`` or ``deal.pure``: those replace ``socket.socket``,
``sys.stdout`` and ``sys.stderr`` for the whole process around every call
(deal's ``HasPatcher``), and these functions run inside trader_service's pulse
while worker threads write files and log. Annotations are precise on purpose:
through a parameter annotated ``object`` CrossHair explores nothing useful and
reports a broken function as confirmed.
"""

from __future__ import annotations

import math
import re
from typing import NamedTuple, Optional, Tuple

import deal

OK, DOWN, PARTIAL, LOST = 'ok', 'down', 'partial', 'lost'
STATES = (OK, DOWN, PARTIAL, LOST)
MODES = ('paper', 'live')

# What bounds ``held_s`` (LOST) or what is missing (PARTIAL).
WHY_1100, WHY_FARMS, WHY_FARM_OK, WHY_TICK, WHY_LINK = '1100', 'farms', 'farm-ok', 'tick', 'link'

MAX_HELD = 9_999_999          # seven digits in the statement
MAX_EPOCH = 9_999_999_999     # ten digits, as the watchdog's own stamp
MAX_SEQ = 9_999_999_999
MAX_SPELL = 999_999_999

DEFAULT_NEED_S = 600          # the owner's "about ten minutes"
NEED_MIN_S = 60               # paper drills; a live trader_service refuses less than NEED_MIN_LIVE_S
NEED_MIN_LIVE_S = 600
NEED_MAX_S = 86_400
MAX_PULSE_GAP_S = 90.0        # three pulses: more than that between two looks is not "continuously"

# The watchdog's constants (scripts/ib_gateway_watchdog.sh), mirrored for the
# reference model. tests/test_gateway_watchdog_reference.py reads the script
# and compares.
STATEMENT_MAX_AGE_S = 120     # UPSTREAM_MAX_AGE
WATCH_CHECKS = 3              # UPSTREAM_CHECKS
REACH_CHECKS = 2              # UPSTREAM_REACH_CHECKS
RESTART_COOLDOWN_S = 1800     # RESTART_COOLDOWN

# One language for the statement, here and in the shell: the script's
# UPSTREAM_RE is '^' + this + '$'.
STATEMENT_PATTERN = (
    r'mmr-upstream-v1 state=(ok|down|partial|lost) mode=(paper|live) boot=([0-9a-f]{32}) '
    r'spell=(0|[1-9][0-9]{0,8}) seq=([1-9][0-9]{0,9}) at=([1-9][0-9]{0,9}) since=(0|[1-9][0-9]{0,9}) '
    r'held=(0|[1-9][0-9]{0,6}) need=([1-9][0-9]{1,4})')
_STATEMENT = re.compile(STATEMENT_PATTERN)
_BOOT = re.compile(r'[0-9a-f]{32}')
_STAMP = re.compile(r'[0-9]{1,10}')


class Evidence(NamedTuple):
    """What trader_service knows at one look, about ONE gateway connection."""
    socket_connected: bool                 # ib.isConnected() is True on the current IB object
    link_answering: Optional[bool]         # the last live round trip (None: none completed yet)
    lost_s: Optional[float]                # s since the first 1100 no 1101/1102 has answered, on this IB object
    farms_s: Optional[float]               # s every class of farm has been reported broken (None: not all are)
    farm_ok_s: Optional[float]             # s since any farm was last reported OK on this IB object
    tick_s: Optional[float]                # s since the last market-data tick (None: never)


class Assessment(NamedTuple):
    state: str          # OK | DOWN | PARTIAL | LOST
    held_s: float       # LOST: s the whole condition has held; PARTIAL: s the 1100 has gone unanswered; else 0
    why: str            # LOST: the evidence that bounds held_s; PARTIAL: what is missing; else ''


class Statement(NamedTuple):
    """The one line of ``upstream_state``."""
    state: str
    mode: str           # the trader's trading mode: a gateway acts only on its own
    boot: str           # this trader_service process (32 lower-case hex)
    spell: int          # changes whenever the condition was interrupted; 0 for ok / down
    seq: int            # +1 per statement made by this process
    at: int             # epoch s the statement was made
    since: int          # at - held for lost / partial; 0 for ok / down
    held: int           # whole s, rounded DOWN from Assessment.held_s
    need: int           # whole s the trader requires before a restart may be requested


class Watch(NamedTuple):
    """What the watchdog remembers between two of its checks."""
    streak: int         # consecutive checks of one advancing LOST statement, 0..WATCH_CHECKS
    boot: str
    spell: int
    seq: int
    reach_ok: int       # consecutive counted checks at which IBKR's login server was reachable, 0..REACH_CHECKS


NO_WATCH = Watch(0, '', 0, 0, 0)


class Policy(NamedTuple):
    policy: str         # restart | report | off
    reason: str         # armed | live-not-armed | set-report | set-off | invalid-setting | dual-mode | unknown-mode


def _age(value: Optional[float]) -> Optional[float]:
    """An age in seconds, or None. Unreadable or negative reads as 0: evidence
    that is 'just now' can only make the condition younger."""
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return 0.0
    if not math.isfinite(value) or value < 0:
        return 0.0
    return float(value)


def _assessment_is_sound(evidence: Evidence, result: Assessment) -> bool:
    if result.state not in STATES or not math.isfinite(result.held_s) or result.held_s < 0:
        return False
    if evidence.socket_connected is not True:
        return result == Assessment(DOWN, 0.0, '')
    if evidence.lost_s is None:
        return result == Assessment(OK, 0.0, '')
    if result.state == LOST:
        ages = [_age(evidence.lost_s), _age(evidence.farms_s), _age(evidence.farm_ok_s), _age(evidence.tick_s)]
        return (evidence.link_answering is True and evidence.farms_s is not None
                and all(age is None or result.held_s <= age for age in ages)
                and result.why in (WHY_1100, WHY_FARMS, WHY_FARM_OK, WHY_TICK))
    return result.state == PARTIAL and result.why in (WHY_LINK, WHY_FARMS)


@deal.ensure(lambda _: _assessment_is_sound(_.evidence, _.result))
@deal.safe
def assess(evidence: Evidence) -> Assessment:
    """The gateway's IBKR session as this connection shows it.

    LOST = the socket is up, IB answers the live probe, IB said 1100 on this
    connection and has not said 1101 / 1102 since, and every class of data farm
    is reported broken.  ``held_s`` is how long ALL of that has been true with
    nothing contradicting it: the youngest of the 1100, the farms going down,
    the last "farm is OK" and the last market-data tick.
    """
    if evidence.socket_connected is not True:
        return Assessment(DOWN, 0.0, '')
    lost = _age(evidence.lost_s)
    if lost is None:
        return Assessment(OK, 0.0, '')
    if evidence.link_answering is not True:
        # A silent link cannot deliver the 1102 either: the 1100 proves nothing.
        return Assessment(PARTIAL, lost, WHY_LINK)
    farms = _age(evidence.farms_s)
    if farms is None:
        return Assessment(PARTIAL, lost, WHY_FARMS)
    held, why = lost, WHY_1100
    for age, name in ((farms, WHY_FARMS), (_age(evidence.farm_ok_s), WHY_FARM_OK), (_age(evidence.tick_s), WHY_TICK)):
        if age is not None and age < held:
            held, why = age, name
    return Assessment(LOST, held, why)


@deal.ensure(lambda _: not _.result or (_.previous_held_s is not None and _.held_s >= _.previous_held_s
                                         and 0.0 <= _.elapsed_s <= MAX_PULSE_GAP_S))
@deal.safe
def continues(previous_held_s: Optional[float], elapsed_s: float, held_s: float) -> bool:
    """Is this look's LOST the same spell as the previous look's LOST?

    ``previous_held_s`` is None when the previous look was not LOST.  A gap of
    more than three pulses, or a ``held_s`` that went down (something
    contradicted the condition in between), starts another spell.
    """
    if previous_held_s is None:
        return False
    numbers = (previous_held_s, elapsed_s, held_s)
    if any(isinstance(n, bool) or not isinstance(n, (int, float)) or not math.isfinite(n) for n in numbers):
        return False
    return 0.0 <= elapsed_s <= MAX_PULSE_GAP_S and held_s >= previous_held_s


def _is_statement(statement: Statement) -> bool:
    """Well-formed AND telling one story (the watchdog applies the same rules)."""
    try:
        if not (statement.state in STATES and statement.mode in MODES
                and isinstance(statement.boot, str) and _BOOT.fullmatch(statement.boot) is not None
                and all(isinstance(n, int) and not isinstance(n, bool) for n in statement[3:])
                and 0 <= statement.spell <= MAX_SPELL and 1 <= statement.seq <= MAX_SEQ
                and 1 <= statement.at <= MAX_EPOCH and 0 <= statement.since <= MAX_EPOCH
                and 0 <= statement.held <= MAX_HELD and NEED_MIN_S <= statement.need <= NEED_MAX_S):
            return False
        if statement.state in (OK, DOWN):
            return statement.spell == 0 and statement.since == 0 and statement.held == 0
        if statement.at < statement.held or statement.since != statement.at - statement.held:
            return False
        return statement.state == PARTIAL or statement.spell >= 1
    except (TypeError, AttributeError, IndexError):
        return False


@deal.pre(lambda _: _.assessment.state in STATES and math.isfinite(_.assessment.held_s))
@deal.pre(lambda _: _.mode in MODES and isinstance(_.boot, str) and _BOOT.fullmatch(_.boot) is not None)
@deal.pre(lambda _: 0 <= _.spell <= MAX_SPELL and (_.spell >= 1 or _.assessment.state != LOST))
@deal.pre(lambda _: 1 <= _.seq <= MAX_SEQ and MAX_HELD <= _.now <= MAX_EPOCH
          and NEED_MIN_S <= _.need_s <= NEED_MAX_S)
@deal.ensure(lambda _: _is_statement(_.result) and _.result.state == _.assessment.state
             and _.result.held <= max(0.0, _.assessment.held_s) and _.result.at == _.now)
@deal.safe
def statement_of(assessment: Assessment, mode: str, boot: str, spell: int, seq: int, now: int,
                 need_s: int) -> Statement:
    """What to write for this assessment.  ``held`` is rounded DOWN: the
    statement never claims a second the trader did not measure.  ``spell`` is
    the caller's spell counter (>= 1 once a LOST spell has begun); it is
    written only while a 1100 stands (LOST / PARTIAL)."""
    if assessment.state not in (LOST, PARTIAL):
        return Statement(assessment.state, mode, boot, 0, seq, now, 0, 0, need_s)
    held = int(min(max(assessment.held_s, 0.0), float(MAX_HELD)))
    return Statement(assessment.state, mode, boot, spell, seq, now, now - held, held, need_s)


@deal.pre(lambda _: _is_statement(_.statement))
@deal.ensure(lambda _: parse(_.result) == _.statement and _.result.endswith('\n') and _.result.count('\n') == 1)
@deal.safe
def render(statement: Statement) -> str:
    """The one line the watchdog validates with one anchored pattern."""
    return ('mmr-upstream-v1 state={} mode={} boot={} spell={} seq={} at={} since={} held={} need={}\n'
            .format(*statement))


@deal.ensure(lambda _: _.result is None or (_is_statement(_.result) and isinstance(_.text, str)
                                             and render(_.result) == _.text))
@deal.safe
def parse(text: Optional[str]) -> Optional[Statement]:
    """A statement, or None for anything that is not EXACTLY one: one
    newline-terminated line in canonical form (no sign, no leading zero, no
    exponent, no stray space) whose fields tell one story.  The same language
    as the watchdog's ``UPSTREAM_RE`` plus its consistency checks."""
    if not isinstance(text, str) or not text.endswith('\n') or '\n' in text[:-1] or len(text) > 201:
        return None
    match = _STATEMENT.fullmatch(text[:-1])
    if match is None:
        return None
    state, mode, boot = match.group(1), match.group(2), match.group(3)
    spell, seq, at, since, held, need = (int(match.group(index)) for index in range(4, 10))
    statement = Statement(state, mode, boot, spell, seq, at, since, held, need)
    return statement if _is_statement(statement) else None


@deal.ensure(lambda _: _.result.policy in ('restart', 'report', 'off'))
@deal.ensure(lambda _: _.result.policy != 'restart' or (
    _.dual_mode is False and _.trading_mode in MODES and _.raw in ('', 'restart')
    and (_.trading_mode == 'paper' or _.live_arm == '1')))
@deal.ensure(lambda _: _.result.policy == 'off' or (_.dual_mode is False and _.trading_mode in MODES))
@deal.safe
def effective_policy(trading_mode: str, dual_mode: bool, raw: str, live_arm: str) -> Policy:
    """What the second trigger may do on this gateway.

    ``trading_mode``: the gateway's TRADING_MODE.  ``dual_mode``: DUAL_MODE=yes.
    ``raw``: MMR_GATEWAY_UPSTREAM_RECOVERY ('' when unset).  ``live_arm``:
    MMR_GATEWAY_UPSTREAM_RECOVERY_LIVE ('' when unset).  A LIVE gateway
    restarts only with the strict second arm; a typo never arms anything.
    """
    if dual_mode is not False or trading_mode == 'both':
        return Policy('off', 'dual-mode')
    if trading_mode not in MODES:
        return Policy('off', 'unknown-mode')
    if raw == 'off':
        return Policy('off', 'set-off')
    if raw == 'report':
        return Policy('report', 'set-report')
    if raw in ('', 'restart'):
        if trading_mode == 'live' and live_arm != '1':
            return Policy('report', 'live-not-armed')
        return Policy('restart', 'armed')
    return Policy('report', 'invalid-setting')


def _is_clock(now: Optional[int]) -> bool:
    return now is not None and not isinstance(now, bool) and isinstance(now, int) and 0 <= now <= MAX_EPOCH


def _step_is_sound(watch: Watch, present: bool, statement: Optional[Statement], now: Optional[int],
                   gateway_mode: str, reach: Optional[bool], result: Tuple[Watch, str]) -> bool:
    after, verdict = result
    if not (0 <= after.streak <= WATCH_CHECKS and 0 <= after.reach_ok <= REACH_CHECKS):
        return False
    if after.reach_ok > 0 and reach is not True:
        return False
    if after.reach_ok > after.streak:
        return False
    if verdict not in ('counting', 'due'):
        return after == NO_WATCH
    counted = (present and statement is not None and statement.state == LOST and statement.mode == gateway_mode
               and _is_clock(now) and now is not None and abs(now - statement.at) <= STATEMENT_MAX_AGE_S
               and after.boot == statement.boot and after.spell == statement.spell and after.seq == statement.seq
               and after.streak >= 1)
    if not counted or statement is None:
        return False
    if after.streak > 1 and not (watch.streak >= after.streak - 1 and watch.boot == statement.boot
                                 and watch.spell == statement.spell and statement.seq > watch.seq):
        return False
    if verdict == 'due':
        return after.streak == WATCH_CHECKS and statement.held >= statement.need
    return True


@deal.pre(lambda _: 0 <= _.watch.streak <= WATCH_CHECKS and 0 <= _.watch.reach_ok <= REACH_CHECKS)
@deal.ensure(lambda _: _step_is_sound(_.watch, _.present, _.statement, _.now, _.gateway_mode, _.reach, _.result))
@deal.safe
def watchdog_step(watch: Watch, present: bool, statement: Optional[Statement], now: Optional[int],
                  gateway_mode: str, reach: Optional[bool]) -> Tuple[Watch, str]:
    """What one watchdog check (API port up, policy not off) concludes from the statement file.

    ``present`` False: there is no file.  ``statement`` None with a file
    present: its contents are not a statement (``parse`` said so).  ``now``
    None: the clock cannot be read.  ``reach``: the TCP probe of IBKR's login
    server made at this check (True reachable / False not / None cannot tell);
    it is only made, and only matters, when the statement counts.

    'due' = this is the third (or later) consecutive check of one live,
    advancing LOST statement that is old enough: go on to ``watchdog_gate``.
    Every other verdict requests nothing, and all but 'counting' forget the
    streak.
    """
    if not present:
        return NO_WATCH, 'no-statement'
    if statement is None:
        return NO_WATCH, 'invalid'
    if statement.mode != gateway_mode:
        return NO_WATCH, 'foreign'
    if not _is_clock(now) or now is None:
        return NO_WATCH, 'clock'
    if abs(now - statement.at) > STATEMENT_MAX_AGE_S:
        return NO_WATCH, 'stale'
    if statement.state != LOST:
        return NO_WATCH, 'says-' + statement.state
    advancing = (watch.streak >= 1 and watch.boot == statement.boot and watch.spell == statement.spell
                 and statement.seq > watch.seq)
    streak = min(watch.streak + 1, WATCH_CHECKS) if advancing else 1
    if reach is True:
        reach_ok = min((watch.reach_ok if advancing else 0) + 1, REACH_CHECKS)
    else:
        reach_ok = 0
    after = Watch(streak, statement.boot, statement.spell, statement.seq, reach_ok)
    if streak < WATCH_CHECKS or statement.held < statement.need:
        return after, 'counting'
    return after, 'due'


def _stamp(text: Optional[str]) -> Optional[int]:
    """``last_restart`` as the watchdog reads it ($(cat) drops trailing
    newlines): None when it is not a stamp."""
    if not isinstance(text, str):
        return None
    body = text.rstrip('\n')
    return int(body) if _STAMP.fullmatch(body) is not None else None


@deal.ensure(lambda _: _.result != 'restart' or (
    _.policy == 'restart' and _.hold is False and _.reach is True and _.reach_ok >= REACH_CHECKS
    and _is_clock(_.now)
    and (_.stamp is None or (_stamp(_.stamp) is not None
                             and (_stamp(_.stamp) == 0 or _.now - _stamp(_.stamp) >= RESTART_COOLDOWN_S)))))
@deal.safe
def watchdog_gate(policy: str, hold: bool, reach: Optional[bool], reach_ok: int, stamp: Optional[str],
                  now: Optional[int]) -> str:
    """After 'due': may the restart be requested?  In the watchdog's order.

    ``hold``: the operator's hold file exists.  ``reach`` / ``reach_ok``: this
    check's probe and the count ``watchdog_step`` returned.  ``stamp``: the
    contents of ``last_restart`` (None: no file).  Only 'restart' exits 42.
    """
    if hold is not False:
        return 'held'
    if reach is None:
        return 'reach-unknown'
    if reach is not True:
        return 'unreachable'
    if reach_ok < REACH_CHECKS:
        return 'settling'
    last = 0
    if stamp is not None:
        read = _stamp(stamp)
        if read is None:
            return 'bad-restart-state'
        last = read
    if not _is_clock(now) or now is None:
        return 'clock'
    if last > 0 and now - last < RESTART_COOLDOWN_S:
        return 'cooldown'
    if policy != 'restart':
        return 'would-restart'
    return 'restart'
