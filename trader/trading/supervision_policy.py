"""Pure supervision policy: what a service does when its runtime task ends.

``strategy_service`` runs the strategy runtime as one asyncio task - a "generation". When that
task ends it decides one of three things:

    RESTART   build a NEW runtime generation, ``delay`` seconds from now
    EXIT      give up: stop the service (the launcher's supervisor takes over)
    WAIT      nothing: no new generation is built and the process stays as it is

WHY THIS MODULE EXISTS
    The decision lived inline in a done-callback inside ``strategy_service.main``, a module no
    test imported. A service that never restarts, one that restarts with no limit and no delay,
    and one that restarts a CANCELLED runtime as if it had crashed each passed the whole suite
    (verification plan, wave 2, G107). Extracted, the decision is a total function of five facts
    and three constants, so it is contract-checked at runtime, symbolically checked by CrossHair
    and mutation-tested, and ``tests/invariants/test_supervision_policy.py`` states it for all
    inputs.

WHAT IT DECIDES TODAY (the contract states exactly this - it is not a judgement that it is right)
    * a stop that was asked for (a signal) is never answered with a new generation, and the
      ending is not counted - whatever the task ended with;
    * a task that ended cancelled, or returned without an exception, did not crash: WAIT. The
      process then stays up with no runtime in it;
    * every other ending is a crash and is counted. Up to ``max_restarts`` crashes are answered
      with RESTART after ``min(delay_base * count, delay_cap)`` seconds - the n-th crash waits n
      times the base, up to the cap; the crash after that is answered with EXIT.

WHAT IT IS NOT
    It does not say whether a new generation may be built beside an old one whose executor was
    only told to stop: the old worker thread is not joined and its authority is not revoked.
    That is owner decision 21, pinned in ``tests/test_runtime_generation_restart.py``.
"""

from typing import NamedTuple

import deal

RESTART = 'restart'
EXIT = 'exit'
WAIT = 'wait'


class Supervision(NamedTuple):
    """The answer to one ending of the runtime task."""
    action: str            # RESTART, EXIT or WAIT
    restart_count: int     # crashes counted so far, this ending included when it is one
    delay: int             # seconds before the new generation is started; 0 unless RESTART


@deal.safe
@deal.ensure(
    lambda _: _.result.action in (RESTART, EXIT, WAIT),
    message='the decision is one of restart, exit and wait')
@deal.ensure(
    lambda _: (bool(_.crashed) and not _.cancelled and not _.stopping) == (_.result.action != WAIT),
    message='a requested stop, a cancellation or a clean return was restarted - or a crash was ignored')
@deal.ensure(
    lambda _: _.result.restart_count == _.restart_count + (0 if _.result.action == WAIT else 1),
    message='a crash is counted exactly once, and nothing else is counted')
@deal.ensure(
    lambda _: _.result.action != RESTART or _.result.restart_count <= _.max_restarts,
    message='restarted more often than the limit allows')
@deal.ensure(
    lambda _: _.result.action != EXIT or _.result.restart_count > _.max_restarts,
    message='gave up before the limit was reached')
@deal.ensure(
    lambda _: _.result.delay == (min(_.delay_base * _.result.restart_count, _.delay_cap)
                                 if _.result.action == RESTART else 0),
    message='the restart delay is the base times the crash count, capped; nothing else waits')
def restart_decision(stopping: bool, cancelled: bool, crashed: bool, restart_count: int,
                     max_restarts: int, delay_base: int, delay_cap: int) -> Supervision:
    """Decide what follows one ending of the runtime task.

    ``stopping``       a stop of the service was asked for before the task ended
    ``cancelled``      the task ended cancelled
    ``crashed``        the task ended with an exception
    ``restart_count``  crashes counted before this ending
    ``max_restarts``   crashes answered with a restart before the service gives up
    ``delay_base``     seconds the first restart waits; the n-th waits n times as long ...
    ``delay_cap``      ... up to this many seconds

    Total: every combination of inputs has an answer, and nothing is raised.
    """
    if stopping or cancelled or not crashed:
        return Supervision(WAIT, restart_count, 0)
    count = restart_count + 1
    if count > max_restarts:
        return Supervision(EXIT, count, 0)
    return Supervision(RESTART, count, min(delay_base * count, delay_cap))
