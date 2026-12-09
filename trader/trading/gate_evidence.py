"""Does this gate record authorise an OPENING order? The spend-time evidence rule.

WHY THIS MODULE EXISTS
    ``ApprovedOrder`` makes "this order went through the gate" a type: the
    placement chokepoint accepts nothing else. But minting verifies nothing (a
    human-owned invariant pins that a token may be minted with an empty
    record), so the type alone only ever proved that somebody called mint. The
    EVIDENCE is demanded where the token is spent:
    ``TradeExecutioner.subscribe_place_order_direct`` refuses an
    exposure-increasing token unless its record says a gate approved it.

    That rule lived inline in the chokepoint, where it could be neither
    contracted, symbolically checked nor mutation-tested, and it showed:
    dropping ``unevaluable`` from it passed 1,205 tests. That half is what
    gives the four-state check vocabulary teeth, and it is the only thing left
    between an open and the broker when an upstream refusal (an unreadable
    margin, a restored database) is lost on the way. The rule is extracted
    here verbatim; the chokepoint calls it and keeps the logging and the
    refusal it returns.

THE RULE, AS IT IS TODAY
    A record maps the name of a check to its state, optionally followed by
    ``:<detail>`` — ``pass``, ``fail``, ``skipped:<why>``,
    ``unevaluable:<what>`` (``RiskGateResult.checks``). It authorises an
    opening order iff

      * it is not empty, and
      * no entry's state is ``fail`` (the check ran and refused) or
        ``unevaluable`` (its input could not be read: the gate has no more
        idea than we do whether the order is safe).

    ``skipped:`` means the check did not APPLY (a forex conversion is not
    position concentration) and does not disqualify. The state is the text
    before the FIRST colon, compared exactly.

WHAT IT DOES NOT DO — unchanged by the extraction, and not endorsed by it
    It is a DENYLIST of two exact states. Any other text is accepted
    (``'FAIL'``, ``'failed'``, ``'error:gate crashed'``, ``None``), and no
    particular check has to be present (``{'unrelated': 'pass'}`` authorises).
    An allowlist with mandatory dimensions is a behaviour change that needs
    the owner; it is stated as a strict xfail in
    ``tests/invariants/test_gate_evidence.py``, not implemented here.

    Exits never reach this function. They are not gate-refusable and
    legitimately carry an empty record.

CONTRACTS
    No ``deal.has()`` / ``deal.pure``: at runtime those swap ``sys.stdout``,
    ``sys.stderr`` and ``socket.socket`` process-wide for the duration of the
    call, and this runs on the placement path of a multi-threaded service.
    No ``deal.raises`` either, so a malformed record (not a mapping, names
    that cannot be sorted) raises exactly what it raised inline. The
    postconditions state the rule in a form that shares no expression with
    the body, so a change to the body is a contract violation at runtime and
    a counterexample for CrossHair.

    A postcondition must not ask more of a record than the rule does. The
    inline rule read a record through two things only, its truthiness and
    ``items()``, and so do the postconditions: an object that offers nothing
    else of a mapping (no ``values()``, no ``len()``) is judged exactly as it
    was inline. (Two of them read ``values()`` when this module was first
    extracted; such an object then raised ``AttributeError`` out of the
    chokepoint where the inline rule had answered. No mint site produces one
    — the record is a dict on both order paths — but it was a difference.)

    What a contract cannot avoid is reading the record AGAIN, after the body
    has answered. A record that answers a second read differently — an
    ``items()`` that can be consumed once, a state whose ``str()`` changes —
    can therefore fail a postcondition where the inline rule returned its
    answer. The call then raises: the function never returns an answer the
    inline rule would not have given, and nothing is placed.
"""

from typing import Mapping, Optional

import deal


@deal.ensure(
    lambda _: _.result == (
        str(_.value) in ('fail', 'unevaluable')
        or str(_.value).startswith(('fail:', 'unevaluable:'))),
    message='a recorded check disqualifies exactly when its state is fail or unevaluable')
def disqualifies(value: object) -> bool:
    """True iff the STATE of one recorded check — the text before its first
    ``:`` — is ``fail`` or ``unevaluable``.

    ``value`` is whatever the record holds; it is read through ``str`` as the
    inline rule read it, so a non-string is judged by its text (``None`` is
    the state ``'None'`` and does not disqualify).
    """
    return str(value).split(':', 1)[0] in ('fail', 'unevaluable')


# A reason must be non-empty: the chokepoint branches on `is not None`, but an
# empty reason would print as nothing in the refusal and in the log.
@deal.ensure(
    lambda _: _.result is None or len(_.result) > 0,
    message='a refusal reason must never be the empty string')
# Authorising IMPLIES evidence. These two are the safety half: a body loosened
# into accepting an empty record, or one that holds a failed or unevaluable
# check, violates one of them.
@deal.ensure(
    lambda _: _.result is not None or bool(_.checks),
    message='authorised an opening order that carries no gate record')
@deal.ensure(
    lambda _: _.result is not None or not any(
        str(state) in ('fail', 'unevaluable') or str(state).startswith(('fail:', 'unevaluable:'))
        for _name, state in (_.checks or {}).items()),
    message='authorised an opening order whose record holds a failed or unevaluable check')
# Refusing IMPLIES a reason. Without this half a body that refuses everything
# satisfies the two above; today's rule refuses nothing else.
@deal.ensure(
    lambda _: _.result is None or not _.checks or any(
        str(state) in ('fail', 'unevaluable') or str(state).startswith(('fail:', 'unevaluable:'))
        for _name, state in _.checks.items()),
    message='refused a record that is not empty and holds no failed or unevaluable check')
@deal.ensure(
    lambda _: _.result is None or all(
        repr(name) in _.result for name, state in (_.checks or {}).items()
        if str(state) in ('fail', 'unevaluable') or str(state).startswith(('fail:', 'unevaluable:'))),
    message='a refusal must name every failed or unevaluable check')
def record_refusal(checks: Optional[Mapping[str, object]]) -> Optional[str]:
    """Why ``checks`` does NOT authorise an opening order, or None if it does.

    The text is the fragment the chokepoint puts into its refusal and its
    ``placement refused`` log line: every disqualifying check by name, sorted,
    or the fact that there was no record at all.
    """
    recorded = checks or {}
    failed = sorted(name for name, state in recorded.items() if disqualifies(state))
    if not recorded or failed:
        return (f'failed or unevaluable checks {failed}' if failed
                else 'no gate record (checks was empty)')
    return None
