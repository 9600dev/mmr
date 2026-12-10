"""How the executor files a submission that did not succeed - pure, so it can be verified.

A strategy's order goes out through ``propose`` then ``approve``. When that does
not end in a broker receipt the executor has to decide what the attempt WAS,
because the decision governs the instrument from then on:

* ``REJECTED`` - nothing reached the broker. The (strategy, instrument) key is
  free: a later BUY may open; a refused close is re-attempted and its stop
  re-placed.
* ``UNKNOWN`` - something may have reached the broker. The key stays reserved:
  no later open, and for a close no retry and no stop, until the trader proves
  the attempt sent nothing.
* ``DEFERRED`` - closes only. The trader refused BEFORE any cancellation or
  send because another owner's working order holds the shares; the same close
  request stays pending and is retried.

Both mistakes cost money. REJECTED for an order that did go out lets the next
signal buy or sell the same shares again. UNKNOWN for one that did not leaves a
holding with no exit and no stop until an operator resolves the intent by hand
(found 2026-11-14: every refusal whose wording lacked 'reject' / 'refus' /
'risk gate').

WHY THIS MODULE EXISTS
    The rule lived inline in ``AutoExecutor._submit_intent`` and, as a second
    copy with a narrower vocabulary, in ``_ensure_protective`` - orchestration
    with an 82% mutation floor. Three of its branches decided the outcome of no
    test (the ``not_submitted`` statement, the transport-word exclusion, the
    opening deferral): each could be deleted with the suite green. Extracted,
    the decision is a function of eight facts (``submission_outcome``), which
    CrossHair confirms over ALL paths, and the reading of the text is a second
    function (``classify_submission``) pinned by tables.

Nothing here does I/O. The executor gathers the facts, lazily and in the order
it always did, and acts on the answers.

The contracts are ``deal.ensure`` only, on purpose: ``deal.has()`` / ``deal.pure``
swap ``sys.stdout``, ``sys.stderr`` and ``socket.socket`` process-wide for the
duration of every call, and these functions run on the executor's worker thread
beside the strategy runtime's event loop.
"""

from typing import Optional

import deal

# -- how a failed submission is filed ---------------------------------------

REJECTED = 'REJECTED'
UNKNOWN = 'UNKNOWN'
DEFERRED = 'DEFERRED'
OUTCOMES = (REJECTED, UNKNOWN, DEFERRED)

# What was being submitted.
OPEN = 'OPEN'                # an opening BUY
CLOSE = 'CLOSE'              # a closing SELL
PROTECTIVE = 'PROTECTIVE'    # the disaster stop
KINDS = (OPEN, CLOSE, PROTECTIVE)

# Words that make a failed reply a refusal, and words that make it ambiguous
# (a transport failure: the reply says nothing about what the broker did).
# Matched case-insensitively, anywhere in the text. A stop's lists are NARROWER
# than an open's or a close's - 'risk gate' is no refusal for it and 'timed
# out' no ambiguity. That is how the two inline copies differed; it is kept
# exactly (this module changes no behaviour) and pinned in
# tests/test_executor_submission_filing.py.
_REFUSAL_WORDS = {
    OPEN: ('reject', 'refus', 'risk gate'),
    CLOSE: ('reject', 'refus', 'risk gate'),
    PROTECTIVE: ('reject', 'refus'),
}
_AMBIGUITY_WORDS = {
    OPEN: ('unknown', 'timeout', 'timed out', 'connection'),
    CLOSE: ('unknown', 'timeout', 'timed out', 'connection'),
    PROTECTIVE: ('unknown', 'timeout', 'connection'),
}


@deal.ensure(
    lambda _: _.result is None or _.result.startswith('DEFERRED:'),
    message='a deferral is quoted from its DEFERRED: marker')
@deal.ensure(
    lambda _: _.result is None or str(_.message or '').endswith(_.result),
    message='a deferral is the tail of the message, unchanged')
@deal.ensure(
    lambda _: _.result is None
    or 'UNKNOWN:' not in str(_.message or '')[:len(str(_.message or '')) - len(_.result)],
    message='a message that declares UNKNOWN before DEFERRED is a lost reply, not a deferral')
@deal.ensure(
    lambda _: _.result is not None or 'DEFERRED:' not in str(_.message or '')
    or 'UNKNOWN:' in str(_.message or '')[:str(_.message or '').find('DEFERRED:')],
    message='a DEFERRED verdict with no UNKNOWN before it is always recognised')
def deferral_text(message: str) -> Optional[str]:
    """The trader's DEFERRED verdict inside ``message``, or None.

    Recognised both bare (``DEFERRED: ...``) and behind the server's status
    wrapper (``REJECTED: intent <id>: DEFERRED: ...``). A message that declares
    ``UNKNOWN:`` before any ``DEFERRED:`` is a lost reply, not a deferral: the
    broker may have acted.
    """
    text = str(message or '')
    at = text.find('DEFERRED:')
    if at < 0:
        return None
    unknown = text.find('UNKNOWN:')
    if 0 <= unknown < at:
        return None
    return text[at:]


@deal.ensure(lambda _: _.result in OUTCOMES)
@deal.ensure(
    lambda _: (_.result == DEFERRED) == bool(_.kind == CLOSE and _.approve_started and _.deferred),
    message='DEFERRED is a close the trader deferred once approval began - nothing else')
@deal.ensure(
    lambda _: not (_.order_ids_recovered and _.result == REJECTED),
    message='an order seen at the broker is never filed as refused')
@deal.ensure(
    lambda _: not (_.raised and _.approve_started and _.result == REJECTED),
    message='no reply once approval began is not proof that nothing was sent')
@deal.ensure(
    lambda _: bool(_.result != REJECTED or _.raised or _.not_submitted or _.deferred or not _.ambiguous),
    message='a reply that names a transport failure is a refusal only if the trader says nothing was sent')
@deal.ensure(
    lambda _: bool(_.result != REJECTED or _.raised or _.not_submitted or _.deferred or _.refused),
    message='a reply is a refusal only by the trader\'s statement or by its wording')
@deal.ensure(
    lambda _: bool(_.kind not in KINDS or _.raised or not _.approve_started or _.order_ids_recovered
                   or not _.not_submitted or _.result in (REJECTED, DEFERRED)),
    message='what the trader states was never sent is never left UNKNOWN')
@deal.ensure(
    lambda _: bool(_.kind not in KINDS or _.raised or not _.approve_started or _.order_ids_recovered
                   or _.ambiguous or not _.refused or _.result in (REJECTED, DEFERRED)),
    message='a refusal in plain words is never left UNKNOWN')
@deal.ensure(
    lambda _: bool(_.kind not in KINDS or not _.raised or _.approve_started or _.order_ids_recovered
                   or _.result == REJECTED),
    message='a failure before approval began sent nothing')
@deal.ensure(
    lambda _: _.kind in KINDS or _.result == UNKNOWN,
    message='an unrecognised kind of submission is never declared unsent')
def submission_outcome(
    kind: str,
    approve_started: bool,
    raised: bool,
    not_submitted: bool,
    order_ids_recovered: bool,
    deferred: bool,
    ambiguous: bool,
    refused: bool,
) -> str:
    """REJECTED, UNKNOWN or DEFERRED, from the facts of one failed submission.

    ``kind``                 OPEN, CLOSE or PROTECTIVE.
    ``approve_started``      the order was handed to the trader (``approve`` /
                             ``place_protective_order`` was called).
    ``raised``               the failure is an exception, not a failed reply.
    ``not_submitted``        the reply itself states nothing reached the broker.
    ``order_ids_recovered``  reconciliation found an order for this intent.
    ``deferred``             the text carries a DEFERRED verdict (``deferral_text``).
    ``ambiguous``            the text names a transport failure or UNKNOWN.
    ``refused``              the text names a refusal.

    In order: a close the trader deferred waits; broker evidence outranks every
    reply; an exception is unknown once the trader was asked and a refusal
    before; then the trader's own statement, an opening it deferred, and last
    the wording - where ambiguity beats refusal.
    """
    if kind not in KINDS:
        return UNKNOWN
    if kind == CLOSE and approve_started and deferred:
        return DEFERRED
    if order_ids_recovered:
        return UNKNOWN
    if raised:
        return UNKNOWN if approve_started else REJECTED
    if not approve_started:
        return UNKNOWN  # a reply without a request: unreachable, and not a refusal
    if not_submitted:
        return REJECTED
    if kind == OPEN and deferred:
        # An opening the trader deferred was, by contract, never sent.
        return REJECTED
    if ambiguous:
        return UNKNOWN
    return REJECTED if refused else UNKNOWN


@deal.ensure(lambda _: _.result in OUTCOMES)
@deal.ensure(
    lambda _: not (_.order_ids_recovered and _.result == REJECTED),
    message='an order seen at the broker is never filed as refused')
@deal.ensure(
    lambda _: not (_.raised and _.approve_started and _.result == REJECTED),
    message='no reply once approval began is not proof that nothing was sent')
@deal.ensure(
    lambda _: (_.result == DEFERRED) == bool(_.kind == CLOSE and _.approve_started
                                             and deferral_text(_.error_text) is not None),
    message='DEFERRED is a close the trader deferred once approval began - nothing else')
def classify_submission(
    kind: str,
    approve_started: bool,
    raised: bool,
    error_text: str,
    not_submitted: bool,
    order_ids_recovered: bool,
) -> str:
    """``submission_outcome`` for a failure described by its text.

    ``error_text`` is ``str(result.error)`` of a failed reply or ``str(exc)``
    of an exception. Its wording is read case-insensitively against the kind's
    vocabulary; the DEFERRED verdict is found by ``deferral_text``.
    """
    text = error_text.lower()
    return submission_outcome(
        kind, approve_started, raised, not_submitted, order_ids_recovered,
        deferred=deferral_text(error_text) is not None,
        ambiguous=any(word in text for word in _AMBIGUITY_WORDS.get(kind, ())),
        refused=any(word in text for word in _REFUSAL_WORDS.get(kind, ())),
    )
