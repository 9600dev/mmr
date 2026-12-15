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
    function (``classify_submission``) pinned by tables. The contract on
    ``submission_outcome`` leaves no case open - for each of the 512
    combinations of the facts exactly one answer satisfies it (pinned in
    ``tests/test_executor_submission_filing.py``) - so "confirmed over all
    paths" means the function IS that table.

The second half of the module is the companion question: an OPEN intent has
no broker order at all - left by a crash, or by a submission call that returned
without one - was it ever sent? See ``never_submitted_verdict`` (the ladder an
earlier process's intent is put to) and ``trader_proof`` (what the trader's
journal proves, the one thing asked of an intent of the running process). Their
contracts are complete in the same sense: every combination of what they read
admits exactly one answer.

Nothing here does I/O. The executor gathers the facts, lazily and in the order
it always did, and acts on the answers.

The contracts are ``deal.ensure`` only, on purpose: ``deal.has()`` / ``deal.pure``
swap ``sys.stdout``, ``sys.stderr`` and ``socket.socket`` process-wide for the
duration of every call, and these functions run on the executor's worker thread
beside the strategy runtime's event loop.
"""

import math
from typing import Optional, Tuple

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
    or 'DEFERRED:' not in str(_.message or '')[:len(str(_.message or '')) - len(_.result)],
    message='a deferral is quoted from the FIRST DEFERRED: marker')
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
    lambda _: bool(_.result != REJECTED or _.raised or _.not_submitted or (_.kind == OPEN and _.deferred)
                   or not _.ambiguous),
    message='a reply that names a transport failure is a refusal only if the trader says nothing was sent')
@deal.ensure(
    lambda _: bool(_.result != REJECTED or _.raised or _.not_submitted or (_.kind == OPEN and _.deferred)
                   or _.refused),
    message='a reply is a refusal only by the trader\'s statement or by its wording')
@deal.ensure(
    lambda _: bool(_.raised or _.approve_started or _.result == UNKNOWN),
    message='a reply with no request behind it is never a refusal')
@deal.ensure(
    lambda _: bool(_.kind != OPEN or _.raised or not _.approve_started or _.order_ids_recovered
                   or not _.deferred or _.result == REJECTED),
    message='an opening the trader deferred was never sent: it is a refusal')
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


# -- was this opening ever sent? --------------------------------------------

# What the proposal store and the trader prove about an OPEN intent that has no
# broker order. The first three retire it ("never submitted": the key is freed
# and it holds no cooldown); the others keep the reservation.
NEVER_PROPOSED = 'never_proposed'            # nothing was ever proposed for it
NEVER_APPROVED = 'never_approved'            # its proposal(s) never reached approval
RETRYABLE = 'retryable'                      # only the trader could say, and it proves nothing was sent
PROPOSAL_MISSING = 'proposal_missing'        # its recorded proposal is gone; the trader proves nothing
ORDER_IDS_RECORDED = 'order_ids_recorded'    # the proposal kept broker order ids: replay judges them
ASK_TRADER = 'ask_trader'                    # approval was reached, or the proposal is gone: ask the trader
UNPROVEN = 'unproven'                        # the trader cannot prove nothing was sent
VERDICTS = (NEVER_PROPOSED, NEVER_APPROVED, RETRYABLE, PROPOSAL_MISSING, ORDER_IDS_RECORDED,
            ASK_TRADER, UNPROVEN)
NEVER_SUBMITTED = (NEVER_PROPOSED, NEVER_APPROVED, RETRYABLE)

# A proposal in one of these was never handed to the trader. Any other status
# (APPROVED, EXECUTED, FAILED - or one this module has never heard of) means
# approval was at least attempted.
_NEVER_APPROVED_STATUSES = ('PENDING', 'REJECTED', 'EXPIRED')


@deal.ensure(lambda _: _.result == (_.status not in ('PENDING', 'REJECTED', 'EXPIRED')))
def approval_reached(status: str) -> bool:
    """Was a proposal in ``status`` ever handed to the trader for approval?

    Fails toward "yes": an unrecognised status is treated as having reached
    approval, so it can never count as proof that nothing was sent.
    """
    return status not in _NEVER_APPROVED_STATUSES


@deal.ensure(
    lambda _: not _.result or (isinstance(_.started_at, (int, float))
                               and isinstance(_.created_at, (int, float))
                               and not isinstance(_.created_at, bool)
                               and not _.created_at >= _.started_at),
    message='an intent with no readable creation time, or created by this process, is not one an earlier '
            'process left')
@deal.ensure(
    # Stated over times that compare: a NaN creation time reads as "earlier"
    # today (the rule is "not created >= started"), which the clause above
    # permits and this one deliberately does not require.
    lambda _: bool(_.result or not (isinstance(_.started_at, (int, float))
                                    and isinstance(_.created_at, (int, float))
                                    and not isinstance(_.created_at, bool)
                                    and _.created_at < _.started_at)),
    message='an intent created before this process started is always judged')
def predates_process(started_at: object, created_at: object) -> bool:
    """Was the intent created by an EARLIER process than the one asking?

    Only such an intent is put to the proposal-store ladder: nothing older
    than this process can still be mid-submission on one of its threads. An
    intent of THIS process is judged only once its own submission call has
    returned, and then by the trader's proof alone (``trader_proof``; owner
    decision 18). ``started_at`` is when this process began, ``created_at``
    the intent's own creation time; anything that is not a number (a ``bool``
    is not a time) answers False.
    """
    if not isinstance(started_at, (int, float)) or not isinstance(created_at, (int, float)):
        return False
    if isinstance(created_at, bool):
        return False
    return not created_at >= started_at


# deal checks the clause nearest the function first, so the clauses that name the
# harm - an opening declared unsent without proof - sit at the bottom and are the
# ones reported; the other direction and the bookkeeping verdicts follow.
@deal.ensure(lambda _: _.result in VERDICTS)
@deal.ensure(
    lambda _: (_.result == PROPOSAL_MISSING) == bool(
        _.proposal_recorded and len(_.proposal_statuses) == 0
        and (_.order_ids_recorded
             or (_.trader_asked and not (_.never_sent and not _.order_observed)))),
    message='a recorded proposal the store no longer has is "missing" exactly when the trader, asked, does '
            'not prove that nothing was sent - and nothing else is "missing"')
@deal.ensure(
    lambda _: (_.result == ORDER_IDS_RECORDED) == bool(
        any(approval_reached(status) for status in _.proposal_statuses) and _.order_ids_recorded),
    message='order ids kept by a proposal that reached approval outrank the trader - and only those')
@deal.ensure(
    lambda _: (_.result == ASK_TRADER) == bool(
        (any(approval_reached(status) for status in _.proposal_statuses)
         or (_.proposal_recorded and len(_.proposal_statuses) == 0))
        and not _.order_ids_recorded and not _.trader_asked),
    message='the trader is asked exactly when only it can answer, and once')
@deal.ensure(
    lambda _: bool(_.proposal_recorded or len(_.proposal_statuses) != 0 or _.result == NEVER_PROPOSED),
    message='an opening for which nothing was ever proposed is retired')
@deal.ensure(
    lambda _: bool(len(_.proposal_statuses) == 0
                   or any(approval_reached(status) for status in _.proposal_statuses)
                   or _.result == NEVER_APPROVED),
    message='proposals that never reached approval are proof that nothing was sent')
@deal.ensure(
    # Required for the statement itself (True). Any other truthy value is
    # read as one today; the clauses below permit that and nothing requires it.
    lambda _: bool(not (any(approval_reached(status) for status in _.proposal_statuses)
                        or (_.proposal_recorded and len(_.proposal_statuses) == 0))
                   or _.order_ids_recorded or not _.trader_asked or _.never_sent is not True
                   or _.order_observed or _.result == RETRYABLE),
    message='the trader\'s proof - it states the claim never sent and no order is shown - retires the opening')
@deal.ensure(
    lambda _: bool(_.result not in NEVER_SUBMITTED
                   or not (any(approval_reached(status) for status in _.proposal_statuses)
                           or (_.proposal_recorded and len(_.proposal_statuses) == 0))
                   or (_.trader_asked and _.never_sent and not _.order_observed)),
    message='an opening is declared never sent only if no proposal reached approval and none it recorded is '
            'gone, or the trader states that its claim was never sent and shows no order for it')
@deal.ensure(
    lambda _: bool(_.result != RETRYABLE or (_.trader_asked and _.never_sent)),
    message='the absence of the trader\'s statement is never read as the statement')
@deal.ensure(
    lambda _: _.result != RETRYABLE or not (_.order_observed or _.order_ids_recorded),
    message='an order for the intent contradicts the statement')
@deal.ensure(
    lambda _: _.result != NEVER_PROPOSED or (not _.proposal_recorded and len(_.proposal_statuses) == 0),
    message='"never proposed" needs an intent that recorded no proposal and a lookup that found none')
def never_submitted_verdict(
    proposal_recorded: bool,
    proposal_statuses: Tuple[str, ...],
    order_ids_recorded: bool = False,
    trader_asked: bool = False,
    never_sent: Optional[bool] = None,
    order_observed: bool = True,
) -> str:
    """What is proven about an executor intent - an OPEN, or a CLOSE - that has no broker order.

    The executor walks a ladder and stops at the first rung that answers; this
    is the ladder, as a function of what has been read so far. For a CLOSE an
    earlier process left, the executor reads the first two rungs of a recorded
    proposal from it (never approved; order ids recorded) and puts what is left
    to ``trader_proof``, which tells a close that may be resumed from one that
    is over (owner decision 18: "open and close are resolved (the close
    retried)").

    ``proposal_recorded``   the intent recorded the id of its proposal.
    ``proposal_statuses``   the status of that proposal - ``()`` when the store
                            no longer has it, or the row that carries the
                            number was not created for this intent - or, for
                            an intent that recorded none, the statuses of
                            every proposal carrying its intent id, oldest
                            first.
    ``order_ids_recorded``  the proposal that reached approval kept broker ids.
    ``trader_asked``        the trader's intent-scoped snapshot has been read.
    ``never_sent``          the trader's statement in it (owner decision 18):
                            the intent's claim in its journal ended with no
                            reserved order. None when absent. (From a trader
                            that does not state it yet, its ``retry_safe``.)
    ``order_observed``      it lists an order for this intent.

    ``ASK_TRADER`` is the one answer that asks for more: read the snapshot and
    call again with ``trader_asked=True``. Unread facts keep their defaults,
    which never resolve anything: a statement nobody read is absent, and
    order rows nobody read are taken to show an order.

    A recorded proposal the store no longer has is not the end of the ladder
    (owner decision 18): whatever became of it, the trader's journal knows
    whether the intent's claim ended with nothing reserved. Asked, and without
    that proof, it is ``PROPOSAL_MISSING`` as before.
    """
    if len(proposal_statuses) == 0:
        if not proposal_recorded:
            return NEVER_PROPOSED
        if order_ids_recorded:
            return PROPOSAL_MISSING
        if not trader_asked:
            return ASK_TRADER
        if never_sent and not order_observed:
            return RETRYABLE
        return PROPOSAL_MISSING
    if not any(approval_reached(status) for status in proposal_statuses):
        return NEVER_APPROVED
    if order_ids_recorded:
        return ORDER_IDS_RECORDED
    if not trader_asked:
        return ASK_TRADER
    if never_sent and not order_observed:
        return RETRYABLE
    return UNPROVEN


# -- did this claim end with no reserved order? ------------------------------

# The statuses a claim row in the trader's order journal can read. CLAIMED and
# SUBMITTING are written by the journal itself (claim, reserve); the others by
# the placement that finishes the claim.
CLAIM_STATUSES = ('CLAIMED', 'SUBMITTING', 'SUBMITTED', 'PARTIAL', 'UNKNOWN', 'REJECTED', 'RETRYABLE')
# The two a placement writes when it ended and no order of it is out.
CLAIM_ENDED_UNSENT = ('REJECTED', 'RETRYABLE')


# The clauses nearest the function are checked first: the harm - "never sent"
# said without the proof - sits at the bottom, the other direction above it.
@deal.safe
@deal.ensure(
    lambda _: bool(_.result
                   or _.durable_read is not True
                   or (_.durable is None and _.memory is None)
                   or (_.durable is not None and _.durable[1] != 0)
                   or (_.memory is not None and _.memory[1] != 0)
                   or (_.memory if _.memory is not None else _.durable)[0] not in ('REJECTED', 'RETRYABLE')),
    message='a claim that ended REJECTED or RETRYABLE with no reserved order, read beside a durable journal '
            'that answered, is always stated as never sent')
@deal.ensure(
    lambda _: not _.result or not (_.durable is None and _.memory is None),
    message='no claim at all is never the statement: the request may not have arrived yet')
@deal.ensure(
    lambda _: not _.result or (_.memory if _.memory is not None else _.durable)[0] in ('REJECTED', 'RETRYABLE'),
    message='"never sent" is said only of a claim whose answering row ended REJECTED or RETRYABLE')
@deal.ensure(
    lambda _: not _.result or not ((_.durable is not None and _.durable[1] != 0)
                                   or (_.memory is not None and _.memory[1] != 0)),
    message='"never sent" is never said while any row of the claim lists a reserved order')
@deal.ensure(
    lambda _: not _.result or _.durable_read is True,
    message='"never sent" is never said when the durable journal could not be read')
def claim_never_sent(
    durable_read: bool,
    durable: Optional[Tuple[str, int]],
    memory: Optional[Tuple[str, int]],
) -> bool:
    """Does the trader's journal prove that an intent's claim ended with no order sent?

    The trader's statement for the intent-scoped snapshot (``never_sent``),
    owner decision 18: "the snapshot states the proof in its own field". Until
    it existed the one thing a caller could read was ``retry_safe``, which is
    True for a RETRYABLE claim only - a claim that ended REJECTED with nothing
    reserved (a clean refusal whose reply was lost) was proof in the journal
    and proof for nobody (BUG-85).

    ``durable_read``  the durable journal answered for this intent id (a row or
                      "no row"); False when it could not be read.
    ``durable``       ``(status, reserved orders)`` of its row, None for no row.
    ``memory``        the same for the row of the in-memory journal a storage
                      outage puts an exit's claim or reservation on.

    True exactly when the durable journal answered, no row lists a reserved
    order, and the row that answers for the intent - the in-memory one when
    there is one, else the durable one - reads REJECTED or RETRYABLE.

    Everything else is False, and four of those are the point: no claim at
    all ("the trader shows nothing for it" - the request may still be queued);
    a claim still CLAIMED or SUBMITTING (a placement in flight, or one that
    never finished); a reserved order on EITHER row (an exit whose reservation
    went to memory leaves a durable claim with none, and a durable order is
    not undone by an in-memory row without one); and a durable journal that
    could not be read (what it holds for the intent is not known). A status
    this module has never heard of, or a count that is not zero, proves
    nothing.
    """
    if durable_read is not True:
        return False
    if durable is not None and durable[1] != 0:
        return False
    if memory is not None and memory[1] != 0:
        return False
    answering = memory if memory is not None else durable
    if answering is None:
        return False
    return answering[0] in CLAIM_ENDED_UNSENT


# -- the operator's release of a stop the broker has not reported -----------

# Which rule refuses the release. Names, not messages: the executor says each
# in words where the operator reads it.
RELEASE_NOT_A_STOP = 'not-a-protective-intent'       # an OPEN or a CLOSE: the act is built for the stop only
RELEASE_SNAPSHOT_INCOMPLETE = 'snapshot-incomplete'  # the intent-scoped snapshot is not complete
RELEASE_VIEW_INCOMPLETE = 'broker-view-incomplete'   # no replay of this connection, or one is owed
RELEASE_ROW_OBSERVED = 'row-observed'                # the broker has reported a matching order on this connection
RELEASE_ROW_UNMARKED = 'row-unmarked'                # a row that does not say (an older trader_service)
RELEASE_OTHER_CLIENT = 'other-client'                # a row placed under another API client id
RELEASE_FILL_NOT_STATED = 'fill-not-stated'          # the operator did not say what the stop sold
RELEASE_FILL_NOT_A_QUANTITY = 'fill-not-a-quantity'  # NaN, an infinity, a negative number
RELEASE_FILL_ABOVE_HOLDING = 'fill-above-holding'    # more than the holding the fill is booked to
RELEASE_NO_ROW = 'no-matching-row'                   # nothing to release: that case keeps the rule it had
RELEASE_REFUSALS = (
    RELEASE_NOT_A_STOP, RELEASE_SNAPSHOT_INCOMPLETE, RELEASE_VIEW_INCOMPLETE, RELEASE_ROW_OBSERVED,
    RELEASE_ROW_UNMARKED, RELEASE_OTHER_CLIENT, RELEASE_FILL_NOT_STATED, RELEASE_FILL_NOT_A_QUANTITY,
    RELEASE_FILL_ABOVE_HOLDING, RELEASE_NO_ROW)


@deal.safe
@deal.ensure(lambda _: _.result is None or _.result in RELEASE_REFUSALS)
@deal.ensure(
    lambda _: _.result is not None or _.kind == PROTECTIVE,
    message='only the release of a protective stop is accepted: never an OPEN, a CLOSE or a kind unheard of')
@deal.ensure(
    lambda _: _.result is not None or (_.snapshot_complete is True and _.broker_view_complete is True),
    message='accepted only on a complete intent-scoped snapshot AND a complete broker view of this connection')
@deal.ensure(
    lambda _: _.result is not None or (len(_.row_marks) > 0 and all(mark is False for mark in _.row_marks)),
    message='accepted only when there is a matching row and EVERY one is marked as not reported on this '
            'connection: one observed row, or one that carries no mark, refuses')
@deal.ensure(
    lambda _: _.result is not None or _.rows_own_client is True,
    message="accepted only for rows placed under the trader's own client id")
@deal.ensure(
    lambda _: _.result is not None or (
        _.stated_fill is not None and 0 <= _.stated_fill <= _.holding_quantity < math.inf),
    message='accepted only with a stated fill that is a quantity between nothing and the whole holding')
@deal.ensure(
    lambda _: _.result is None or not (
        _.kind == PROTECTIVE and _.snapshot_complete is True and _.broker_view_complete is True
        and len(_.row_marks) > 0 and all(mark is False for mark in _.row_marks) and _.rows_own_client is True
        and _.stated_fill is not None and 0 <= _.stated_fill <= _.holding_quantity < math.inf),
    message='a release that has all of its evidence and a stated fill the holding can take is always accepted')
def stop_release_refusal(
    kind: str,
    snapshot_complete: bool,
    broker_view_complete: bool,
    row_marks: Tuple[Optional[bool], ...],
    rows_own_client: bool,
    stated_fill: Optional[float],
    holding_quantity: float,
) -> Optional[str]:
    """May the operator release a protective stop the broker has not reported? None, or which rule refuses.

    Owner decision 1 (2026-12-13, BUG-62, the executor's half): "the executor
    gets the same attested act", "nothing automatic". A strategy's stop is on
    record; after a restart the trader's snapshot lists it from its journal
    alone and the broker of this connection has not reported it. The executor
    counts the row as the holding's stop, a close waits for a cancel that can
    never be confirmed, and `mmr strategies resolve-intent` refused because
    "the broker snapshot still shows matching orders".

    The owner's answer to what the operator must state (2026-12-15): the
    filled quantity - "refused unless he says how many shares the stop sold
    while MMR was down (0 if it was cancelled)". That stop may have FILLED,
    and the account may hold other shares of the instrument: released on the
    attestation alone, the holding would keep its old size and the executor
    would place a stop over, and later sell, shares that are not the
    strategy's.

    ``kind``                  the intent's kind.
    ``snapshot_complete``     the intent-scoped execution snapshot is complete.
    ``broker_view_complete``  the trader states that this connection has
                              replayed and no replay is owed (the evidence
                              its own release rests on).
    ``row_marks``             ``observedSinceReplay`` of each matching row:
                              True (reported on this connection), False
                              (known from the journal alone), None (the row
                              does not say).
    ``rows_own_client``       every matching row was placed under the
                              trader's own client id.
    ``stated_fill``           what the operator states the stop sold while
                              nobody was listening; None when not stated.
    ``holding_quantity``      what of the strategy's holding that fill can be
                              booked to.

    Accepted exactly when the intent is PROTECTIVE, both views are complete,
    every row is marked False and is the trader's own client's, and the stated
    fill is a number from 0 to the holding. The order of the refusals is the
    order an operator can act on them: what the act is not for, what cannot be
    read now, what the broker says, and last what he has to state.

    With no matching row there is nothing to release, and the answer is a
    refusal: the executor does not ask then - that case keeps the rule it had.
    """
    if kind != PROTECTIVE:
        return RELEASE_NOT_A_STOP
    if len(row_marks) == 0:
        return RELEASE_NO_ROW
    if snapshot_complete is not True:
        return RELEASE_SNAPSHOT_INCOMPLETE
    if broker_view_complete is not True:
        return RELEASE_VIEW_INCOMPLETE
    if any(mark is True for mark in row_marks):
        return RELEASE_ROW_OBSERVED
    if not all(mark is False for mark in row_marks):
        return RELEASE_ROW_UNMARKED
    if rows_own_client is not True:
        return RELEASE_OTHER_CLIENT
    if stated_fill is None:
        return RELEASE_FILL_NOT_STATED
    if not math.isfinite(stated_fill) or stated_fill < 0:
        return RELEASE_FILL_NOT_A_QUANTITY
    if not stated_fill <= holding_quantity < math.inf:
        return RELEASE_FILL_ABOVE_HOLDING
    return None


# -- what does the trader's journal prove about an intent with no order? -----

# The three answers of ``trader_proof`` (``UNPROVEN`` is the ladder's word too).
NEVER_SENT = 'never_sent'    # the claim ended and nothing was reserved: the attempt is over
RESUME = 'resume'            # the claim ended retryable, nothing reserved: the same request may go again
PROOFS = (NEVER_SENT, RESUME, UNPROVEN)


# The clauses nearest the function are checked first: the harm - an order that
# may exist declared unsent - sits at the bottom, the two exact answers above.
@deal.safe
@deal.ensure(lambda _: _.result in PROOFS)
@deal.ensure(
    lambda _: (_.result == RESUME) == bool(
        _.kind == 'CLOSE' and _.claim_status == 'RETRYABLE'
        and _.reserved_orders is not None and _.reserved_orders == 0 and _.order_observed is False),
    message='"resume" is exactly a CLOSE whose claim ended RETRYABLE with no reserved order and no order shown')
@deal.ensure(
    lambda _: (_.result == NEVER_SENT) == bool(
        ((_.kind in ('OPEN', 'CLOSE') and _.claim_status == 'REJECTED')
         or (_.kind == 'OPEN' and _.claim_status == 'RETRYABLE' and _.same_process is False))
        and _.reserved_orders is not None and _.reserved_orders == 0 and _.order_observed is False),
    message='"never sent" is exactly an OPEN or a CLOSE whose claim ended REJECTED, or an OPEN an earlier '
            'process left whose claim ended RETRYABLE, with no reserved order and no order shown')
@deal.ensure(
    lambda _: bool(_.result != NEVER_SENT or _.claim_status == 'REJECTED' or _.same_process is False),
    message='in the process that sent it, only a claim that ended REJECTED retires an intent')
@deal.ensure(
    lambda _: _.result == UNPROVEN or _.order_observed is False,
    message='an order shown for the intent is never outweighed by its claim')
@deal.ensure(
    lambda _: _.result == UNPROVEN or (_.reserved_orders is not None and _.reserved_orders == 0),
    message='a claim that reserved an order, or whose orders were not counted, proves nothing')
@deal.ensure(
    lambda _: _.result == UNPROVEN or _.claim_status in ('REJECTED', 'RETRYABLE'),
    message='only a claim that ended REJECTED or RETRYABLE proves anything: no claim, and a claim that has '
            'not ended, do not')
def trader_proof(
    kind: str,
    same_process: bool,
    claim_status: Optional[str],
    reserved_orders: Optional[int],
    order_observed: bool,
) -> str:
    """What the trader's journal proves about an executor intent that has no broker order.

    Owner decision 18: "open and close are resolved (the close retried) once
    the trader's journal shows the claim ended with no reserved order";
    decision 19: both shortcuts to "nothing was sent" are this one rule, "on
    the executor's next pass".

    ``kind``             ``OPEN`` or ``CLOSE`` (any other kind proves nothing:
                         a protective stop is not resolved by this rule).
    ``same_process``     the intent was created by the process that asks.
                         Anything but False counts as this process.
    ``claim_status``     the status of the intent's claim in the trader's
                         journal (``intent_claim`` of the intent-scoped
                         snapshot); None for no claim, or one not stated.
    ``reserved_orders``  how many broker orders the claim lists; None when
                         not stated.
    ``order_observed``   the snapshot lists an order for the intent. Anything
                         but False - rows nobody read - counts as an order.

    ``UNPROVEN`` unless the claim ended REJECTED or RETRYABLE with no reserved
    order and no order is shown. Then: REJECTED is ``NEVER_SENT`` (the attempt
    is over); RETRYABLE is ``RESUME`` for a CLOSE (the same request may be
    sent again) and, for an OPEN, ``NEVER_SENT`` when an earlier process left
    it (the executor never re-enters an opening's claim - the next signal
    opens under a new intent) and ``UNPROVEN`` in the process that sent it.

    That last clause is the STRICT reading of the two decisions, and it is one
    clause on purpose. Decision 18's recommendation, which the owner took,
    accepts the proof "after a restart for both statuses and in the same
    process for REJECTED only"; decision 19 has the one production case of a
    RETRYABLE claim in the running process (an opening judged beside a working
    BUY whose fill report is unreadable) "resolved by decision 18's journal
    rule on the executor's next pass". Both cannot hold for an OPEN, and the
    owner has not been asked which does: until then such an opening keeps its
    key, as it always did, until strategy_service restarts or an operator
    resolves it. Dropping the ``same_process`` test below is the other
    reading.
    """
    if order_observed is not False:
        return UNPROVEN
    if reserved_orders is None or reserved_orders != 0:
        return UNPROVEN
    if claim_status == 'REJECTED':
        return NEVER_SENT if kind in (OPEN, CLOSE) else UNPROVEN
    if claim_status == 'RETRYABLE':
        if kind == OPEN:
            return NEVER_SENT if same_process is False else UNPROVEN
        if kind == CLOSE:
            return RESUME
    return UNPROVEN
