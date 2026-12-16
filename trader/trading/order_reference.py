"""Recover strategy attribution and execution identity from broker orderRef."""
from __future__ import annotations

from typing import Optional

import deal

# THE SELF-CHECKS OF THIS MODULE, AND WHERE THEY MAY BE MET.
#
# ``broker_reference`` and ``stamped_owner`` carry NO runtime contract (no
# ``@deal`` decorator), on purpose: ``Trader.reserve_broker_order`` calls
# ``broker_reference`` for EVERY order it reserves - closes and protective
# stops included - and a contract that fails there would refuse the
# placement, an exit as well as an opening.
#
# Their rules are stated as contracts on two forms of their own,
# ``checked_broker_reference`` and ``checked_stamped_owner`` (the end of this
# module), and those are asked in ONE place: ``Trader.stamped_owner``, where
# the two gate sites name the bucket an OPENING is counted under. They are
# asked there in the one form the owner allows a self-check on a path an
# order can pass (answer C of 2026-12-16, "guarded and counted"): a contract
# that fails is caught, said at ERROR, counted in the self-check report
# (``Trader._note_failed_self_check``; the pulse, `mmr status`) and the order
# goes on with what the plain function answers. The reservation keeps the
# plain ``broker_reference``: no exit meets a contract of this module.
# Contracts are ``deal.pre`` / ``deal.ensure`` with ``deal.safe``;
# ``deal.has()`` / ``deal.pure`` are deliberately absent (at runtime they
# replace ``sys.stdout``, ``sys.stderr`` and ``socket.socket`` process-wide
# for the duration of the call, and this runs inside a multi-threaded
# service). Each is a reviewed entry of
# tests/test_self_checks_on_the_order_path.py.

#: What IBKR keeps of an order reference, in bytes.
REFERENCE_BYTES = 255
#: The most ``'|mmr:<intent id>'`` may take of them. (An intent id is admitted
#: at 160 bytes or fewer, so a request the trader runs never meets this.)
SUFFIX_BYTES = 200


def split_order_reference(value) -> tuple[str, str]:
    reference = str(value or '')
    strategy, separator, intent_id = reference.rpartition('|mmr:')
    return (strategy, intent_id) if separator else (reference, '')


def order_owner(order_ref) -> str:
    """The owner an order's submissions are STAMPED with and COUNTED under.

    The owner part of the order reference - what stands before the first
    ``|mmr:`` - with surrounding whitespace removed; when nothing is left the
    owner is ``'manual'``.

    One rule, three readers. The audit writer
    (``TradeExecutioner._log_event``) stamps every ``ORDER_SUBMITTED`` row with
    it, and the risk gate's order-rate limit and per-strategy turnover cap
    count the rows that carry it, so both order paths name the gate's bucket
    with this function. While each site spelled the rule for itself,
    ``place_expressive_order`` asked for the label exactly as its caller wrote
    it: a blank or padded label was stamped ``'manual'`` / stripped, counted
    under a name no row carried, and never rate-limited (BUG-26).

    This is the writer's expression, moved as it stood. It cuts at the FIRST
    delimiter; ``split_order_reference`` cuts at the last, because it recovers
    the intent id ``Trader.reserve_broker_order`` appended. For a reference
    that function builds the two cut at the same place, and they are
    deliberately not merged.

    A label that carries the delimiter ITSELF is not always refused there: it
    is accepted when what follows its last delimiter is the id of the very
    intent the order is sent under (or nothing), and its rows are stamped with
    what stands before its first delimiter. That is the name both gate sites
    count it under. Asked for whole - as both sites did while each spelled the
    rule for itself - ``'strat|mmr:<its intent id>'`` named a bucket no row
    carries and was never rate-limited, on either order path.

    A label that is not text: this function answers ``str()`` of it rather
    than raise, because the audit writer runs for exits too. That does not
    make it an admissible owner. ``TradeExecutioner.place_order`` refuses an
    OPENING order under one before it asks - the refusal that site's own
    spelling of the rule produced by raising. Everything else under such a
    label (any order on the expressive path, an exit on either) meets
    ``Trader.prepare_broker_order``, which fails on it before anything is
    cancelled or journaled for the order (owner decision 4; until then it
    failed in ``reserve_broker_order``, after the reservation was journaled).

    What this does NOT settle, because it cannot: a label longer than the
    broker reference can carry is CUT when ``reserve_broker_order`` builds the
    reference, so its rows are stamped with the owner of the cut name. This
    function is handed the label and not the request, and so cannot know
    where the cut falls: the two gate sites ask ``stamped_owner`` (below),
    which does (owner decision 27). And a caller that changes its label per
    order still has one bucket per label.
    """
    return str(order_ref or '').split('|mmr:', 1)[0].strip() or 'manual'


def broker_reference(order_ref: str, intent_id: str) -> str:
    """The reference an order labelled ``order_ref`` reaches the broker under
    when it is sent for the request ``intent_id``.

    This is the expression ``Trader.reserve_broker_order`` stamps an order
    with, moved as it stood so that the gate can ask the same question before
    the order is reserved (``stamped_owner``):

      * a label that already names a request (it holds ``|mmr:`` with
        something after the last one) is sent AS WRITTEN, whatever its length
        - whether it names THIS request is ``Trader.prepare_broker_order``'s
        question, not this function's;
      * any other label keeps as many of its BYTES as the id leaves it in the
        255 the broker keeps - a character the cut would split is dropped
        whole - and gets ``'|mmr:<intent id>'`` behind them. A bare trailing
        ``|mmr:`` is taken off first (BUG-191).

    So a reference that is BUILT is at most 255 bytes and ends with the id of
    its request; one that is not built is the label, unchanged.

    Raises ``ValueError`` when ``'|mmr:<intent id>'`` is longer than 200
    bytes, with the words ``prepare_broker_order`` refuses such a request by,
    and ``UnicodeEncodeError`` (a ``ValueError``) for text that is not UTF-8
    encodable. Neither is reached from ``reserve_broker_order``:
    ``prepare_broker_order`` has refused both before it, so for an order that
    is being reserved this does exactly what the inline statements did and
    can fail no more than they could. (No runtime contract on this form: see
    the head of this module, and ``checked_broker_reference``.)
    """
    label = order_ref
    bare = label.endswith('|mmr:')
    if bare:
        label = label[:-len('|mmr:')]
    if not bare and '|mmr:' in label:
        return label
    suffix = f'|mmr:{intent_id}'
    taken = len(suffix.encode())
    if taken > SUFFIX_BYTES:
        raise ValueError('client_intent_id is too long for broker recovery identity')
    return label.encode()[:REFERENCE_BYTES - taken].decode(errors='ignore') + suffix


def stamped_owner(order_ref: Optional[str], intent_id: Optional[str]) -> str:
    """The owner an order's ``ORDER_SUBMITTED`` row WILL be stamped with: the
    name both gate sites count an opening under (owner decision 27: "count an
    over-long label as it is stamped").

    The audit writer stamps a row with ``order_owner`` of the order's
    reference as it is when the row is written - after
    ``Trader.reserve_broker_order`` has made it ``broker_reference(label,
    intent id)``. For a label the reference carries whole that is
    ``order_owner(label)``, which is what the gate sites asked. For a longer
    one it is not: the label is cut to fit, the row carries the owner of the
    CUT name, and the gate counted under the whole one - a name no row
    carries, so such an owner was never rate-limited and never charged to a
    per-strategy turnover cap (BUG-26: 208 bytes of label on the expressive
    path, 212 on the direct one, four opens accepted at a limit of two).

    With no intent (a trader without a journal) nothing is cut and this is
    ``order_owner(order_ref)``.

    It never raises, because the gate sites did not: for a label or an id no
    reference can be built from - not text, not encodable, an id too long -
    it answers ``order_owner(order_ref)``, the name asked for until now. Such
    an order is refused by ``Trader.prepare_broker_order`` before it is
    reserved, so no row is ever stamped for it under this intent.

    Whatever it is handed, the answer is an owner name - never empty, no
    padding, no delimiter - because every answer is ``order_owner`` of
    something. It is asked only where an OPENING is counted (the two gate
    sites); no exit reaches it.

    Not settled here: two long labels that share the bytes the reference
    keeps are stamped alike and are therefore counted in one bucket.
    """
    if not intent_id or not isinstance(intent_id, str) or not isinstance(order_ref, str):
        return order_owner(order_ref)
    try:
        return order_owner(broker_reference(order_ref, intent_id))
    except ValueError:      # UnicodeEncodeError is one
        return order_owner(order_ref)


# ---------------------------------------------------------------------------
# The contracted forms. Asked by Trader.stamped_owner and by nothing else
# under trader/ (the head of this module says why, and in which form).
# ---------------------------------------------------------------------------

_DELIMITER = '|mmr:'


def can_be_built(order_ref: str, intent_id: str) -> bool:
    """True when a reference can be BUILT from the two: both are text that
    encodes as UTF-8, and ``'|mmr:<intent id>'`` takes no more than the 200
    bytes it may. (``Trader.prepare_broker_order`` refuses every other order
    before it is reserved.) Never raises."""
    if not isinstance(order_ref, str) or not isinstance(intent_id, str):
        return False
    try:
        order_ref.encode()
        return len(f'{_DELIMITER}{intent_id}'.encode()) <= SUFFIX_BYTES
    except ValueError:      # UnicodeEncodeError is one
        return False


def _names_a_request(order_ref: str) -> bool:
    """The label already names a request: it holds the delimiter with
    something after the last one."""
    return _DELIMITER in order_ref and not order_ref.endswith(_DELIMITER)


def _label_of(order_ref: str) -> str:
    """The label a reference is built from: a bare trailing delimiter off."""
    return order_ref[:-len(_DELIMITER)] if order_ref.endswith(_DELIMITER) else order_ref


def _sent_as_written_or_built_to_fit(order_ref: str, intent_id: str, result: str) -> bool:
    """Contract clause: a label that names a request is the reference,
    unchanged; any other reference fits the broker's 255 bytes and ends with
    the id of its request."""
    if _names_a_request(order_ref):
        return result == order_ref
    return (len(result.encode()) <= REFERENCE_BYTES
            and result.endswith(f'{_DELIMITER}{intent_id}'))


def _cut_by_bytes_never_through_a_character(order_ref: str, intent_id: str, result: str) -> bool:
    """Contract clause: what a built reference keeps of the label is the
    label's own beginning, whole characters only, and as much of it as the
    id leaves room for - the whole label, or so much that its next character
    would not fit."""
    if _names_a_request(order_ref):
        return True
    suffix = f'{_DELIMITER}{intent_id}'
    if not result.endswith(suffix):
        return False
    label = _label_of(order_ref)
    kept = result[:len(result) - len(suffix)]
    if not label.startswith(kept):
        return False
    if kept == label:
        return True
    room = REFERENCE_BYTES - len(suffix.encode())
    return len(label[:len(kept) + 1].encode()) > room


def _is_an_owner_name(owner: str) -> bool:
    """Contract clause: a name a row can be stamped with and a bucket asked
    for - text, never empty, no padding, no delimiter."""
    return isinstance(owner, str) and bool(owner) and owner == owner.strip() and _DELIMITER not in owner


def _owner_of_what_will_be_built(order_ref: Optional[str], intent_id: Optional[str], result: str) -> bool:
    """Contract clause: the owner is ``order_owner`` of the reference the
    reservation will build for this request (the PLAIN ``broker_reference``,
    the one ``reserve_broker_order`` calls), and ``order_owner`` of the label
    where there is no request or no reference can be built."""
    if not intent_id or not isinstance(intent_id, str) or not isinstance(order_ref, str):
        return result == order_owner(order_ref)
    try:
        reference = broker_reference(order_ref, intent_id)
    except ValueError:
        return result == order_owner(order_ref)
    return result == order_owner(reference)


@deal.pre(lambda order_ref, intent_id: can_be_built(order_ref, intent_id),
          message='a reference is built from a label and an id that are text, encode, and whose id fits')
# (deal asks the clause nearest the function first: the frame, then the cut.)
@deal.ensure(lambda _: _cut_by_bytes_never_through_a_character(_.order_ref, _.intent_id, _.result),
             message='a label is cut by bytes, never through a character, and keeps all the id leaves room for')
@deal.ensure(lambda _: _sent_as_written_or_built_to_fit(_.order_ref, _.intent_id, _.result),
             message='a label that names a request is sent as written; any other reference fits the '
                     "broker's 255 bytes and ends with the id of its request")
@deal.safe
def checked_broker_reference(order_ref: str, intent_id: str) -> str:
    """``broker_reference`` with its rule stated as a contract: what the
    reservation will send for an order labelled ``order_ref`` under the
    request ``intent_id``. Asked only through ``checked_stamped_owner``."""
    return broker_reference(order_ref, intent_id)


# (deal asks the clause nearest the function first: a name, then whose.)
@deal.ensure(lambda _: _owner_of_what_will_be_built(_.order_ref, _.intent_id, _.result),
             message='the owner an opening is counted under is the owner of the reference the reservation '
                     'will build for its request')
@deal.ensure(lambda _: _is_an_owner_name(_.result),
             message='the owner an opening is counted under is a name: never empty, no padding, no delimiter')
@deal.safe
def checked_stamped_owner(order_ref: Optional[str], intent_id: Optional[str]) -> str:
    """``stamped_owner`` with its rule stated as a contract: the name both
    gate sites count an OPENING under (owner decision 27). The same answers
    as the plain form for everything it can be handed - where no reference
    can be built, ``order_owner`` of the label - and asked in one guarded
    place, ``Trader.stamped_owner``: a contract that fails here never stops
    an order (the head of this module)."""
    if (not intent_id or not isinstance(intent_id, str) or not isinstance(order_ref, str)
            or not can_be_built(order_ref, intent_id)):
        return order_owner(order_ref)
    return order_owner(checked_broker_reference(order_ref, intent_id))
