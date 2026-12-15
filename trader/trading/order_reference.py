"""Recover strategy attribution and execution identity from broker orderRef."""
from __future__ import annotations

from typing import Optional

# No function of this module carries a runtime contract (a ``@deal``
# decorator), on purpose. ``Trader.reserve_broker_order`` calls
# ``broker_reference`` for EVERY order it reserves - closes and protective
# stops included - and a contract that fails while an order is being placed
# refuses the placement, an exit as well as an opening. Each such self-check
# is a reviewed entry of tests/test_self_checks_on_the_order_path.py (owner
# decision 94, still open), and building a reference could not fail before it
# was a function. What these functions must do is held by tests, which cannot
# refuse an order: tests/test_owner_label_cut_as_stamped.py.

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
    can fail no more than they could. (No runtime contract: see the head of
    this module.)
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
