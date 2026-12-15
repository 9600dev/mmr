"""Recover strategy attribution and execution identity from broker orderRef."""
from __future__ import annotations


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

    What this does NOT settle: a label longer than the broker reference can
    carry is cut by ``reserve_broker_order`` after the gate has counted, so
    its rows are stamped with the cut name and counted under the whole one;
    and a caller that changes its label per order has one bucket per label.
    Whether these limits are meant to bound the account is the owner's
    decision, not this function's.
    """
    return str(order_ref or '').split('|mmr:', 1)[0].strip() or 'manual'
