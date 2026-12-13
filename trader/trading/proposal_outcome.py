"""Derived fill outcome for EXECUTED proposals.

EXECUTED is terminal in the proposal state machine (tests/invariants pin it:
``'EXECUTED': set()``) and means "orders were submitted", not "filled". An
order that was later cancelled with zero fill still leaves its proposal
EXECUTED, so the ledger alone can't tell a filled trade from a dud.

Rather than mutate the audit trail, the outcome is DERIVED at read time from
the order events trader_service persists in ``trading_events``
(ORDER_FILLED rows are fill deltas; ORDER_CANCELLED / ORDER_REJECTED carry
the broker status). Two pure functions, no I/O: which journal events are a
proposal's own (``events_for_proposal``), and what they add up to
(``fill_outcome``).
"""
import datetime as dt
from typing import Any, Iterable, List, Optional

from trader.data.fill_pairing import fill_price_or_none

FILLED = 'filled'
PARTIAL = 'partially_filled'
CANCELLED_UNFILLED = 'cancelled_unfilled'
REJECTED = 'rejected'
WORKING = 'working'
UNKNOWN = 'unknown'

_EPS = 1e-9


def _etype(ev: Any) -> str:
    t = getattr(ev, 'event_type', '')
    return str(getattr(t, 'value', t))


def _side(value: Any) -> str:
    """``'BUY'`` / ``'SELL'``, or ``''`` when ``value`` names neither."""
    side = str(value or '').strip().upper()
    return side if side in ('BUY', 'SELL') else ''


def events_for_proposal(events: Iterable[Any], order_ids: Iterable[Any],
                        created_at: Optional[dt.datetime]) -> List[Any]:
    """The journal events that are a proposal's own: those of its order ids
    that are not older than a day before the proposal was created.

    A proposal records bare order ids, and IB has handed the same id out
    again (after a gateway recreate; a paper-account reset restarts the
    sequence), so an id alone also names an older order. The proposal table
    and the journal are stamped by different processes: a day of slack absorbs
    their zone difference, and beyond it an event is a stranger's. An event
    with no timestamp is kept, and with ``created_at`` None there is no floor.

    ONE rule for the two readers of a proposal's outcome - the SDK
    (``MMR._proposal_fill_outcomes``: `mmr proposals`, `proposals show`) and
    ``Trader.reconcile_with_broker`` - which is why it is a function. The
    SDK had the floor; reconcile read the same journal for the same purpose
    without it, and settled a recent proposal ("the order journal records the
    outcome: filled", info) from a 90-day-old order that had carried its
    number (BUG-45).

    The events keep the order they were given in. Ids are compared as they
    are stored, with no coercion. There is no UPPER bound: a newer order that
    re-uses the id is still read as the proposal's (decision N14).
    """
    ids = set(order_ids)
    floor = (created_at - dt.timedelta(days=1)) if created_at else None
    return [e for e in events if e.order_id in ids
            and (floor is None or e.timestamp is None or e.timestamp >= floor)]


def fill_outcome(events: Iterable[Any], order_ids: Iterable[int],
                 target_quantity: Optional[float] = None,
                 action: Optional[str] = None) -> dict:
    """Summarise what actually happened to a proposal's ENTRY.

    A proposal with an exit spec records every order it placed: the entry and
    its take-profit / stop / trailing legs, which trade the OPPOSITE side. The
    outcome, ``filled_quantity`` and ``avg_fill_price`` describe the entry
    side only; exit-leg fills are reported apart. Summing both sides read a
    BUY 100 whose take-profit sold as "filled 200" at a blend of the two
    prices, a half-filled entry closed by its stop as fully filled, and an
    amount-sized bracket as never more than partially filled (one leg of a
    bracket always ends cancelled).

    An order's side is the ``action`` on its journal events. An order whose
    events name no side counts with the entry, so a single-order proposal and
    the same-side halves of a position-crossing order (reduction + opening
    remainder) are summarised exactly as before.

    Args:
        events: TradingEvent-like objects (event_type, order_id, action,
            quantity, price, timestamp, metadata) for the proposal's orders.
        order_ids: the proposal's recorded order ids, entry first (every
            placement path lists it first).
        target_quantity: the proposal's share quantity, if it had one.
        action: the proposal's action (BUY / SELL). When omitted, the entry
            side is the side of the FIRST order id.

    Returns:
        dict with ``outcome`` (filled | partially_filled | cancelled_unfilled |
        rejected | working | unknown), ``filled_quantity``, ``avg_fill_price``
        (None when nothing filled, or when a fill row has no proven price),
        ``exit_filled_quantity``, ``exit_avg_fill_price`` (None when no exit
        leg filled, or when one of its fill rows has no proven price) and
        per-order ``orders`` detail (``filled_quantity``, ``state``, ``role``:
        entry | exit).

    The average is the volume-weighted price of the fill rows read for that
    side, and it is a number only when EVERY one of them has a proven price -
    the ledger's rule for what a fill price is (``fill_price_or_none``:
    positive, finite, below IB's unset sentinel, not marked
    ``price_evaluable: False``). A replay can prove that shares filled without
    proving what they cost; such shares count in ``filled_quantity`` and make
    the average unknown. It used to be the notional of the PRICED rows divided
    by ALL the shares: 40 unpriced + 20 @ 12.00 read "filled 60 @ 4" (BUG-45).

    Not decided here (decision 13e): shares the broker's cumulative figure
    reports beyond the rows read (an early row outside the window the journal
    is read through) have no price either, and the average is still that of
    the rows read - tests/test_proposal_outcome_table.py pins it.
    """
    ids = [int(o) for o in (order_ids or [])]
    per: dict = {oid: {'filled': 0.0, 'cum': 0.0, 'priced': 0.0, 'notional': 0.0, 'terminal': None,
                       'remaining': None, 'events': 0, 'side': ''} for oid in ids}
    for ev in sorted(events, key=lambda e: (getattr(e, 'timestamp', None) is None,
                                            getattr(e, 'timestamp', None) or 0,
                                            getattr(e, 'id', 0) or 0)):
        oid = int(getattr(ev, 'order_id', 0) or 0)
        if oid not in per:
            continue
        o = per[oid]
        o['events'] += 1
        o['side'] = o['side'] or _side(getattr(ev, 'action', ''))
        md = getattr(ev, 'metadata', None) or {}
        kind = _etype(ev)
        if kind == 'ORDER_FILLED':
            q = float(getattr(ev, 'quantity', 0) or 0)
            if q > 0:
                o['filled'] += q
                px = fill_price_or_none(getattr(ev, 'price', None),
                                        price_evaluable=md.get('price_evaluable', True))
                if px is not None:
                    o['priced'] += q
                    o['notional'] += q * px
            cum = md.get('cumulative_filled')
            if isinstance(cum, (int, float)):
                o['cum'] = max(o['cum'], float(cum))
        elif kind in ('ORDER_CANCELLED', 'ORDER_REJECTED'):
            o['terminal'] = 'rejected' if kind == 'ORDER_REJECTED' else 'cancelled'
        if isinstance(md.get('remaining'), (int, float)):
            o['remaining'] = float(md['remaining'])

    entry_side = _side(action) or (per[ids[0]]['side'] if ids else '')

    orders = {}
    entry_ids = []
    total = 0.0
    exit_total = 0.0
    for oid, o in per.items():
        filled = max(o['filled'], o['cum'])
        is_exit = bool(entry_side and o['side'] and o['side'] != entry_side)
        if is_exit:
            exit_total += filled
        else:
            entry_ids.append(oid)
            total += filled
        done = (o['remaining'] is not None and o['remaining'] <= _EPS and filled > _EPS)
        state = ('filled' if done else o['terminal'] if o['terminal'] else
                 'working' if o['events'] else 'no_events')
        orders[oid] = {'filled_quantity': filled, 'state': state,
                       'role': 'exit' if is_exit else 'entry'}

    if not entry_ids or all(per[oid]['events'] == 0 for oid in entry_ids):
        outcome = UNKNOWN
    elif total > _EPS:
        if target_quantity is not None and target_quantity == target_quantity and target_quantity > 0:
            complete = total + _EPS >= float(target_quantity)
        else:
            complete = all(orders[oid]['state'] == 'filled' for oid in entry_ids)
        outcome = FILLED if complete else PARTIAL
    else:
        states = {orders[oid]['state'] for oid in entry_ids}
        if states <= {'cancelled', 'rejected'}:
            outcome = REJECTED if states == {'rejected'} else CANCELLED_UNFILLED
        else:
            outcome = WORKING

    def average_price(oids: list) -> Optional[float]:
        # Every share of the fill rows read, and those of them with a proven
        # price. Unless the two are the same shares there is no average: what
        # the priced rows cost divided by all the shares is a price nobody
        # traded at, and divided by their own shares it is the price of a part
        # printed beside the quantity of the whole.
        counted = sum(per[oid]['filled'] for oid in oids)
        priced = sum(per[oid]['priced'] for oid in oids)
        if priced <= _EPS or counted - priced > _EPS:
            return None
        return sum(per[oid]['notional'] for oid in oids) / priced

    return {
        'outcome': outcome,
        'filled_quantity': total,
        'avg_fill_price': average_price(entry_ids),
        'exit_filled_quantity': exit_total,
        'exit_avg_fill_price': average_price([oid for oid in per if orders[oid]['role'] == 'exit']),
        'orders': orders,
    }
