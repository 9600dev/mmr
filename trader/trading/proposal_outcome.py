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
from typing import Any, Dict, Iterable, List, Optional, Tuple

import deal

from trader.data.fill_pairing import fill_price_or_none

FILLED = 'filled'
PARTIAL = 'partially_filled'
CANCELLED_UNFILLED = 'cancelled_unfilled'
REJECTED = 'rejected'
WORKING = 'working'
UNKNOWN = 'unknown'

_EPS = 1e-9

# The slack below a proposal's creation (``events_for_proposal``): one day.
_SLACK = dt.timedelta(days=1)


def _etype(ev: Any) -> str:
    # ``t = getattr(ev, 'event_type', '')``, then ``str(getattr(t, 'value', t))``,
    # written as the attribute reads they are: the kernel's side-effect-free
    # vocabulary (tests/test_kernel_purity.py) has no ``getattr``, and a
    # default taken on AttributeError is what its third argument means.
    try:
        t = ev.event_type
    except AttributeError:
        return ''                    # the default '' has no ``value``: str('')
    try:
        value = t.value
    except AttributeError:
        value = t
    return str(value)


def _side(value: Any) -> str:
    """``'BUY'`` / ``'SELL'``, or ``''`` when ``value`` names neither."""
    side = str(value or '').strip().upper()
    return side if side in ('BUY', 'SELL') else ''


def _own(mark: Optional[str], own_suffix: str) -> bool:
    """Is this submission row the proposal's own? ``mark`` as ``submission_span`` reads it."""
    return mark is not None and bool(own_suffix) and mark.endswith(own_suffix)


def _span_is_the_rule(marks: List[Optional[str]], own_suffix: str, result: Tuple[int, int]) -> bool:
    start, end = result
    if not 0 <= start <= end <= len(marks):
        return False
    own = [index for index, mark in enumerate(marks) if _own(mark, own_suffix)]
    if start != (own[0] if own else 0):
        return False
    # nothing after the first row of the span is another submission ...
    if any(marks[index] is not None and not _own(marks[index], own_suffix)
           for index in range(start + 1, end)):
        return False
    # ... and the span stops only at one (or where the rows stop)
    return end == len(marks) or (end > start and marks[end] is not None
                                 and not _own(marks[end], own_suffix))


@deal.ensure(lambda marks, own_suffix, result: _span_is_the_rule(marks, own_suffix, result))
@deal.safe
def submission_span(marks: List[Optional[str]], own_suffix: str) -> Tuple[int, int]:
    """``(start, end)``: which rows of ONE order number are one submission's.

    ``marks`` has an entry for each journal row of the order number, in the
    journal's own sequence: None for a row that is not ORDER_SUBMITTED,
    otherwise the row's ``submission_identity`` ('' when it carries none).
    ``own_suffix`` is ``':<intent id>:<order id>'`` for the submission that is
    asked about, '' when its intent is not known. The rows are
    ``marks[start:end]`` (decision 50, N14):

    1. From the submission's OWN row - the first whose identity ends with
       ``own_suffix`` - up to, not including, the next ORDER_SUBMITTED row
       that is not its own. IB has handed an order number out twice (1946 and
       1950-1952 on 2026-11-14, after a gateway recreate): the next submission
       under the number is another order's, and so is everything after it.
       Rows before the own row are an older order's.
    2. With no own row (rows written before 2026-09-13 carry no identity; an
       exit whose audit write failed has no row): from the first row, up to,
       not including, the first ORDER_SUBMITTED row that is not that first row.

    The two are one walk: where no row is the submission's own, "not its own"
    is every ORDER_SUBMITTED row.
    """
    start = 0
    for index, mark in enumerate(marks):
        if _own(mark, own_suffix):
            start = index
            break
    for end in range(start + 1, len(marks)):
        if marks[end] is not None and not _own(marks[end], own_suffix):
            return start, end
    return start, len(marks)


def _mark(ev: Any) -> Optional[str]:
    """A journal row as ``submission_span`` reads it."""
    if _etype(ev) != 'ORDER_SUBMITTED':
        return None
    try:
        metadata = ev.metadata
    except AttributeError:
        metadata = None
    identity = metadata.get('submission_identity') if isinstance(metadata, dict) else None
    return identity if isinstance(identity, str) else ''


def _not_older(ev: Any, floor: Optional[dt.datetime]) -> bool:
    return floor is None or ev.timestamp is None or ev.timestamp >= floor


def _has_row_id(ev: Any) -> bool:
    """Does the event carry the journal's row id (``getattr(ev, 'id', None) is not None``)?"""
    try:
        return ev.id is not None
    except AttributeError:
        return False


def _by_order(rows: List[Any], ids: List[Any]) -> Dict[Any, List[Tuple[int, Any]]]:
    """``{order id: [(position in rows, event), ...]}`` for the events of
    ``ids``, each order's in the JOURNAL's sequence: by row id. Rows of an
    order that do not all carry one (events that never were in a store) keep
    the order they were given in."""
    wanted = set(ids)
    groups: Dict[Any, List[Tuple[int, Any]]] = {}
    for position, ev in enumerate(rows):
        if ev.order_id in wanted:
            groups.setdefault(ev.order_id, []).append((position, ev))
    for group in groups.values():
        if all(_has_row_id(ev) for _, ev in group):
            group.sort(key=lambda row: (row[1].id, row[0]))
    return groups


def _selection_is_the_rule(rows: List[Any], ids: List[Any], created_at: Optional[dt.datetime],
                           intent_id: Optional[str], result: List[Any]) -> bool:
    floor = (created_at - _SLACK) if created_at else None
    wanted = set(ids)
    # the events themselves, in the order given ...
    remaining = iter(rows)
    if not all(any(given is ev for given in remaining) for ev in result):
        return False
    # ... of the proposal's orders, none older than the lower bound
    if not all(ev.order_id in wanted and _not_older(ev, floor) for ev in result):
        return False
    kept = {id(ev) for ev in result}
    for order_id, group in _by_order(rows, ids).items():
        suffix = f':{intent_id}:{order_id}' if intent_id else ''
        marks = [_mark(ev) for _, ev in group]
        submissions = {id(ev): mark for (_, ev), mark in zip(group, marks)
                       if mark is not None and id(ev) in kept}
        # one submission: its own rows only, or a single row nobody can name
        if len(submissions) > 1 and not all(_own(mark, suffix) for mark in submissions.values()):
            return False
        # where the number was never re-used, everything from the lower bound
        if all(mark is None for mark in marks[1:]):
            if not all(id(ev) in kept for _, ev in group if _not_older(ev, floor)):
                return False
    return True


@deal.ensure(lambda rows, ids, created_at, intent_id, result:
             _selection_is_the_rule(rows, ids, created_at, intent_id, result))
@deal.safe
def _selected_events(rows: List[Any], ids: List[Any], created_at: Optional[dt.datetime],
                     intent_id: Optional[str]) -> List[Any]:
    """``events_for_proposal`` over lists, which its contract reads again."""
    floor = (created_at - _SLACK) if created_at else None
    kept = set()
    for order_id, group in _by_order(rows, ids).items():
        recent = [(position, ev) for position, ev in group if _not_older(ev, floor)]
        suffix = f':{intent_id}:{order_id}' if intent_id else ''
        start, end = submission_span([_mark(ev) for _, ev in recent], suffix)
        kept.update(position for position, _ in recent[start:end])
    return [ev for position, ev in enumerate(rows) if position in kept]


def events_for_proposal(events: Iterable[Any], order_ids: Iterable[Any],
                        created_at: Optional[dt.datetime],
                        intent_id: Optional[str] = None) -> List[Any]:
    """The journal events that are a proposal's own: for each of its order
    ids, the events of ONE submission under that number, not older than a day
    before the proposal was created.

    A proposal records bare order ids, and IB has handed the same id out
    again (after a gateway recreate; a paper-account reset restarts the
    sequence), so an id alone also names an older order and a newer one.

    Below, a time. The proposal table and the journal are stamped by different
    processes: a day of slack absorbs their zone difference, and beyond it an
    event is a stranger's. An event with no timestamp is kept, and with
    ``created_at`` None there is no floor.

    Above, the next submission under the same number (decision 50, N14;
    ``submission_span`` is the rule). ``intent_id`` is the proposal's intent
    (``metadata['client_intent_id']``, else ``proposal:<id>``, as approve
    derives it): the executioner stamps every ORDER_SUBMITTED row with
    ``submission:<account>:<client>:<intent id>:<order id>``, and a row is the
    proposal's own when its identity ENDS WITH ``:<intent id>:<order id>`` -
    the two components a reader knows, compared as one suffix (an intent id
    contains colons, so the identity is never split). The proposal's events of
    that order run from its own row to the next submission that is not its
    own. Where no row is its own - rows older than the identities, an exit
    whose audit write failed, ``intent_id`` None - they run from the lower
    bound to the first ORDER_SUBMITTED row that is not the first event read.
    "Next" and "first" are the journal's sequence (row id) among the rows of
    one order id, never the timestamps: the submission row is stamped by the
    executioner's local clock and the tracker's rows in UTC, so east of UTC an
    order's fill carries an earlier time than its own submission. There is no
    time window above: a GTC order that fills months later is the proposal's.

    Not closed by this (plan stage D, 7.A 18): for rows with no identity, an
    older order of the same number submitted inside the day of slack is taken
    for the proposal's own submission; a re-used number where neither order
    left an ORDER_SUBMITTED row keeps the lower bound only; a fill of the
    older order that is journaled after the newer order's submission is read
    with the newer one.

    ONE rule for the two readers of a proposal's outcome - the SDK
    (``MMR._proposal_fill_outcomes``: `mmr proposals`, `proposals show`) and
    ``Trader.reconcile_with_broker`` - which is why it is a function. The
    SDK had the floor; reconcile read the same journal for the same purpose
    without it, and settled a recent proposal ("the order journal records the
    outcome: filled", info) from a 90-day-old order that had carried its
    number (BUG-45).

    The events keep the order they were given in. Ids are compared as they
    are stored, with no coercion.
    """
    return _selected_events(list(events), list(order_ids), created_at, intent_id)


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
