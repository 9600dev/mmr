"""The arithmetic of the per-strategy PnL ledger: which fill rows count, and how
the BUY and SELL fills of one (strategy, instrument) become closed trades and
an open lot.

Moved here from trader/data/event_store.py, unchanged. Everything in this
module is pure: no I/O, no clock, no state between calls.
``EventStore.realized_pnl_by_strategy`` reads the rows and hands them over.
"""
from typing import Any, Dict, List, Optional

import math
import sys


def fill_price_or_none(price: Any, *, price_evaluable: bool = True) -> Optional[float]:
    """Return a proven positive fill price, excluding IB's unset sentinel.

    Legacy zero prices and replay fills with no price evidence remain
    unknown. Their quantities must still be matched by the ledger.
    """
    if price_evaluable is not True or isinstance(price, bool):
        return None
    try:
        value = float(price)
    except (TypeError, ValueError, OverflowError):
        return None
    return value if math.isfinite(value) and 0 < value < sys.float_info.max else None


def fill_order_key(metadata: Any, order_id: Any) -> Optional[str]:
    """The broker order an ORDER_FILLED row belongs to, or None if unknown.

    The order tracker derives fill rows as cumulative deltas per
    ``broker_identity``, so rows sharing one are by construction partial fills
    of one order. The numeric order id is the fallback for rows without it;
    IB has re-issued ids after a gateway recreate, which is why it is second.
    Zero is "not recorded", never an order.
    """
    identity = metadata.get('broker_identity') if isinstance(metadata, dict) else None
    if isinstance(identity, str) and identity:
        return f'broker:{identity}'
    if isinstance(order_id, int) and not isinstance(order_id, bool) and order_id > 0:
        return f'order:{order_id}'
    return None


def pair_fills_long_only(fills) -> tuple:
    """Pair BUY/SELL fills into round trips under the long-only invariant.

    ``fills``: iterable of (strategy_name, conid, action, quantity, price,
    timestamp[, order_key]) in CHRONOLOGICAL order. A BUY opens/extends the
    (strategy, conid) lot at a volume-weighted entry; a SELL realizes
    ``(exit - entry) x min(sell_qty, lot_qty)``. A SELL with no lot (manual
    interleaving, fills predating attribution) is counted, never guessed at.
    Missing or invalid prices produce ``None`` basis/PnL, but their known
    quantities still consume inventory. An unknown weighted-average basis
    remains unknown until the lot is flat; an unknown exit price does not
    alter the basis of the remaining shares.

    A closed trade is one SELL ORDER against a lot, not one fill row.
    ``order_key`` (see ``fill_order_key``) names the order a row belongs to:
    consecutive SELL rows of one (strategy, conid) that share it are partial
    fills of one exit and are merged into ONE closed trade — quantity and PnL
    summed, exit price volume-weighted, ``closed_at`` the last fill, ``fills``
    the number of rows. If any of them is unpriced the trade's PnL is unknown.
    A BUY in between ends the merge (the cost basis changed). Rows with no
    ``order_key`` cannot be grouped and stay one trade each. The cap on an
    oversized SELL applies to the order as well: once its earlier fills have
    flattened the lot, the rest of the same order is the capped excess and is
    not an unmatched sell.

    Returns ``(closed_trades, open_lots, unmatched_sells)``. Pure function —
    tests drive it with fabricated rows.
    """
    lots: Dict[tuple, list] = {}
    closed: List[dict] = []
    # (strategy, conid) -> (order_key, closed trade) while that lot's most
    # recent fill was a SELL; a BUY clears it.
    last_exit: Dict[tuple, tuple] = {}
    unmatched_sells = 0
    for row in fills:
        strategy, conid, action, quantity, price, ts = row[:6]
        order_key = row[6] if len(row) > 6 else None
        try:
            qty = float(quantity or 0.0)
        except (TypeError, ValueError, OverflowError):
            continue
        if not math.isfinite(qty) or qty <= 0 or isinstance(quantity, bool):
            continue
        px = fill_price_or_none(price)
        key = (strategy, conid)
        side = (action or '').upper()
        if side == 'BUY':
            last_exit.pop(key, None)
            if key in lots:
                held_qty, held_px = lots[key]
                new_qty = held_qty + qty
                basis = (held_qty / new_qty * held_px + qty / new_qty * px
                         if held_px is not None and px is not None else None)
                lots[key] = [new_qty, basis]
            else:
                lots[key] = [qty, px]
        elif side == 'SELL':
            previous = last_exit.get(key)
            same_order = (order_key is not None and previous is not None
                          and previous[0] == order_key)
            if key not in lots or lots[key][0] <= 0:
                if not same_order:
                    unmatched_sells += 1
                continue
            held_qty, held_px = lots[key]
            close_qty = min(qty, held_qty)
            pnl = (px - held_px) * close_qty if px is not None and held_px is not None else None
            if pnl is not None and not math.isfinite(pnl):
                pnl = None
            if same_order and previous is not None:
                trade = previous[1]
                merged_qty = trade['quantity'] + close_qty
                trade['exit_price'] = (
                    (trade['exit_price'] * trade['quantity'] + px * close_qty) / merged_qty
                    if trade['exit_price'] is not None and px is not None else None)
                trade['pnl'] = (trade['pnl'] + pnl
                                if trade['pnl'] is not None and pnl is not None else None)
                trade['quantity'] = merged_qty
                trade['closed_at'] = ts
                trade['fills'] += 1
            else:
                trade = {
                    'strategy': strategy, 'conid': conid, 'quantity': close_qty,
                    'entry_price': held_px, 'exit_price': px,
                    'pnl': pnl, 'closed_at': ts, 'fills': 1,
                }
                closed.append(trade)
            last_exit[key] = (order_key, trade)
            remaining = held_qty - close_qty
            if remaining <= 1e-9:
                del lots[key]
            else:
                lots[key][0] = remaining
    open_lots = [
        {'strategy': k[0], 'conid': k[1], 'quantity': v[0], 'entry_price': v[1]}
        for k, v in lots.items()
    ]
    return closed, open_lots, unmatched_sells
