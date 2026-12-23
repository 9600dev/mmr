"""What IB says of an order in the moment after it was sent.

The trader answers as soon as an order is out. IB's refusal comes about a tenth of a second after
that: `sell HTCR` was answered "success" for a short IB would not lend, `buy F --limit 40` for a price
it does not accept, and an order for the open, sent during the session, "approved and submitted"
(paper, 2026-12-23). Whoever reports an order to a person looks once more, with this.

A report, never a decision: nothing is sent or changed, and what cannot be read leaves the reply as
it was. The verdict on an order is ``order_acceptance.classify``, the one the server gives.
"""
from __future__ import annotations

import re
import time
from typing import Any, Dict, Iterable, List, Optional

# How long a reply waits for IB's first word.
FIRST_WORD_S = 1.2
NO_REASON = 'IB gave no reason'


def as_ib_has_them(mmr, order_ids: Iterable[Any]) -> Dict[int, Any]:
    """The orders just sent as IB has them a moment later, by order id. ``mmr`` is the SDK."""
    from trader.trading.order_acceptance import ACCEPTED, ENDED, classify
    try:
        wanted = {int(number) for number in order_ids if number}
        until = time.monotonic() + FIRST_WORD_S
        while wanted:
            found = {trade.order.orderId: trade for trade in mmr._latest_trades()
                     if trade.order.orderId in wanted and '|mmr:' in str(trade.order.orderRef or '')}
            # The reason of a refusal can come after its status.
            waiting = [trade for trade in found.values() if classify(trade)[0] not in (ACCEPTED, ENDED)
                       and (refused_by_ib(trade) or NO_REASON).endswith(NO_REASON)]
            if len(found) < len(wanted) or not waiting or time.monotonic() >= until:
                return found
            time.sleep(0.1)
    except Exception:       # no log line either: a reader of `--json` may have the log on the same stream
        return {}
    return {}


def refused_by_ib(trade) -> Optional[str]:
    """What IB said of an order it ended with nothing of it filled; None for every other order, one that
    a cancel ended included."""
    from trader.trading.order_acceptance import REJECTED, classify, is_over
    try:
        verdict, reason = classify(trade)
        if verdict != REJECTED or not is_over(trade):
            return None
        status = trade.orderStatus.status
        said = ' '.join(reason.removeprefix(status).removeprefix(':').replace('<br>', ' ').split()) or NO_REASON
        for prefix in ('Order rejected - reason:', 'Order Canceled - reason:'):
            said = said.split(prefix, 1)[-1]
        said = re.sub(r'^Error \d+, reqId \d+: ', '', said).strip()
        return f'IB refused order {trade.order.orderId} ({status}, nothing filled): {said}'
    except Exception:
        return None


def refusals_among(sent: Dict[int, Any], order_ids: Iterable[Any]) -> List[str]:
    """What IB refused of these orders, one line each, in the order they were named."""
    return [line for line in (refused_by_ib(sent[number]) for number in dict.fromkeys(order_ids) if number in sent) if line]
