"""May the operator retire a reservation the broker has not confirmed ended?

``mmr reservations settle ... --attest`` releases the capacity a physical
order reserved WITHOUT the broker's own final word on that order. This module
holds the one decision behind it, as a pure function, so that what the act is
accepted on can be stated, checked symbolically and mutated.

Two kinds of tracker row can stand beside a reservation, and until
2026-12-15 they were not told apart:

* a LIVE observation - the broker has reported the order since the current
  connection's replay began (an order or status callback, the replay's own
  answer, an open-order read). That is broker evidence of this connection and
  it refuses the act, whatever its status: only the broker's exact final fill
  quantity retires such a claim.
* a RESTORED observation - a row hydrated from the journal at start, or last
  reported before the current connection's replay began, that the broker has
  not reported on this connection (``observedSinceReplay`` false). It is what
  an order that was filled or cancelled while the service was down leaves
  behind (BUG-62): it reserved the whole position, deferred every exit of the
  instrument and refused the release documented for exactly that.

The owner's decision 1 (2026-12-13): nothing automatic; the operator's attested
act is accepted "once this connection has replayed and read open orders and
nothing matches". So a restored observation no longer refuses, PROVIDED the
reservation is under this trader's own client id (another client's working
orders are not listed in this connection's open-order read, so their absence
proves nothing) and an open-order read made for this act succeeded.

Pure: no clock, no journal, no broker. The caller gathers the evidence; the
answer is None or WHICH rule refuses, and the caller says it in words
(``Trader.settle_order_reservation`` - they stay where they always were).

Contracts are ``deal.pre`` / ``deal.ensure`` with ``deal.safe`` only (the rule
for code that runs inside a service - see ``gateway_recovery``).
"""
from __future__ import annotations

from typing import Optional

import deal

# Which rule refuses. Names, not messages.
VIEW_INCOMPLETE = 'view-incomplete'             # no replay of this connection, or one is owed, or no socket
EVIDENCE_MATCHES = 'evidence-matches'           # the broker has reported the identity (or another client's row)
OPEN_ORDERS_UNREAD = 'open-orders-unread'       # journal-only row, and no successful read made for the act
SESSION_HOLDS = 'session-holds-identity'        # a Trade of this IB session carries the identity
WORKING_ORDER_MATCHES = 'working-order-matches'
REASONS = (VIEW_INCOMPLETE, EVIDENCE_MATCHES, OPEN_ORDERS_UNREAD, SESSION_HOLDS, WORKING_ORDER_MATCHES)

# What a journal-only row is called wherever an operator reads one.
JOURNAL_ONLY_NOTE = ('journal row from an earlier session; the broker has not reported this order on '
                     'this connection')


@deal.safe
@deal.pre(lambda view_complete, verdict_settles, live_observations, restored_observations, own_client,
          open_orders_read, session_holds_identity, working_order_matches:
          live_observations >= 0 and restored_observations >= 0)
# Accepted implies the broker view of this connection is complete.
@deal.ensure(lambda view_complete, verdict_settles, live_observations, restored_observations, own_client,
             open_orders_read, session_holds_identity, working_order_matches, result:
             result is not None or view_complete)
# Accepted implies no live observation, unless broker evidence already settles the claim.
@deal.ensure(lambda view_complete, verdict_settles, live_observations, restored_observations, own_client,
             open_orders_read, session_holds_identity, working_order_matches, result:
             result is not None or live_observations == 0 or verdict_settles)
# Accepted beside a restored observation implies this trader's client id and a successful read.
@deal.ensure(lambda view_complete, verdict_settles, live_observations, restored_observations, own_client,
             open_orders_read, session_holds_identity, working_order_matches, result:
             result is not None or restored_observations == 0 or verdict_settles
             or (own_client and open_orders_read))
# Accepted implies no session Trade and no working order carries the identity.
@deal.ensure(lambda view_complete, verdict_settles, live_observations, restored_observations, own_client,
             open_orders_read, session_holds_identity, working_order_matches, result:
             result is not None or not (session_holds_identity or working_order_matches))
# With no restored observation the answer is the rule as it stood before the mark existed.
@deal.ensure(lambda view_complete, verdict_settles, live_observations, restored_observations, own_client,
             open_orders_read, session_holds_identity, working_order_matches, result:
             restored_observations != 0 or result == rule_before_the_mark(
                 view_complete, verdict_settles, live_observations,
                 session_holds_identity, working_order_matches))
def operator_settlement_refusal(view_complete: bool, verdict_settles: bool, live_observations: int,
                                restored_observations: int, own_client: bool, open_orders_read: bool,
                                session_holds_identity: bool, working_order_matches: bool) -> Optional[str]:
    """Which rule refuses the operator's settlement of one reservation (one of
    ``REASONS``), or None when it is accepted.

    ``view_complete``: this connection has replayed and the tracker owes no
    replay. ``verdict_settles``: exact broker evidence already retires the
    claim. ``live_observations`` / ``restored_observations``: how many tracker
    rows match the identity, by whether the broker reported them since this
    connection's replay began. ``own_client``: the reservation is under this
    trader's client id. ``open_orders_read``: an open-order read made for this
    act, on this connection, succeeded (and was fed to the tracker BEFORE the
    observations were counted - an order it listed is a live observation).
    ``session_holds_identity``: a Trade of this IB session carries the
    identity. ``working_order_matches``: a working order does.
    """
    if not view_complete:
        return VIEW_INCOMPLETE
    if not verdict_settles:
        if live_observations > 0:
            return EVIDENCE_MATCHES
        if restored_observations > 0:
            if not own_client:
                # Another client's order: this connection's open-order read
                # does not list it, so the act is not offered (as before).
                return EVIDENCE_MATCHES
            if not open_orders_read:
                return OPEN_ORDERS_UNREAD
    if session_holds_identity:
        return SESSION_HOLDS
    if working_order_matches:
        return WORKING_ORDER_MATCHES
    return None


def rule_before_the_mark(view_complete: bool, verdict_settles: bool, observations: int,
                         session_holds_identity: bool, working_order_matches: bool) -> Optional[str]:
    """The inline rule of ``Trader.settle_order_reservation`` as it stood
    before rows carried ``observedSinceReplay``: every matching tracker row
    refused. Kept as the reference the function above is held to wherever no
    restored observation is involved."""
    if not view_complete:
        return VIEW_INCOMPLETE
    if observations > 0 and not verdict_settles:
        return EVIDENCE_MATCHES
    if session_holds_identity:
        return SESSION_HOLDS
    if working_order_matches:
        return WORKING_ORDER_MATCHES
    return None
