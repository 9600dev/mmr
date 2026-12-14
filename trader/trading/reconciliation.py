"""Broker-truth reconciliation.

After a trader_service restart (or a crash mid-approve), internal state — the
proposal store and the in-memory book — can diverge from what IB actually did:
a proposal marked EXECUTED whose order never filled, an APPROVED proposal whose
order is quietly live (an approve() that timed out), or a position left without a
protective order.

This module cross-checks recent non-terminal / recently-executed proposals and
current positions against live IB open-orders + executions + positions and
produces a report of divergences.

REPORT-ONLY: it never places or cancels orders and does not mutate proposal
status. It surfaces divergence for a human / the LLM loop to act on. (Auto-repair
of unambiguous proposal-status divergences is a deliberate future extension,
gated behind an explicit flag.)

The core ``reconcile()`` is pure — it takes already-normalised dicts + proposals
and returns a report — so it is unit-testable without IB. The live wrapper on the
Trader normalises IB objects into those dicts.

A READ THAT FAILED IS NOT AN EMPTY ANSWER. The report is built from six inputs
(``INPUTS``). The wrapper names the ones it could not read (``unreadable``) and
the report then says so three ways: ``incomplete`` is true, ``unreadable`` maps
each such input to why, and one ``input_unreadable`` finding (a warning, so the
report is ``diverged``) states what the report therefore cannot say. And no
conclusion is drawn from the ABSENCE of a row in an input that was not read:
"no matching IB order/fill found - safe to re-evaluate" is said of an APPROVED
proposal only when open orders and executions were both read (otherwise
``approved_unverified``: do NOT re-approve), "IB has no open order or recent
fill" of an EXECUTED one only when the order journal was read as well
(otherwise ``executed_unverified``), and "has no protective order" of a
position only when open orders were read (otherwise ``protection_unverified``).
What a row that WAS read shows - an order working, a fill, a journal outcome -
is reported as before, without the clause that needed the missing input. Until
2026-12-14 a failed read was an empty list, and the report told the operator
that an order it had not looked for did not exist (BUG-47, BUG-94).
"""
from __future__ import annotations

import datetime as dt
from dataclasses import asdict, dataclass, field
from typing import Any, Dict, List, Mapping, Optional

# IB order statuses that mean the order is still working at the broker.
_WORKING = {'PreSubmitted', 'Submitted', 'PendingSubmit', 'ApiPending', 'PendingCancel'}
# Order types that protect an existing position (stop / trailing stop / take-profit).
_PROTECTIVE_TYPES = {'STP', 'STP LMT', 'TRAIL', 'TRAIL LIMIT', 'LMT'}

# The inputs a report is built from, in the order the live wrapper reads them.
# ``reconcile(unreadable=...)`` may name these and nothing else.
INPUTS = ('open_orders', 'executions', 'positions', 'proposals', 'position_groups', 'order_journal')

# input -> (what it is called in a finding, what a report built without it cannot say)
_UNREAD = {
    'open_orders': ("IB's open orders",
                    'whether an order is working at IB, and whether a position has a protective '
                    'order, is not verified'),
    'executions': ("IB's executions", 'whether an order has filled is not verified'),
    # No word on where positions come from: that is get_positions' to say.
    'positions': ('the positions', 'no position was checked for a protective order'),
    'proposals': ('the proposal store', 'no proposal was checked against the broker'),
    'position_groups': ('the position groups',
                        'a position that holds without a stop by design (a rebalance sleeve member) '
                        'is reported like any other position without one'),
    'order_journal': ('the order journal',
                      'the outcome of an EXECUTED proposal whose order IB does not report is not known'),
}

# Only reconcile proposals touched within this window — IB's reqExecutions only
# returns the recent (same-session) fills, so an old EXECUTED proposal legitimately
# has no execution record and must not be flagged as divergent.
_RECENT_DAYS = 2


@dataclass
class ReconciliationFinding:
    kind: str            # 'executed_not_filled' | 'approved_working' | ...
    severity: str        # 'critical' | 'warning' | 'info'
    symbol: str
    detail: str
    proposal_id: Optional[int] = None

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)


@dataclass
class ReconciliationReport:
    findings: List[ReconciliationFinding] = field(default_factory=list)
    checked_proposals: int = 0
    checked_positions: int = 0
    ib_open_orders: int = 0
    ib_executions: int = 0
    # input name (one of INPUTS) -> why it could not be read. Empty: all were.
    unreadable: Dict[str, str] = field(default_factory=dict)

    @property
    def diverged(self) -> bool:
        return any(f.severity in ('critical', 'warning') for f in self.findings)

    @property
    def incomplete(self) -> bool:
        """An input could not be read: the report says less than it looks."""
        return bool(self.unreadable)

    def to_dict(self) -> Dict[str, Any]:
        return {
            'diverged': self.diverged,
            'checked_proposals': self.checked_proposals,
            'checked_positions': self.checked_positions,
            'ib_open_orders': self.ib_open_orders,
            'ib_executions': self.ib_executions,
            'findings': [f.to_dict() for f in self.findings],
            'incomplete': self.incomplete,
            'unreadable': dict(self.unreadable),
        }


def _unread_inputs(unreadable: Optional[Mapping[str, str]]) -> Dict[str, str]:
    """``unreadable`` as the report keeps it: input -> why, in the order of INPUTS."""
    if unreadable is None:
        return {}
    if not isinstance(unreadable, Mapping):
        raise TypeError(f'reconcile: unreadable must map an input name to why it could not be read, '
                        f'not {type(unreadable).__name__}')
    unknown = [name for name in unreadable if name not in INPUTS]
    if unknown:
        raise ValueError(f'reconcile: {unknown!r} is not an input of a report; the inputs are '
                         f'{", ".join(INPUTS)}')
    return {name: str(unreadable[name]) for name in INPUTS if name in unreadable}


def _not_read(unread: Mapping[str, str], *names: str) -> str:
    """Those of ``names`` that were not read, as a clause: "IB's open orders and
    IB's executions could not be read"."""
    missing = [_UNREAD[name][0] for name in names if name in unread]
    listed = missing[0] if len(missing) == 1 else f'{", ".join(missing[:-1])} and {missing[-1]}'
    return f'{listed} could not be read'


def _is_recent(when: Optional[dt.datetime], now: dt.datetime) -> bool:
    if when is None:
        return True  # unknown age → don't skip (conservative: check it)
    try:
        return (now - when) <= dt.timedelta(days=_RECENT_DAYS)
    except Exception:
        return True


def reconcile(
    proposals: List[Any],
    open_orders: List[Dict[str, Any]],
    executions: List[Dict[str, Any]],
    positions: List[Dict[str, Any]],
    now: Optional[dt.datetime] = None,
    unprotected_by_design: Optional[set] = None,
    known_outcomes: Optional[Dict[Any, str]] = None,
    unreadable: Optional[Mapping[str, str]] = None,
    account: Optional[str] = None,
) -> ReconciliationReport:
    """Pure reconciliation core.

    ``proposals`` are TradeProposal-like objects (need: status, order_ids, symbol,
    action, quantity, id, updated_at). ``open_orders`` / ``executions`` /
    ``positions`` are normalised dicts (see the live wrapper for the shape).
    ``unprotected_by_design`` names symbols that deliberately hold without a
    protective order (e.g. members of a monthly rebalance sleeve); a missing
    stop on those is reported at ``info`` severity, not as a warning.

    ``unreadable`` maps each input the caller could NOT read (a name in
    ``INPUTS``; any other raises ``ValueError``) to why. The caller hands an
    empty value for such an input - a half-built list is not a read - and the
    report draws no conclusion from what is absent there: see the module
    docstring. With ``unreadable`` None or empty the findings are exactly what
    they were before the keyword existed.

    ``account`` is the account the positions belong to. An open order that
    states ANOTHER account (its ``account`` key) is not protection for them:
    the open-orders read covers every account of the login, and a stop on the
    same instrument in the other account used to silence ``unprotected_position``
    here. An order that states no account, and a call without ``account``,
    are judged as before. Only protection is scoped: how proposals are matched
    to open orders and fills does not read the account.
    """
    unread = _unread_inputs(unreadable)
    orders_read = 'open_orders' not in unread
    fills_read = 'executions' not in unread
    journal_read = 'order_journal' not in unread
    unprotected_by_design = set(unprotected_by_design or ())
    # proposal id -> derived fill outcome from our own order-event journal
    # (trader.trading.proposal_outcome). IB only replays recent executions, so
    # an old fill or a cancel is invisible to it; the journal still knows.
    known_outcomes = dict(known_outcomes or {})
    _terminal_outcomes = {'filled', 'partially_filled', 'cancelled_unfilled', 'rejected'}
    now = now or dt.datetime.now()
    report = ReconciliationReport(
        ib_open_orders=len(open_orders),
        ib_executions=len(executions),
        unreadable=unread,
    )
    # First, what the report could not look at: every finding below is read
    # with that in mind. A warning each, so an incomplete report is `diverged`
    # and is never the one with no findings.
    for name, why in unread.items():
        what, consequence = _UNREAD[name]
        report.findings.append(ReconciliationFinding(
            kind='input_unreadable', severity='warning', symbol='',
            detail=f'{what} could not be read' + (f' ({why})' if why else '') + f': {consequence}'))

    open_by_id = {o['order_id']: o for o in open_orders if o.get('order_id')}
    open_ids = set(open_by_id)
    filled_ids = {e['order_id'] for e in executions if e.get('order_id')}

    # Recent executions/open orders indexed by (symbol, action) for proposals that
    # have no reliable order_id link (APPROVED that never reached EXECUTED).
    def _norm_action(a: str) -> str:
        a = (a or '').upper()
        if a in ('BOT', 'BUY'):
            return 'BUY'
        if a in ('SLD', 'SELL'):
            return 'SELL'
        return a

    fills_by_key: Dict[tuple, int] = {}
    for e in executions:
        key = (e.get('symbol', ''), _norm_action(e.get('side', '')))
        fills_by_key[key] = fills_by_key.get(key, 0) + 1
    open_by_key: Dict[tuple, int] = {}
    for o in open_orders:
        key = (o.get('symbol', ''), _norm_action(o.get('action', '')))
        open_by_key[key] = open_by_key.get(key, 0) + 1

    for p in proposals:
        status = getattr(p, 'status', '')
        if status not in ('EXECUTED', 'APPROVED'):
            continue
        # EXECUTED rows are checked only while IB still reports their fills.
        # APPROVED rows are checked at ANY age: a claim that never reached a
        # terminal state is exactly what reconcile exists to surface (#74 sat
        # APPROVED from 2026-07-27 to 2026-11-05 with checked_proposals=0).
        if status == 'EXECUTED' and not _is_recent(getattr(p, 'updated_at', None), now):
            continue
        report.checked_proposals += 1
        pid = getattr(p, 'id', None)
        symbol = getattr(p, 'symbol', '') or ''
        action = _norm_action(getattr(p, 'action', ''))
        order_ids = list(getattr(p, 'order_ids', []) or [])

        if status == 'EXECUTED':
            if order_ids:
                if any(oid in filled_ids for oid in order_ids):
                    continue  # confirmed filled — no finding
                if any(oid in open_ids for oid in order_ids):
                    # The working order is a row that was read. "(not filled)"
                    # is the absence of a fill, and is said only of executions
                    # that were read: a bracket whose entry filled still has
                    # its stop working.
                    if fills_read:
                        detail = (f'proposal marked EXECUTED but its order(s) {order_ids} are '
                                  f'still WORKING at IB (not filled)')
                    else:
                        working = [oid for oid in order_ids if oid in open_ids]
                        detail = (f'proposal marked EXECUTED and order(s) {working} are still '
                                  f'WORKING at IB; whether it has filled is not verified '
                                  f'({_not_read(unread, "executions")})')
                    report.findings.append(ReconciliationFinding(
                        kind='executed_still_working', severity='warning',
                        symbol=symbol, proposal_id=pid, detail=detail))
                elif known_outcomes.get(pid) in _terminal_outcomes:
                    # The journal's outcome is a row that was read. What IB
                    # reports is said only when IB was read.
                    if orders_read and fills_read:
                        at_ib = f'IB no longer reports order(s) {order_ids}'
                    else:
                        at_ib = (f'whether IB still reports order(s) {order_ids} is not verified '
                                 f'({_not_read(unread, "open_orders", "executions")})')
                    report.findings.append(ReconciliationFinding(
                        kind='executed_outcome_known', severity='info',
                        symbol=symbol, proposal_id=pid,
                        detail=f'{at_ib}; the order journal records the outcome: {known_outcomes[pid]}'))
                elif orders_read and fills_read and journal_read:
                    report.findings.append(ReconciliationFinding(
                        kind='executed_no_broker_record', severity='warning',
                        symbol=symbol, proposal_id=pid,
                        detail=(f'proposal marked EXECUTED but IB has no open order or '
                                f'recent fill for order(s) {order_ids} — verify manually')))
                else:
                    # Nothing was found - in inputs of which at least one was
                    # not read. That is not "IB has no record".
                    report.findings.append(ReconciliationFinding(
                        kind='executed_unverified', severity='warning',
                        symbol=symbol, proposal_id=pid,
                        detail=(f'proposal marked EXECUTED; what became of order(s) {order_ids} is '
                                f'not verified '
                                f'({_not_read(unread, "open_orders", "executions", "order_journal")}) '
                                f'— verify manually')))
            # EXECUTED without order_ids: nothing reliable to check.
        elif status == 'APPROVED':
            # An APPROVED proposal that never advanced to EXECUTED: the approve()
            # may have timed out with the order actually live. Match heuristically.
            key = (symbol, action)
            if open_by_key.get(key):
                report.findings.append(ReconciliationFinding(
                    kind='approved_order_working', severity='critical',
                    symbol=symbol, proposal_id=pid,
                    detail=(f'proposal still APPROVED but a matching {action} {symbol} order '
                            f'is WORKING at IB — the approve likely timed out with a live '
                            f'order; reconcile before re-approving')))
            elif fills_by_key.get(key):
                report.findings.append(ReconciliationFinding(
                    kind='approved_likely_filled', severity='critical',
                    symbol=symbol, proposal_id=pid,
                    detail=(f'proposal still APPROVED but a matching {action} {symbol} fill '
                            f'exists at IB — the order likely executed; do NOT re-approve')))
            elif orders_read and fills_read:
                report.findings.append(ReconciliationFinding(
                    kind='approved_no_broker_record', severity='warning',
                    symbol=symbol, proposal_id=pid,
                    detail=(f'proposal APPROVED but no matching IB order/fill found — the '
                            f'order may have failed; safe to re-evaluate')))
            else:
                # No matching order or fill was found where MMR could look. An
                # approve() that timed out leaves exactly this row, with its
                # order live: "safe to re-evaluate" here invites a second order.
                may_be = ('WORKING or FILLED' if not orders_read and not fills_read
                          else 'WORKING' if not orders_read else 'FILLED')
                report.findings.append(ReconciliationFinding(
                    kind='approved_unverified', severity='warning',
                    symbol=symbol, proposal_id=pid,
                    detail=(f'proposal APPROVED; whether a matching {action} {symbol} order exists '
                            f'at IB is not verified ({_not_read(unread, "open_orders", "executions")}) '
                            f'— its order may be {may_be}: do NOT re-approve or re-propose until '
                            f'reconcile has read the broker')))

    # Positions without a protective order.
    for pos in positions:
        qty = float(pos.get('position', 0) or 0)
        if qty == 0:
            continue
        report.checked_positions += 1
        con_id = pos.get('conId')
        symbol = pos.get('symbol', '') or ''
        exit_action = 'SELL' if qty > 0 else 'BUY'
        if not orders_read:
            # No protective order was found in a list that was not read. A
            # sleeve member stays at info: sixty names without stops by design
            # are not sixty warnings because one read failed.
            by_design = symbol in unprotected_by_design
            report.findings.append(ReconciliationFinding(
                kind='protection_unverified', severity='info' if by_design else 'warning',
                symbol=symbol,
                detail=(f'position {qty:g} {symbol}: whether a protective ({exit_action}) '
                        f'stop/limit order is working at IB is not verified '
                        f'({_not_read(unread, "open_orders")})'
                        + (' — it belongs to a rebalance sleeve, which holds without one by design'
                           if by_design else ''))))
            continue
        protective = [
            o for o in open_orders
            if o.get('conId') == con_id
            and _norm_action(o.get('action', '')) == exit_action
            and str(o.get('orderType', '')).upper() in _PROTECTIVE_TYPES
            # another account's order protects nothing here; one that states no account counts
            and (account is None or not o.get('account') or o.get('account') == account)
        ]
        if not protective:
            if symbol in unprotected_by_design:
                report.findings.append(ReconciliationFinding(
                    kind='unprotected_by_design', severity='info',
                    symbol=symbol,
                    detail=(f'position {qty:g} {symbol} has no protective order — '
                            f'expected: it belongs to a rebalance sleeve')))
            else:
                report.findings.append(ReconciliationFinding(
                    kind='unprotected_position', severity='warning',
                    symbol=symbol,
                    detail=(f'position {qty:g} {symbol} has no protective '
                            f'({exit_action}) stop/limit order at IB')))

    return report
