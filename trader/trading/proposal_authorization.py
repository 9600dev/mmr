"""Pure approved-proposal match: does THIS stored proposal authorise THIS order?

With ``require_proposal_approval`` on, an order that opens exposure is placed
only if an APPROVED, unexpired proposal describes exactly that order. The rule
used to be eleven conjuncts written inline in
``TraderServiceApi.place_expressive_order``, in a module no type scope,
contract or mutation run looks at, and tests pinned four of them: the
quantity, the amount budget, the age and "no proposal id". Every other
conjunct could be replaced by ``True`` - and the whole match by
``bool(proposal)`` - with the suite green. A match that loose turns one
approval into a licence for another instrument, the other side, another owner
or a second order.

THREE STEPS, AND WHY THEY ARE SEPARATE
    ``compare`` holds the request against the stored row and answers, field by
    field, where they agree. It reads objects and compares text, which
    CrossHair cannot explore (it realises strings character by character and
    never reaches ``'APPROVED'``), so it is verified by generated
    perturbations, examples and mutation testing.

    ``size_approved`` is the arithmetic: the submitted quantity is the approved
    one, or its value at the server's price fits the approved budget. It is
    asked (``sized_as_approved``) only about a request that agrees in
    everything else, as the inline code asked it.

    ``proposal_authorizes`` is the DECISION over those answers and the age
    verdict. The last two take only booleans and numbers and carry the
    ``deal`` contracts, so CrossHair explores every path of them instead of
    sampling: opening is authorised only if every field agrees, the size is
    approved and the proposal has not expired - and whenever all of that
    holds, it is.

WHAT THE HANDLER KEEPS
    Reading the row, valuing an amount-sized order at the server's own price
    (I/O), the age rule (``proposal_expiry.is_expired``) and the order in
    which it asks. Its exception structure is unchanged, including the one
    place where it is wrong: ``allow_open`` is assigned from the match BEFORE
    the age is judged, so an exception while judging the age leaves the
    opening authorised (BUG-59a, a strict xfail in
    ``tests/test_proposal_match_wiring.py``). Nothing here closes that.

WHAT IS COMPARED
    1.  the row exists and its status is APPROVED
    2.  side
    3.  symbol text                      (BUG-56: exact text, not identity)
    4.  security type
    5.  conId recorded when the proposal was written
    6.  the complete execution spec
    7.  currency, when the proposal names one
    8.  exchange, when the proposal names one: the route or the listing venue
    9.  owner (the strategy the proposal belongs to, else ``proposal``)
    10. the idempotency key the approval is spent under
    11. a finite, positive quantity
    then the size: the approved quantity exactly, or - for a proposal sized by
    an amount - a value at the server's own price within the budget; a
    proposal with neither authorises nothing.

    The inline code evaluated these lazily, so a malformed request raised only
    if every earlier conjunct held, and was otherwise simply refused.
    ``compare`` evaluates all of them, so each one answers "no" where the
    inline code would have raised: a comparison that cannot be made is not an
    agreement. The verdict is the same for every request; the refusal TEXT of
    a malformed one that also matched everything before the malformed field
    changes from "could not be verified" to "does not match".

NO ``deal.has`` / ``deal.pure`` HERE, ON PURPOSE
    ``deal.has()`` swaps ``sys.stdout``, ``sys.stderr`` and ``socket.socket``
    process-wide for the duration of each call and restores what it saved. Two
    threads inside contracted functions at once restore each other's stand-ins,
    and the process is left unable to open a socket. These functions run in
    ``trader_service``, which has worker threads. The postconditions below are
    the contract.
"""

import math

from typing import Any, NamedTuple, Optional

import deal


# Slack for the amount-budget match on an approved proposal. sdk.approve sizes
# whole shares of ``amount`` at its own last-trade snapshot; the server values
# the same quantity at ITS snapshot seconds later. The two differ by intra-
# spread movement, never by a whole share for any budget worth approving, so
# one percent admits that drift while a quantity inflated past what the budget
# buys still fails the match. The approver notional tier is unaffected: it
# keeps its marketable, zero-tolerance valuation.
BUDGET_MATCH_TOLERANCE = 0.01


class Agreement(NamedTuple):
    """Where a request and a stored proposal agree.

    Every flag True means the request is the APPROVED proposal's order in
    everything but its size.
    """
    approved: bool          # a row exists and its status is APPROVED
    side: bool
    symbol: bool
    sec_type: bool
    con_id: bool
    execution: bool
    currency: bool          # the proposal names no currency, or the contract's
    exchange: bool          # the proposal names no exchange, or the route / the listing venue
    owner: bool
    intent: bool
    quantity_valid: bool    # the submitted quantity is a finite positive number


class Comparison(NamedTuple):
    """A request held against a stored proposal: the agreement, and the sizes."""
    agreement: Agreement
    approved_quantity: Optional[float]
    approved_amount: Optional[float]    # an account-base budget
    quantity: Any                       # as submitted


class BaseValue(NamedTuple):
    """The submitted quantity valued by the SERVER in account-base currency."""
    base: float
    evaluable: bool


class _Absent:
    """Value of an attribute the request's contract does not have: equal to nothing."""

    __slots__ = ()


_ABSENT: Any = _Absent()

_NOTHING_AGREES = Agreement(False, False, False, False, False, False, False, False, False,
                            False, False)


def _same(left: Any, right: Any) -> bool:
    """``left == right``; a comparison that cannot be made is not an agreement."""
    try:
        return bool(left == right)
    except (TypeError, ValueError):
        return False


def _names(venue: Any, route: Any, listing: Any) -> bool:
    """``venue`` is the contract's route or its listing exchange."""
    try:
        return venue in {route, listing}
    except TypeError:       # an unhashable route names no venue
        return False


def _finite_positive(quantity: Any) -> bool:
    try:
        return bool(math.isfinite(quantity) and quantity > 0)
    except (TypeError, ValueError, OverflowError):
        return False


def compare(proposal: Any, proposal_id: Any, contract: Any, action: Any, quantity: Any,
            execution_spec: Any, algo_name: Any, client_intent_id: Any) -> Comparison:
    """Hold the request against the stored proposal row (``None`` = no row)."""
    if not proposal:
        return Comparison(_NOTHING_AGREES, None, None, quantity)
    metadata = proposal.metadata
    expected_intent = str(metadata.get('client_intent_id') or f'proposal:{proposal_id}')
    agreement = Agreement(
        approved=_same(proposal.status, 'APPROVED'),
        side=_same(proposal.action, action),
        symbol=_same(proposal.symbol, getattr(contract, 'symbol', _ABSENT)),
        sec_type=_same(proposal.sec_type, getattr(contract, 'secType', _ABSENT)),
        con_id=_same(metadata.get('con_id', metadata.get('conId')),
                     getattr(contract, 'conId', _ABSENT)),
        execution=_same(proposal.execution.to_dict(), execution_spec),
        currency=(not proposal.currency
                  or _same(proposal.currency, getattr(contract, 'currency', _ABSENT))),
        exchange=(not proposal.exchange
                  or _names(proposal.exchange, getattr(contract, 'exchange', _ABSENT),
                            getattr(contract, 'primaryExchange', _ABSENT))),
        owner=_same(str(metadata.get('strategy') or 'proposal'), algo_name),
        intent=_same(client_intent_id, expected_intent),
        quantity_valid=_finite_positive(quantity),
    )
    return Comparison(agreement, proposal.quantity, proposal.amount, quantity)


def identity_agrees(agreement: Agreement) -> bool:
    """The request is the APPROVED proposal's order in everything but its size."""
    return (agreement.approved and agreement.side and agreement.symbol and agreement.sec_type
            and agreement.con_id and agreement.execution and agreement.currency
            and agreement.exchange and agreement.owner and agreement.intent
            and agreement.quantity_valid)


def budget_valuation_needed(compared: Comparison) -> bool:
    """The size cannot be judged without the server's valuation of the order.

    True only when everything but the size agrees and the proposal is sized by
    an amount: the one case in which the handler asks the broker for a price.
    """
    return (identity_agrees(compared.agreement) and compared.approved_quantity is None
            and compared.approved_amount is not None)


@deal.ensure(
    lambda _: not _.result or _.approved_quantity is not None or _.approved_amount is not None,
    message='a proposal with neither a quantity nor an amount approved a size')
@deal.ensure(
    lambda _: not _.result or _.approved_quantity is None
    or float(_.approved_quantity) == _.quantity,
    message='a quantity other than the approved one was accepted')
@deal.ensure(
    lambda _: not _.result or _.approved_quantity is not None
    or (_.base_value is not None and _.base_value.evaluable),
    message='an amount-sized proposal approved a quantity the server could not value')
@deal.ensure(
    lambda _: not _.result or _.approved_quantity is not None
    or (_.approved_amount is not None and _.base_value is not None
        and math.isfinite(_.approved_amount)
        and _.base_value.base <= _.approved_amount * (1.0 + BUDGET_MATCH_TOLERANCE)),
    message='a quantity worth more than the approved amount (plus tolerance) was accepted')
@deal.ensure(
    lambda _: bool(_.result) or not (
        float(_.approved_quantity) == _.quantity if _.approved_quantity is not None
        else (_.approved_amount is not None and _.base_value is not None
              and _.base_value.evaluable and math.isfinite(_.approved_amount)
              and _.base_value.base <= _.approved_amount * (1.0 + BUDGET_MATCH_TOLERANCE))),
    message='the approved size was refused')
def size_approved(approved_quantity: Optional[float], approved_amount: Optional[float],
                  quantity: float, base_value: Optional[BaseValue]) -> bool:
    """The submitted ``quantity`` is the size the proposal approves.

    A proposal with a quantity approves exactly that quantity. One sized by an
    amount (an account-base budget) approves a quantity whose value at the
    SERVER's price - ``base_value``, read only in this case - is within the
    budget plus ``BUDGET_MATCH_TOLERANCE``; without a valuation it approves
    nothing. A proposal with neither approves nothing.
    """
    if approved_quantity is not None:
        return float(approved_quantity) == quantity
    if approved_amount is not None:
        # sdk.approve sized the quantity as whole shares of amount at ITS
        # last-trade snapshot; the handler re-derives that figure at the same
        # anchor (last first, no client limit pushing it up) and the tolerance
        # allows for the price moving between the two independent snapshots.
        if base_value is None:
            return False
        return (base_value.evaluable and math.isfinite(approved_amount)
                and base_value.base <= approved_amount * (1.0 + BUDGET_MATCH_TOLERANCE))
    return False


def sized_as_approved(compared: Comparison, base_value: Optional[BaseValue]) -> bool:
    """The request is for the size the proposal approves.

    Judged only for a request that agrees in everything else: the size of
    some other order is not the approved size, whatever it is (and a quantity
    that is not a number is never compared with one).
    """
    return identity_agrees(compared.agreement) and size_approved(
        compared.approved_quantity, compared.approved_amount, compared.quantity, base_value)


@deal.ensure(
    lambda _: not _.result or not _.expired,
    message='an opening was authorised by a proposal older than its time to live')
@deal.ensure(
    lambda _: not _.result or _.agreement.approved,
    message='an opening was authorised by a proposal that is missing or not APPROVED')
@deal.ensure(
    lambda _: not _.result or _.agreement.side,
    message='an opening was authorised by a proposal for the other side')
@deal.ensure(
    lambda _: not _.result or (_.agreement.symbol and _.agreement.sec_type
                               and _.agreement.con_id),
    message='an opening was authorised by a proposal for another instrument')
@deal.ensure(
    lambda _: not _.result or (_.agreement.currency and _.agreement.exchange),
    message='an opening was authorised by a proposal that names another currency or venue')
@deal.ensure(
    lambda _: not _.result or _.agreement.execution,
    message='an opening was authorised by a proposal with another execution spec')
@deal.ensure(
    lambda _: not _.result or (_.agreement.owner and _.agreement.intent),
    message='an opening was authorised by a proposal of another owner, or under another idempotency key')
@deal.ensure(
    lambda _: not _.result or _.agreement.quantity_valid,
    message='an opening was authorised for a quantity that is not a finite positive number')
@deal.ensure(
    lambda _: not _.result or _.sized,
    message='an opening was authorised for a size the proposal does not approve')
@deal.ensure(
    lambda _: bool(_.result) or _.expired or not all(_.agreement) or not _.sized,
    message='the exact order of an APPROVED, unexpired proposal was refused')
def proposal_authorizes(agreement: Agreement, sized: bool, expired: bool) -> bool:
    """The stored proposal authorises this request to OPEN exposure.

    ``agreement`` is where the request and the row agree (``compare``),
    ``sized`` whether the submitted quantity is the approved size
    (``sized_as_approved``) and ``expired`` the age verdict
    (``proposal_expiry.is_expired``): a proposal's prices and sizing describe
    the moment it was written, so past its time to live it may not open, and
    one that cannot be dated never does.
    """
    return identity_agrees(agreement) and sized and not expired
