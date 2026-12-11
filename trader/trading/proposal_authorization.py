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
    which it asks. Its exception structure is unchanged - a comparison that
    could not be made is raised there, where it used to raise (see
    ``could_not_verify`` below). One place in that structure was wrong:
    ``allow_open`` is assigned from the match BEFORE the age is judged, so an
    exception while judging the age left the opening authorised (BUG-59a).
    Nothing here closes that; the handler does - its ``except`` arm withholds
    the authority, so a verification that did not finish authorises nothing
    (``tests/test_proposal_match_wiring.py``,
    ``tests/test_proposal_verification_faults.py``).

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

EACH FLAG IS ONE CONDITION OF THE INLINE MATCH, IN THE INLINE ORDER
    The inline code was one ``and`` chain: a condition was evaluated only if
    every earlier one held, and one that could not be evaluated - a contract
    that is not one, a quantity that is not a number, a value whose
    comparison raises - raised out of the chain and was answered "could not
    be verified: <what it raised>". ``compare`` evaluates every condition, in
    that order, each on its own: a flag is True where the inline condition
    was true, False where it was false OR could not be evaluated, whatever
    it raised. The eleven flags are all True exactly when the inline chain
    was, so the VERDICT is the same for every row and every request,
    readable or not.

    The refusal TEXT is the same too, in both directions. Where the chain
    RAISED - the request agreed in everything before the condition that
    cannot be evaluated - ``compare`` hands back what that condition raised
    (``could_not_verify``) and the handler raises it at the point the chain
    did: "could not be verified: <the exception>". A condition that cannot
    be evaluated AFTER an earlier difference was never reached inline: its
    flag is False, nothing is handed back, and the answer is "does not
    match". That is why the conditions below stand in the order they were
    written in the handler, and must stay in it.

    Two values to remember, because each made an earlier form of this module
    wrong. ``Decimal('sNaN')`` crosses the RPC wire, and comparing it with a
    number raises ``decimal.InvalidOperation`` - an ArithmeticError, neither
    a TypeError nor a ValueError - so "cannot be evaluated" means ANY
    exception. And a contract that LACKS one of its two venue fields does not
    name the venue with the other: the inline chain read both and refused.

    What raises out of these functions, as it did inline and at the same
    point: reading the row's metadata before any condition is evaluated, and
    ``size_approved`` on a row whose own quantity or amount is not a number.
    The handler answers both "could not be verified". (The row is a
    ``TradeProposal`` as the store returns one; its ``quantity`` and
    ``amount`` are read unconditionally, which the dataclass always has.)

NO ``deal.has`` / ``deal.pure`` HERE, ON PURPOSE
    ``deal.has()`` swaps ``sys.stdout``, ``sys.stderr`` and ``socket.socket``
    process-wide for the duration of each call and restores what it saved. Two
    threads inside contracted functions at once restore each other's stand-ins,
    and the process is left unable to open a socket. These functions run in
    ``trader_service``, which has worker threads. The postconditions below are
    the contract.
"""

import math

from typing import Any, Callable, Dict, NamedTuple, Optional, Tuple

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
    # What a condition raised when it could not be evaluated although every
    # condition before it held: the point at which the inline chain raised,
    # and what it raised. None when every condition could be evaluated, and
    # when an earlier one had already answered no.
    could_not_verify: Optional[Exception] = None


class BaseValue(NamedTuple):
    """The submitted quantity valued by the SERVER in account-base currency."""
    base: float
    evaluable: bool


_NOTHING_AGREES = Agreement(False, False, False, False, False, False, False, False, False,
                            False, False)


def _evaluate(condition: Callable[[], Any]) -> Tuple[bool, Optional[Exception]]:
    """``condition()`` as a yes or a no, and what it raised if it could not be evaluated.

    One that cannot be evaluated is a no, whatever it raises: a contract that
    is not one has no ``conId`` (AttributeError), a quantity that is not a
    number has no sign (TypeError), and ``Decimal('sNaN')`` compared with a
    number raises ``decimal.InvalidOperation`` (an ArithmeticError).
    """
    try:
        return bool(condition()), None
    except Exception as raised:
        return False, raised


def compare(proposal: Any, proposal_id: Any, contract: Any, action: Any, quantity: Any,
            execution_spec: Any, algo_name: Any, client_intent_id: Any) -> Comparison:
    """Hold the request against the stored proposal row (``None`` = no row).

    Each flag is one condition of the match as it stood inline in the RPC
    handler, in the handler's own words and in the handler's order, evaluated
    on its own. ``could_not_verify`` is what the inline chain raised, where
    it raised.
    """
    if not proposal:
        return Comparison(_NOTHING_AGREES, None, None, quantity)
    metadata = proposal.metadata
    expected_intent = str(metadata.get('client_intent_id') or f'proposal:{proposal_id}')
    # In the order of the inline chain, which is the order of Agreement's fields.
    conditions: Dict[str, Callable[[], Any]] = {
        'approved': lambda: proposal.status == 'APPROVED',
        'side': lambda: proposal.action == action,
        'symbol': lambda: proposal.symbol == contract.symbol,
        'sec_type': lambda: proposal.sec_type == contract.secType,
        'con_id': lambda: metadata.get('con_id', metadata.get('conId')) == contract.conId,
        'execution': lambda: proposal.execution.to_dict() == execution_spec,
        'currency': lambda: not proposal.currency or proposal.currency == contract.currency,
        'exchange': lambda: (not proposal.exchange
                             or proposal.exchange in {contract.exchange, contract.primaryExchange}),
        'owner': lambda: str(metadata.get('strategy') or 'proposal') == algo_name,
        'intent': lambda: client_intent_id == expected_intent,
        'quantity_valid': lambda: math.isfinite(quantity) and quantity > 0,
    }
    flags: Dict[str, bool] = {}
    could_not_verify: Optional[Exception] = None
    for name, condition in conditions.items():
        holds, raised = _evaluate(condition)
        if raised is not None and all(flags.values()):
            could_not_verify = raised           # every condition before this one held
        flags[name] = holds
    return Comparison(Agreement(**flags), proposal.quantity, proposal.amount, quantity,
                      could_not_verify)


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


# Every postcondition below is wrapped in bool(): deal reads a validator that
# returns a str as a FAILURE carrying that text, and an unwrapped ``a or b``
# returns its operand. A valuation whose ``evaluable`` is the text 'yes' is a
# yes to the code (as it was inline), and must be one to its contract.
@deal.ensure(
    lambda _: bool(not _.result or _.approved_quantity is not None or _.approved_amount is not None),
    message='a proposal with neither a quantity nor an amount approved a size')
@deal.ensure(
    lambda _: bool(not _.result or _.approved_quantity is None
                   or float(_.approved_quantity) == _.quantity),
    message='a quantity other than the approved one was accepted')
@deal.ensure(
    lambda _: bool(not _.result or _.approved_quantity is not None
                   or (_.base_value is not None and _.base_value.evaluable)),
    message='an amount-sized proposal approved a quantity the server could not value')
@deal.ensure(
    lambda _: bool(not _.result or _.approved_quantity is not None
                   or (_.approved_amount is not None and _.base_value is not None
                       and math.isfinite(_.approved_amount)
                       and _.base_value.base <= _.approved_amount * (1.0 + BUDGET_MATCH_TOLERANCE))),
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
    lambda _: bool(not _.result or not _.expired),
    message='an opening was authorised by a proposal older than its time to live')
@deal.ensure(
    lambda _: bool(not _.result or _.agreement.approved),
    message='an opening was authorised by a proposal that is missing or not APPROVED')
@deal.ensure(
    lambda _: bool(not _.result or _.agreement.side),
    message='an opening was authorised by a proposal for the other side')
@deal.ensure(
    lambda _: bool(not _.result or (_.agreement.symbol and _.agreement.sec_type
                                    and _.agreement.con_id)),
    message='an opening was authorised by a proposal for another instrument')
@deal.ensure(
    lambda _: bool(not _.result or (_.agreement.currency and _.agreement.exchange)),
    message='an opening was authorised by a proposal that names another currency or venue')
@deal.ensure(
    lambda _: bool(not _.result or _.agreement.execution),
    message='an opening was authorised by a proposal with another execution spec')
@deal.ensure(
    lambda _: bool(not _.result or (_.agreement.owner and _.agreement.intent)),
    message='an opening was authorised by a proposal of another owner, or under another idempotency key')
@deal.ensure(
    lambda _: bool(not _.result or _.agreement.quantity_valid),
    message='an opening was authorised for a quantity that is not a finite positive number')
@deal.ensure(
    lambda _: bool(not _.result or _.sized),
    message='an opening was authorised for a size the proposal does not approve')
@deal.ensure(
    lambda _: bool(_.result or _.expired or not all(_.agreement) or not _.sized),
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
