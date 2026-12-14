"""The risk gate's limits and its decision, pure — extracted so they can be verified.

``RiskGate.evaluate`` (risk_gate.py) decides whether an exposure-increasing
order may be placed. The decision used to be written inside that method,
between an event-store query and a clock read, in a module that imports the
logging setup, DuckDB and the messaging layer. Nothing could check it but
examples: no contract (a contract needs a pure function to hang on), and no
symbolic execution (CrossHair cannot even import risk_gate.py — its import
chain opens log files and loads compiled extensions).

WHAT IS HERE
    * ``GateLimits`` — the limit fields. ``risk_gate.RiskLimits`` is this
      record plus the YAML loader.
    * ``coerce_limit`` — the one door a limit comes through, from YAML and from
      the ``set_risk_limits`` RPC.
    * ``gate_decision(limits, inputs)`` — the decision, as a function of plain
      values. ``RiskGate.evaluate`` gathers the inputs (the account figures its
      caller hands it, the event-store counts it reads itself) and calls this.
    * the five checks the decision is made of, in order — ``open_orders_check``,
      ``daily_loss_check``, ``concentration_check``, ``order_rate_check``,
      ``turnover_check`` — and beside each the FACT it checks
      (``open_orders_hold`` ... ``turnover_holds``).
    * a sixth, off unless its limit is set: ``account_order_rate_check`` (and
      ``account_order_rate_holds``), the account-wide ceiling on opening orders
      per hour. It runs after ``order_rate_check`` and, like the turnover caps
      when they are off, records nothing while ``max_opening_orders_per_hour``
      is 0.

    This module imports nothing that does I/O, so the functions here are
    ``deal``-contracted, CrossHair targets (scripts/crosshair_check.py) and in
    the mutation scope. Everything that reads the world stays in risk_gate.py.

WHAT THE CONTRACTS SAY
    ``coerce_limit``: a limit that got through is finite, not negative, at
    most 1 when it is a fraction of the account, and has its field's type.
    Each check: it refuses exactly when its fact does not hold, and a refusal
    — nothing else — carries a reason.
    ``gate_decision``: an approval implies every limit the order was subject
    to held, on inputs that were read and are finite (``approval_is_justified``:
    the five facts together); the verdict agrees with its own tri-state
    record; a refusal says why; and an order history that was asked for and
    could not be read (``HISTORY_UNREADABLE``) never approves - the check that
    needed it answers ``unevaluable:order-history``.

    The checks are contracted one by one because a symbolic search has a
    budget: over the whole decision it is spent before the third check is
    reached. Over one check it is not.
"""

import math
from dataclasses import dataclass, field, fields
from typing import Dict, Optional, Tuple, Union

import deal

from trader.trading.gate_evidence import disqualifies


@dataclass
class GateLimits:
    max_position_size_pct: float = 0.10
    max_daily_loss: float = 1000.0
    max_open_orders: int = 15
    max_signals_per_hour: int = 20
    max_leverage: float = 1.0        # 1.0 = cash only, 2.0 = 2x margin allowed
    min_margin_cushion: float = 0.10  # minimum Cushion (excess liq / net liq)
    # Cumulative OPENING notional per trading day. 0.0 = OFF (the default, so
    # deploying this is byte-identical until an operator opts in).
    #
    # Every other limit here is per-order: size, leverage, loss, open-order
    # count. None of them bound cumulative activity, so open/close/open/close
    # churns indefinitely with each individual order passing every check.
    # max_signals_per_hour is the closest existing control and counts ORDERS,
    # not value — 20/hour is nothing at $500 each and $1M at $50k each.
    #
    # These cap the OPENING side only, which is what lets the cap exist at all:
    # exits must never be refusable, and you cannot churn without opening, so
    # bounding opens bounds the loop while leaving every close untouchable.
    max_daily_open_notional: float = 0.0              # whole account
    max_daily_open_notional_per_strategy: float = 0.0  # one runaway strategy
    # Opening orders per hour for the WHOLE ACCOUNT, whatever owner label they
    # carry. 0 = OFF (the default: the decision and its record are then what
    # they were before the limit existed).
    #
    # max_signals_per_hour counts per owner label, so a caller that labels
    # each order differently is never limited by it (BUG-26: four opens under
    # each of two labels were all accepted with max_signals_per_hour = 2).
    # This bounds the same count - the last hour's ORDER_SUBMITTED rows without
    # the exit_class stamp - with no owner filter. Openings only, like every
    # limit here: an exit is neither counted nor asked. The per-label limit is
    # unchanged and both apply.
    max_opening_orders_per_hour: int = 0


# The contracts state what a limit that got through looks like. They are what
# lets ``gate_decision`` compare against a limit without re-checking it: every
# limit that reaches the gate from YAML or from the set_risk_limits RPC came
# through here.
#
# No @deal.has() / @deal.pure on anything in this module, deliberately: at
# runtime those swap sys.stdout, sys.stderr and socket.socket process-wide for
# the duration of the call, and these functions run in a multi-threaded service.
@deal.raises(ValueError, TypeError, OverflowError)
@deal.ensure(
    lambda _: type(_.result) is type(getattr(GateLimits, _.key)),
    message='a coerced limit must have the type of its field')
@deal.ensure(
    lambda _: math.isfinite(_.result) and _.result >= 0,
    message='a limit must be finite and not negative: a NaN limit switches its check off')
@deal.ensure(
    lambda _: _.key not in _FRACTION_LIMITS or _.result <= 1,
    message='a limit that is a fraction of the account must not exceed 1')
@deal.ensure(
    lambda _: _.result == float(_.value),
    message='coercion may change the type of a limit, never its value')
def coerce_limit(key: str, value: Union[int, float, str]) -> Union[int, float]:
    """``value`` as the type of ``RiskLimits.<key>``, refusing nonsense.

    Raises ``ValueError`` for an unknown key, a non-finite value, a negative
    one, or a fraction outside its range. NaN is the dangerous case: it
    converts cleanly to float and every comparison against it is False, so
    ``max_daily_loss: .nan`` (or ``mmr risk --max-daily-loss nan``) silently
    switched the daily-loss, concentration, leverage and cushion checks OFF —
    each "is the limit breached?" answered no. One coercion for YAML and for
    the live ``set_risk_limits`` RPC, so the two cannot disagree.
    """
    defaults = {f.name: f.default for f in fields(GateLimits)}
    if key not in defaults:
        raise ValueError(f'unknown risk limit {key!r}; known: {sorted(defaults)}')
    if isinstance(value, bool):
        raise ValueError(f'{key} must be a number, got {value!r}')
    number = float(value)
    if not math.isfinite(number):
        raise ValueError(f'{key} must be finite, got {value!r}')
    if number < 0:
        raise ValueError(f'{key} must not be negative, got {value!r}')
    if key in _FRACTION_LIMITS and number > 1:
        raise ValueError(
            f'{key} is a fraction of the account (0.1 = 10%), got {value!r}')
    if isinstance(defaults[key], int):
        if number != int(number):
            raise ValueError(f'{key} must be a whole number, got {value!r}')
        return int(number)
    return number


# Limits expressed as a fraction of net liquidation.
_FRACTION_LIMITS = frozenset({'max_position_size_pct', 'min_margin_cushion'})


@dataclass
class RiskGateResult:
    approved: bool
    reason: str = ''
    # check name -> 'pass' | 'fail' | 'skipped:<why>' | 'unevaluable:<what>'
    #
    # The last two are NOT the same thing, and collapsing them was a spec
    # defect. 'skipped:' means the check does not APPLY to this order (a forex
    # conversion is not position concentration; a turnover cap that is switched
    # off). 'unevaluable:' means the check applies and its input could not be
    # READ, which is always a refusal and never appears on an approved order.
    #
    # Naming the category rather than enumerating instances is what lets the
    # spec state the rule once. The previous vocabulary forced the invariant to
    # list allowed 'skipped:' strings by name, so every new benign skip broke
    # it, and one benign skip ('skipped:forex-cash') silently contradicted it.
    checks: Dict[str, str] = field(default_factory=dict)


@dataclass(frozen=True)
class TurnoverHistory:
    """Today's opening notional as the event store shows it, for one source.

    What ``RiskGate._daily_open_notional`` computes, with the per-strategy map
    already narrowed to the source of the order being judged. Its fourth
    figure, the count of submissions from before notionals were recorded, is
    not here because it changes nothing in the decision: the day proceeds on
    the lower bound, and ``RiskGate.evaluate`` says so when it reads it.
    """
    source_name: str        # whose order is being judged
    spent: float            # every opening submission today, account base currency
    spent_by_source: float  # the part stamped ``source_name``
    unvaluable: int         # submissions THIS build placed and could not value


@dataclass(frozen=True)
class UnreadableHistory:
    """The event store's record of submissions was ASKED FOR and could not be
    read: the read failed, or was not back within its deadline (another
    process holds the trading database).

    A value of its own, and not ``None``: ``None`` is "not asked yet", which
    is how ``RiskGate`` learns that the decision wants a read; this is the
    answer to having asked. Neither approves. The gate knows no more than the
    caller whether the order would breach the order rate or a turnover cap, so
    the check that needed the history is ``unevaluable:order-history`` - for
    this order. Nothing is kept: the next order asks again.
    """


#: The one value of it. Told apart by type (``history_is_unreadable``), so a
#: copy that crossed a thread is the same answer.
HISTORY_UNREADABLE = UnreadableHistory()

#: The record of a check whose history was asked for and could not be read.
ORDER_HISTORY_UNREADABLE = 'unevaluable:order-history'


def history_is_unreadable(history: Union[int, TurnoverHistory, UnreadableHistory, None]) -> bool:
    """Whether ``history`` is the answer "asked for, and could not be read"."""
    return isinstance(history, UnreadableHistory)


@dataclass(frozen=True)
class GateInputs:
    """Everything one gate evaluation compares, as plain values.

    No field but the last has a default: a call site that forgets one fails
    to construct this rather than getting an approving default for it. The
    last, ``recent_account_order_count``, defaults to ``None`` = NOT READ,
    which approves nothing: it is asked for only while the account ceiling
    (``max_opening_orders_per_hour``) is on, and refuses then.

    The last three come from the event store and may be ``None`` = NOT READ.
    ``RiskGate.evaluate`` reads them only when the decision asks (the store is
    never touched for an order an account input already refuses), so "not read
    yet" is a state this record has to be able to say. ``gate_decision`` never
    approves on it. Nor on ``HISTORY_UNREADABLE``: asked for, and the store
    could not be read (owner decision 16a).
    """
    open_order_count: int
    daily_pnl: float
    daily_pnl_evaluable: bool
    portfolio_value: float
    portfolio_value_evaluable: bool
    position_value: float
    position_value_evaluable: bool
    sec_type: str
    aggregate_position_value: Optional[float]
    # Opening ORDER_SUBMITTED events of this order's source in the last hour.
    recent_order_count: Union[int, UnreadableHistory, None]
    # Read only when a turnover cap is on and the order is not forex.
    turnover: Union[TurnoverHistory, UnreadableHistory, None]
    # Opening ORDER_SUBMITTED events of ANY source in the last hour: the same
    # read as ``recent_order_count``, without the owner filter. Judged only
    # while ``max_opening_orders_per_hour`` is on.
    recent_account_order_count: Union[int, UnreadableHistory, None] = None


def is_forex(sec_type: str) -> bool:
    """A CASH order is a currency conversion: exempt from concentration and
    from the turnover caps (a documented known gap, not a judgement)."""
    return str(sec_type).upper() == 'CASH'


def turnover_caps(limits: GateLimits) -> Tuple[float, float]:
    """``(account cap, per-strategy cap)``; a cap that is not positive is off."""
    return (float(limits.max_daily_open_notional or 0.0),
            float(limits.max_daily_open_notional_per_strategy or 0.0))


# --------------------------------------------------------------------------
# The limits, as FACTS about the inputs.
#
# One per check: whether an opening order with these inputs is within that
# limit, on inputs that were read and are finite. They are what the contracts
# below are written in. A check is a sequence of refusals with reasons and
# records; a fact is one boolean about the inputs. Stating the rule twice, in
# two shapes, is what lets the two disagree and a contract catch it.
#
# Each limit is stated as the NEGATION of its breach (``not count >= cap``, not
# ``count < cap``). For numbers the two say the same thing. They differ for
# NaN, where every comparison is False: a NaN *limit* breaches nothing today —
# which is why ``coerce_limit`` refuses to produce one — and a fact says what
# the decision does for the limits it is given, not what one would wish for
# limits it should never see. The same goes for "the turnover caps are on": it
# is the negation of "both are off" (``<= 0``), so a NaN cap is on.
# --------------------------------------------------------------------------

def open_orders_hold(limits: GateLimits, inputs: GateInputs) -> bool:
    """Working orders below the cap."""
    return not inputs.open_order_count >= limits.max_open_orders


def daily_loss_holds(limits: GateLimits, inputs: GateInputs) -> bool:
    """The day's loss within the limit, on a daily PnL that was read and is a
    number."""
    if not inputs.daily_pnl_evaluable or not math.isfinite(inputs.daily_pnl):
        return False
    return not inputs.daily_pnl < -limits.max_daily_loss


def concentration_holds(limits: GateLimits, inputs: GateInputs) -> bool:
    """Concentration within the cap, on a NetLiquidation and an order value
    that were read and are numbers — or nothing to bound: a forex order, or an
    order worth nothing (which concentrates nothing)."""
    if is_forex(inputs.sec_type):
        return True
    if not inputs.portfolio_value_evaluable or not math.isfinite(inputs.portfolio_value):
        return False
    if not inputs.position_value_evaluable or not math.isfinite(inputs.position_value):
        return False
    if inputs.position_value > 0:
        if inputs.portfolio_value <= 0:
            return False
        exposure = (inputs.position_value if inputs.aggregate_position_value is None
                    else inputs.aggregate_position_value)
        if not math.isfinite(exposure) or exposure < 0:
            return False
        if exposure / inputs.portfolio_value > limits.max_position_size_pct:
            return False
    return True


def order_rate_holds(limits: GateLimits, inputs: GateInputs) -> bool:
    """Opening orders in the last hour below the limit, on a count that was
    read."""
    count = inputs.recent_order_count
    if count is None or isinstance(count, UnreadableHistory):
        return False
    return not count >= limits.max_signals_per_hour


def account_order_rate_holds(limits: GateLimits, inputs: GateInputs) -> bool:
    """Opening orders in the last hour, by ANY owner, below the account's
    ceiling, on a count that was read - or no ceiling to hold: it is off
    (``max_opening_orders_per_hour`` not above zero)."""
    if limits.max_opening_orders_per_hour <= 0:
        return True
    count = inputs.recent_account_order_count
    if count is None or isinstance(count, UnreadableHistory):
        return False
    return not count >= limits.max_opening_orders_per_hour


def turnover_holds(limits: GateLimits, inputs: GateInputs) -> bool:
    """The day's opening notional within each cap that is on, counting this
    order, on a history that was read and holds nothing unvalued — or no cap to
    hold: both are off, or the order is forex."""
    account_cap, strategy_cap = turnover_caps(limits)
    if (account_cap <= 0 and strategy_cap <= 0) or is_forex(inputs.sec_type):
        return True
    turnover = inputs.turnover
    if turnover is None or isinstance(turnover, UnreadableHistory) or turnover.unvaluable:
        return False
    this_order = inputs.position_value if inputs.position_value > 0 else 0.0
    if strategy_cap > 0 and turnover.spent_by_source + this_order > strategy_cap:
        return False
    if account_cap > 0 and turnover.spent + this_order > account_cap:
        return False
    return True


def history_was_read(limits: GateLimits, inputs: GateInputs) -> bool:
    """Whether every order history this order is judged on was READ: the
    hour's submissions always (the account's count of them as well while the
    account ceiling is on), the day's turnover when a cap is on and the
    order is not forex. Not asked yet (``None``) is not read; asked for and
    unreadable (``HISTORY_UNREADABLE``) is not read."""
    count = inputs.recent_order_count
    if count is None or isinstance(count, UnreadableHistory):
        return False
    if not limits.max_opening_orders_per_hour <= 0:
        account_count = inputs.recent_account_order_count
        if account_count is None or isinstance(account_count, UnreadableHistory):
            return False
    account_cap, strategy_cap = turnover_caps(limits)
    if (account_cap <= 0 and strategy_cap <= 0) or is_forex(inputs.sec_type):
        return True
    turnover = inputs.turnover
    return not (turnover is None or isinstance(turnover, UnreadableHistory))


def approval_is_justified(limits: GateLimits, inputs: GateInputs) -> bool:
    """Whether an open with these inputs breaches nothing: every limit it is
    subject to holds, on inputs that were read and are finite.

    This is the postcondition of ``gate_decision``: the facts above, all of
    them (the account's order ceiling holds by being off unless it is set).
    Each is also the contract of its own check, where it is checked
    symbolically on its own.
    """
    return (open_orders_hold(limits, inputs)
            and daily_loss_holds(limits, inputs)
            and concentration_holds(limits, inputs)
            and order_rate_holds(limits, inputs)
            and account_order_rate_holds(limits, inputs)
            and turnover_holds(limits, inputs))


def check_refuses(record: str) -> bool:
    """One check's record refuses when the check failed or its input could not
    be read. 'pass', 'skipped:<why>' and no record at all do not.

    This is ``gate_evidence.disqualifies`` — the reading of the last check
    before the send, and the one the owner's specification pins: the state is
    the text before the FIRST colon, compared exactly, and ``fail`` and
    ``unevaluable`` refuse. It is called, not written again. Written twice
    (here: exactly 'fail', or a text that starts with 'unevaluable:') the two
    disagreed on ``fail:<detail>`` and on a bare ``unevaluable``: the gate did
    not call them refusing and the placement chokepoint did (BUG-407). No
    check writes either text, so every record written today reads as it did.
    """
    return disqualifies(record)


def record_refuses(checks: Dict[str, str]) -> bool:
    """A tri-state record refuses when a check failed or could not be read."""
    return any(check_refuses(value) for value in checks.values())


# --------------------------------------------------------------------------
# The five checks, in the order the decision applies them.
#
# Each takes the limits and the inputs and returns ``(record, reason)``: its
# tri-state record ('pass' | 'fail' | 'skipped:<why>' | 'unevaluable:<what>')
# and, when it refuses, why. The reason is empty exactly when the check lets
# the order through. ``gate_decision`` is the first refusal among them.
#
# They are functions of their own so that each can be checked on its own: a
# symbolic search for an input on which the whole decision approves wrongly
# spends its budget on the first two checks and never reaches the last three.
#
# Every check carries the same two contracts:
#   EXACT   it refuses exactly when its fact does not hold — never an order
#           the limit allows, never an approval the limit forbids, and never
#           on an input that was not read or is not a number;
#   SAYS SO a refusal carries a reason and nothing else does, which is what
#           ``gate_decision`` stops on.
# --------------------------------------------------------------------------

@deal.ensure(
    lambda _: check_refuses(_.result[0]) is not open_orders_hold(_.limits, _.inputs),
    message='the open-order check must refuse exactly when the cap is reached')
@deal.ensure(
    lambda _: bool(_.result[1]) is check_refuses(_.result[0]),
    message='a check that refuses must say why, and one that does not must give no reason')
def open_orders_check(limits: GateLimits, inputs: GateInputs) -> Tuple[str, str]:
    """Working orders below the cap."""
    if inputs.open_order_count >= limits.max_open_orders:
        return ('fail',
                f'max open orders exceeded: {inputs.open_order_count} >= {limits.max_open_orders}')
    return ('pass', '')


@deal.ensure(
    lambda _: check_refuses(_.result[0]) is not daily_loss_holds(_.limits, _.inputs),
    message='the daily-loss check must refuse exactly when the loss is past the limit or the daily PnL was not read')
@deal.ensure(
    lambda _: bool(_.result[1]) is check_refuses(_.result[0]),
    message='a check that refuses must say why, and one that does not must give no reason')
def daily_loss_check(limits: GateLimits, inputs: GateInputs) -> Tuple[str, str]:
    """The day's loss within the limit — an unreadable daily PnL is NOT a pass."""
    if not inputs.daily_pnl_evaluable or not math.isfinite(inputs.daily_pnl):
        return ('unevaluable:daily-pnl',
                'daily PnL could not be read — refusing to open new exposure '
                'without the daily-loss check (fail-closed)')
    if inputs.daily_pnl < -limits.max_daily_loss:
        return ('fail',
                f'daily loss limit exceeded: {inputs.daily_pnl} < -{limits.max_daily_loss}')
    return ('pass', '')


@deal.ensure(
    lambda _: check_refuses(_.result[0]) is not concentration_holds(_.limits, _.inputs),
    message='the concentration check must refuse exactly when the cap is breached or a figure was not read')
@deal.ensure(
    lambda _: bool(_.result[1]) is check_refuses(_.result[0]),
    message='a check that refuses must say why, and one that does not must give no reason')
def concentration_check(limits: GateLimits, inputs: GateInputs) -> Tuple[str, str]:
    """Position concentration within the cap.

    A forex order (sec_type CASH) is a currency conversion, not position
    concentration — a EUR buy larger than the whole account is not a
    more-than-NetLiq stock position. Exempt CASH entirely; everything else
    keeps the concentration cap.
    """
    position_value = inputs.position_value
    portfolio_value = inputs.portfolio_value
    if is_forex(inputs.sec_type):
        return ('skipped:forex-cash', '')
    elif not inputs.portfolio_value_evaluable or not math.isfinite(portfolio_value):
        return ('unevaluable:portfolio-value',
                'portfolio value (NetLiquidation) could not be read — refusing to '
                'open new exposure without the concentration check (fail-closed)')
    elif not inputs.position_value_evaluable or not math.isfinite(position_value):
        return ('unevaluable:position-value',
                'no price available to value the position — refusing to open new '
                'exposure without the concentration check (fail-closed)')
    elif position_value > 0:
        if portfolio_value <= 0:
            return ('fail',
                    f'position concentration too high: position value {position_value:.2f} '
                    f'against portfolio value {portfolio_value:.2f}')
        concentration_value = (position_value if inputs.aggregate_position_value is None
                               else inputs.aggregate_position_value)
        if not math.isfinite(concentration_value) or concentration_value < 0:
            return ('unevaluable:aggregate-position', 'aggregate position could not be valued')
        concentration = concentration_value / portfolio_value
        if concentration > limits.max_position_size_pct:
            return ('fail',
                    f'position concentration too high: {concentration:.2%} > {limits.max_position_size_pct:.2%}')
        return ('pass', '')
    else:
        return ('skipped:zero-notional', '')


@deal.ensure(
    lambda _: check_refuses(_.result[0]) is not order_rate_holds(_.limits, _.inputs),
    message='the order-rate check must refuse exactly when the limit is reached or the count was not read')
@deal.ensure(
    lambda _: bool(_.result[1]) is check_refuses(_.result[0]),
    message='a check that refuses must say why, and one that does not must give no reason')
@deal.ensure(
    lambda _: (_.result[0] == ORDER_HISTORY_UNREADABLE) is history_is_unreadable(_.inputs.recent_order_count),
    message='an order history that could not be read is the unevaluable check that says so, and nothing else is')
def order_rate_check(limits: GateLimits, inputs: GateInputs) -> Tuple[str, str]:
    """Opening orders by this owner in the last hour below the limit.

    Counts ORDER_SUBMITTED (which the order paths actually write) rather than
    SIGNAL (which they never did — the old check was dead code). Two
    corrections over count_since:
      1. Only exposure-INCREASING submissions count — exit-class orders
         (closes, protective stops, bracket legs) are stamped exit_class
         and excluded, so an active session's own exits can't false-trip
         the open-rate limit.
      2. Only submissions attributable to the SAME source the pseudo-
         signal names (signal.source_name == the order's orderRef) count,
         so two sources don't contaminate each other's bucket.
    An empty event store is a legitimate count of 0: checked and passed,
    not "not evaluable". A count that was never READ is the opposite: the
    check applies and has no input. So is a count that was asked for and
    could not be read - the store's file is held by another process, the read
    failed or missed its deadline: "no history" is not "no orders".
    """
    count = inputs.recent_order_count
    if count is None:
        return ('unevaluable:order-history-not-read',
                'the last hour\'s order submissions were not read — refusing to open '
                'new exposure without the order-rate check (fail-closed)')
    if isinstance(count, UnreadableHistory):
        return (ORDER_HISTORY_UNREADABLE,
                'the last hour\'s order submissions could not be read (the event store '
                'failed the read, or did not answer within its deadline) — refusing to '
                'open new exposure without the order-rate check (fail-closed; the read '
                'is made again for the next order)')
    if count >= limits.max_signals_per_hour:
        return ('fail',
                f'order rate limit exceeded: {count} >= {limits.max_signals_per_hour}/hour')
    return ('pass', '')


@deal.ensure(
    lambda _: check_refuses(_.result[0]) is not account_order_rate_holds(_.limits, _.inputs),
    message='the account order-rate check must refuse exactly when the ceiling is on and reached, '
            'or on and its count was not read')
@deal.ensure(
    lambda _: bool(_.result[1]) is check_refuses(_.result[0]),
    message='a check that refuses must say why, and one that does not must give no reason')
@deal.ensure(
    lambda _: _.result[0] != ORDER_HISTORY_UNREADABLE or history_is_unreadable(_.inputs.recent_account_order_count),
    message='only an account order count that could not be read is recorded as one')
def account_order_rate_check(limits: GateLimits, inputs: GateInputs) -> Tuple[str, str]:
    """Opening orders in the last hour, by ANY owner, below the account's
    ceiling (``max_opening_orders_per_hour``). The record is EMPTY while the
    ceiling is off, which is the default.

    ``order_rate_check`` counts the submissions that carry the label of the
    order being judged, so a caller that labels each order differently never
    reaches its limit (BUG-26). This is the same count without the owner
    filter: the last hour's ORDER_SUBMITTED rows that are not stamped
    ``exit_class``. Exits are not in the count, and this is only reached on
    the non-exit path, so the ceiling never stands in the way of a close.

    The per-label limit is unchanged; both apply, and the per-label check is
    asked first.
    """
    ceiling = limits.max_opening_orders_per_hour
    if ceiling <= 0:
        # Record NOTHING while the ceiling is off, as the turnover check does:
        # `checks` describes how THIS order was evaluated, and an order judged
        # with the ceiling off carries the record it always carried.
        return ('', '')
    count = inputs.recent_account_order_count
    if count is None:
        return ('unevaluable:order-history-not-read',
                'the account\'s order submissions of the last hour were not read — refusing '
                'to open new exposure while the account order ceiling is on (fail-closed)')
    if isinstance(count, UnreadableHistory):
        return (ORDER_HISTORY_UNREADABLE,
                'the account\'s order submissions of the last hour could not be read (the '
                'event store failed the read, or did not answer within its deadline) — '
                'refusing to open new exposure while the account order ceiling is on '
                '(fail-closed; the read is made again for the next order)')
    if count >= ceiling:
        return ('fail',
                f'account order rate limit exceeded: {count} >= {ceiling}/hour')
    return ('pass', '')


@deal.ensure(
    lambda _: check_refuses(_.result[0]) is not turnover_holds(_.limits, _.inputs),
    message='the turnover check must refuse exactly when a cap is breached or the day was not read or not valued')
@deal.ensure(
    lambda _: bool(_.result[1]) is check_refuses(_.result[0]),
    message='a check that refuses must say why, and one that does not must give no reason')
@deal.ensure(
    lambda _: _.result[0] != ORDER_HISTORY_UNREADABLE or history_is_unreadable(_.inputs.turnover),
    message='only a turnover history that could not be read is recorded as one')
def turnover_check(limits: GateLimits, inputs: GateInputs) -> Tuple[str, str]:
    """Cumulative OPENING notional for the trading day, per strategy and for
    the account. The record is EMPTY when no cap applies to the order.

    Bounds what no other limit does: total activity. Every other check is
    per-order, so open/close/open/close passes all of them forever while
    bleeding commissions, slippage and market impact.

    Only opens are counted, and that is what makes the cap compatible with
    "an exit is never refusable": a churn cycle needs an open, so bounding
    opens bounds the cycle without ever standing in the way of a close.
    This is only reached on the non-exit path.
    """
    account_cap, strategy_cap = turnover_caps(limits)
    if account_cap <= 0 and strategy_cap <= 0:
        # Record NOTHING when the feature is off, matching the approver
        # tier: `checks` describes how THIS order was evaluated, not which
        # features the deployment has enabled. It is also the difference
        # between satisfying and revising the human-owned property that an
        # approved order carries no unexplained skip
        # (tests/invariants/test_gate_properties.py).
        return ('', '')

    # Forex is exempt, for the same reason concentration exempts it: a
    # currency conversion is not a position, and its notional is not
    # comparable to an equity order's. Turnover in a CASH pair is real, so
    # this is a known limitation rather than a claim that it does not
    # matter (recorded in docs/SAFETY_ROADMAP.md).
    if is_forex(inputs.sec_type):
        return ('', '')

    turnover = inputs.turnover
    if turnover is None:
        return ('unevaluable:turnover-history-not-read',
                'today\'s opening submissions were not read — refusing to open while a '
                'turnover cap is active (fail-closed)')
    if isinstance(turnover, UnreadableHistory):
        return (ORDER_HISTORY_UNREADABLE,
                'today\'s opening submissions could not be read (the event store failed '
                'the read, or did not answer within its deadline) — refusing to open '
                'while a turnover cap is active (fail-closed; the read is made again for '
                'the next order)')

    # No fail-closed branch for an unvaluable order here, deliberately: the
    # concentration check, which runs first, already refuses a non-evaluable
    # position_value for every non-CASH order, and CASH is exempt from this
    # cap, so such an order can never reach this line. A branch that cannot
    # fire is worse than no branch — it reads as protection while doing
    # nothing. A zero notional DOES arrive here (concentration records
    # skipped:zero-notional and allows it); it simply contributes nothing to
    # the running total.
    position_value = inputs.position_value
    this_order = position_value if position_value > 0 else 0.0

    # Two very different reasons a submission cannot be valued, and
    # collapsing them was a footgun.
    #
    # LEGACY: written before order notionals were recorded at all, so the
    # key is simply absent. Nothing is wrong with the system; there is
    # history from before the feature existed. Refusing on this turned
    # "enable the cap" into "no opens for the rest of today", which is how
    # a safety control gets switched off and left off. It self-clears at
    # the day boundary, so proceed on the lower bound (RiskGate.evaluate
    # says so loudly when it reads the history).
    #
    # LIVE: the CURRENT build tried to value the order and could not. That
    # is a real degradation of the input this cap runs on, and it is the
    # fail-closed case the design wants.
    spent = turnover.spent
    if turnover.unvaluable:
        return ('unevaluable:turnover-history',
                f'{turnover.unvaluable} of today\'s opening submissions could not be valued '
                f'by this build, so today\'s turnover (>= ${spent:,.0f}) is only a '
                f'lower bound — refusing to open while a turnover cap is active '
                f'(fail-closed). This is a live valuation failure, not old history: '
                f'check that market data is flowing for the symbols being traded.')

    mine = turnover.spent_by_source
    if strategy_cap > 0 and mine + this_order > strategy_cap:
        return ('fail',
                f'daily turnover cap for {turnover.source_name}: '
                f'${mine:,.0f} opened today + ${this_order:,.0f} this order '
                f'> ${strategy_cap:,.0f}')
    if account_cap > 0 and spent + this_order > account_cap:
        return ('fail',
                f'daily account turnover cap: ${spent:,.0f} opened today + '
                f'${this_order:,.0f} this order > ${account_cap:,.0f}')
    return ('pass', '')


# The decision's own record: one entry per check that applied, in this order.
_CHECKS = (
    ('max_open_orders', open_orders_check),
    ('daily_loss', daily_loss_check),
    ('concentration', concentration_check),
    ('order_rate', order_rate_check),
    ('account_order_rate', account_order_rate_check),
    ('daily_turnover', turnover_check),
)


@deal.ensure(
    lambda _: not _.result.approved or approval_is_justified(_.limits, _.inputs),
    message='the gate approved an open that breaches a limit or rests on an input that was not read')
@deal.ensure(
    lambda _: _.result.approved is (bool(_.result.checks) and not record_refuses(_.result.checks)),
    message='a verdict and its record must agree: approved exactly when the record is '
            'non-empty and holds no failed or unevaluable check')
@deal.ensure(
    lambda _: _.result.approved or bool(_.result.reason),
    message='a refusal must say why')
@deal.ensure(
    lambda _: not _.result.approved or history_was_read(_.limits, _.inputs),
    message='the gate approved an open on an order history that was not read: '
            'not asked for, or asked for and unreadable')
def gate_decision(limits: GateLimits, inputs: GateInputs) -> RiskGateResult:
    """The risk gate's decision for one exposure-increasing order, as a pure
    function of the limits and the inputs: no event store, no clock, no log.

    ``RiskGate.evaluate`` is the only caller; it gathers the inputs. Only ever
    reached for non-exit-class orders — exit-class orders (those that reduce
    the live broker position) are exempt at the call sites. A critical input
    that could not be read (``*_evaluable`` False, a non-finite value, a
    history that was not supplied, a history that was asked for and came back
    ``HISTORY_UNREADABLE``) REFUSES the order naming the missing datum:
    opening exposure blind to daily loss or concentration is exactly the state
    the gate exists to prevent.

    The checks run in order and the first refusal is the decision: its record
    ends at the check that refused, so a later check's input is never asked
    for (which is what keeps ``RiskGate.evaluate`` off the event store for an
    order an account input already refuses).
    """
    checks: Dict[str, str] = {}
    for name, check in _CHECKS:
        record, reason = check(limits, inputs)
        if record:
            checks[name] = record
        if reason:
            return RiskGateResult(approved=False, reason=reason, checks=checks)
    return RiskGateResult(approved=True, checks=checks)
