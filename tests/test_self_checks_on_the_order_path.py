"""The list of self-checks an order - an exit included - can meet on its way out
(fix unit C98: the go-ahead part of owner decision 94, BUG-250).

A self-check is a function that carries a runtime contract (a ``@deal`` decorator).
One that fails while an order is being placed refuses the placement, AN EXIT AS WELL
AS AN OPENING; whether an exit should go out all the same is the owner's (decision
94). Until that is answered, every such function is one more way an exit can be
refused, so adding one is made a reviewed act: ``SELF_CHECKS`` below is the list, and
this file fails when the code and the list disagree.

How the list is found (mechanically, from the source, so that it cannot be forgotten):
the modules where orders are decided and placed (``PLACING``), every module with a
contracted function that one of them imports, and every contracted module THOSE
import. That is deliberately wide - it holds functions an exit does not call today
(the gateway-recovery assessment, the sizing helpers) - because the narrow answer
needs a call graph nobody maintains, and a function that is one import away from the
order path is one edit away from being on it. The ten modules owner decision 94's
entry names are ``NAMED_BY_DECISION_94``; ``exit_class`` is the exit predicate itself.

What to do when this fails: read what the new contract refuses and for which inputs;
if a placement can reach it, a failure of it refuses an exit (it is then reported by
``Trader._note_failed_self_check``: ERROR ``SELF-CHECK FAILED``, the pulse, `mmr
status`). Then add the function to the list, in the commit that adds the contract.
"""

from __future__ import annotations

import ast
import functools
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent

# Where orders are decided and placed: the trader's order paths, the chokepoint, the
# gate and the structural check behind it, the RPC handlers, the strategy executor.
PLACING = (
    'trader/trading/trading_runtime.py',
    'trader/trading/executioner.py',
    'trader/trading/risk_gate.py',
    'trader/trading/order_validator.py',
    'trader/messaging/trader_service_api.py',
    'trader/strategy/auto_executor.py',
)

# The modules the entry behind decision 94 names: "the runtime contracts of the ten
# contracted modules an order passes through on its way out".
NAMED_BY_DECISION_94 = frozenset({
    'trader/trading/reduction_capacity.py', 'trader/trading/gate_decision.py',
    'trader/trading/gate_evidence.py', 'trader/trading/gate_valuation.py',
    'trader/trading/emergency_quantity.py', 'trader/trading/order_math.py',
    'trader/trading/order_split.py', 'trader/trading/order_structure.py',
    'trader/trading/protective_stop.py', 'trader/trading/resize_plan.py',
})

# THE LIST. Module -> its contracted functions, in source order.
SELF_CHECKS = {
    'trader/common/ib_compat.py': ('blank_exchange_route',),
    'trader/data/fill_pairing.py': ('fill_price_or_none', 'fill_quantity_or_none', 'extended_lot',
                                    'closed_against_lot', 'merged_exit', 'summed_pnl', '_paired'),
    'trader/data/proposal_expiry.py': ('proposal_ttl', 'is_expired'),
    'trader/data/server_order_journal.py': ('_reservation_metadata',),
    # position_read_gap - integration, batch 19 (D68; owner decision 59, the U24 rider): why an ENTRY
    # may not be judged on a position read. deal.safe and one postcondition on a total function of a
    # dict of sizes and a flag: a reason exactly when the read says it is incomplete or a row's size
    # is not a finite number. Asked in one place, AutoExecutor._execute_open, before anything of the
    # entry is resolved, recorded or proposed: a failure of the contract is raised there and the
    # entry is not sent. NOT on the path of an exit - no close, stop or emergency close reads it
    # (the unit's AST walk, tests/test_executor_position_read_gap.py::
    # test_only_the_entry_reads_what_the_position_read_said, holds that).
    'trader/strategy/auto_executor.py': ('position_read_gap', 'kept_close_by_time'),
    # next_status (D15, decision 64): three postconditions on a total function of two
    # strings - the result is one of its arguments, a finished status stays finished,
    # nothing asked keeps what is stored. Met in every status write of the executor's
    # intent store (IntentStore.update), an exit's intent included.
    'trader/strategy/execution_intents.py': ('next_status',),
    'trader/trading/base_amount.py': ('local_amount', 'shares_for_base_amount'),
    'trader/trading/config_findings.py': ('usable_threshold', 'config_findings', 'held_findings', 'refusal_text'),
    # contradictions, refusal_text, reading_notes - integration, batch 24 (D79; owner decision 6,
    # BUG-01, BUG-02, BUG-77): which contradictions a direct order carries (it says market and states
    # a limit price; it states a quantity of 0 and an amount), the words its OPENING part is not sent
    # with, and the notes of a part that is placed. deal.safe on all three. contradictions: no
    # precondition, three postconditions (each name exactly when the order builder's own test of it
    # holds; only the two names, each once, in order). refusal_text and reading_notes: one
    # precondition (`found` is an answer of contradictions) and postconditions about the text alone
    # (words exactly for a contradiction, one sentence or note for each, no word a reply is filed by).
    # ON THE PATH OF EVERY DIRECT ORDER, AN EXIT INCLUDED, and able to refuse none: asked in one
    # place, Trader._place_order_simple, after the split against the position and before anything is
    # built, inside one try of its own - a contract that fails (as anything else that raises there)
    # is caught, said at ERROR ('could not judge whether ... contradicts itself ... it goes on as it
    # did before that rule: an exit is unaffected') and the order goes on: with contradictions or
    # refusal_text failing nothing is judged and the whole order is placed as before the unit; with
    # reading_notes failing the notes are missing from the reply and the opening part keeps the
    # decision already made. Because it is caught there it does NOT reach
    # Trader._note_failed_self_check (no SELF-CHECK FAILED line, no pulse count): the ERROR above is
    # its only report. Held by the unit's own test with each of the three made to raise
    # (tests/test_direct_order_contradictions.py::test_a_judgement_that_fails_never_costs_an_exit:
    # a close of the whole holding and the reduction of an order through zero still go out, whole).
    'trader/trading/direct_order_request.py': ('contradictions', 'refusal_text', 'reading_notes'),
    'trader/trading/emergency_quantity.py': ('emergency_inventory', 'emergency_reduction_quantity'),
    # Integration, batch 18 (D24; owner decision 2, BUG-63): whose the executor's holdings are - the
    # account its two stores were written under against the one the trader states. Pure functions of
    # markers, flags and sets of account ids (deal.safe; one precondition: the three tuples are one
    # length, and the executor always hands over two stores). ON THE PATH OF AN EXIT: the executor
    # asks them inside AutoExecutor._snapshot_read, the one place the trader's execution snapshot is
    # read - readable_account at every read; account_verdict (which asks journal_record and
    # store_verdict), journal_record and store_account until a verdict stands for the stated account
    # and at each re-read while the executor is frozen; names_one_other only in account_verdict's
    # postconditions. A failure is raised out of that read like a snapshot that could not be read: at
    # the head of a pass (AutoExecutor._account_refusal) it is caught and reads "the trader cannot be
    # asked", which refuses nothing; at a later read of the same pass it reaches the reader, and a
    # close, a stop placement or repair, or the emergency retry that needs the snapshot waits for the
    # next pass - an exit included (seen by the unit's own engineer with the body made to disagree
    # with its contract: "protection repair deferred" / "reconciliation pending"). No verdict is kept
    # from a failed call, so the next read asks again. Held by the unit's table of every cell
    # (tests/test_executor_account_verdict.py) and six CrossHair targets.
    'trader/trading/executor_account.py': ('readable_account', 'store_account', 'journal_record',
                                           'names_one_other', 'store_verdict', 'account_verdict'),
    'trader/trading/exit_class.py': ('reduces_exposure',),
    'trader/trading/gate_decision.py': ('coerce_limit', 'open_orders_check', 'daily_loss_check',
                                        'concentration_check', 'order_rate_check', 'account_order_rate_check',
                                        'turnover_check', 'gate_decision'),
    'trader/trading/gate_evidence.py': ('disqualifies', 'record_refusal'),
    'trader/trading/gate_valuation.py': ('opening_valuation', 'direct_opening_valuation', 'tier_valuation',
                                         'opening_position', 'aggregate_exposure', 'opening_part_exposure'),
    'trader/trading/gateway_recovery.py': ('assess', 'continues', 'statement_of', 'render', 'parse',
                                           'effective_policy', 'watchdog_step', 'watchdog_gate'),
    'trader/trading/order_identity.py': ('_whole', 'has_api_order_id', '_names_a_client', '_names_an_order',
                                         'order_identity', 'placed_by'),
    'trader/trading/order_math.py': ('reducible_quantity', '_floor_shares_for_notional',
                                     'whole_shares_for_notional', 'order_notional'),
    # checked_broker_reference, checked_stamped_owner - unit W3 (the owner's rule of 2026-12-16;
    # D87's two contracts, back in the one form the rule allows; owner decision 27, BUG-26). The
    # owner an OPENING is counted under by the risk gate: the reference the reservation will build
    # (a label that names a request is sent as written; any other is cut by bytes, never through a
    # character, keeps all the id leaves room for, fits the broker's 255 bytes and ends with the
    # id of its request) and the owner read back from it (a name: never empty, no padding, no
    # delimiter; order_owner of what the reservation will build, of the label where there is no
    # request or none can be built). deal.safe on both; checked_broker_reference has one
    # precondition (a reference can be built from the two). NOT ON THE PATH OF AN EXIT, and guarded
    # all the same: asked in one place, Trader.stamped_owner, which the two gate sites
    # (Trader._place_expressive_order, TradeExecutioner.place_order) call where an order is judged
    # as an OPENING and nowhere else - no close, stop or reduction asks it
    # (tests/test_self_checks_guarded_and_counted.py::
    # test_no_exit_asks_for_the_owner_an_opening_is_counted_under). A contract that fails there is
    # caught, said and counted as a failed self-check, and the opening is counted under what the
    # plain stamped_owner answers and sent as without the contract. The plain broker_reference and
    # stamped_owner carry NO contract: Trader.reserve_broker_order builds the reference of every
    # order, an exit included, with the plain one.
    'trader/trading/order_reference.py': ('checked_broker_reference', 'checked_stamped_owner'),
    'trader/trading/order_split.py': ('split_order',),
    'trader/trading/order_structure.py': ('structural_rejection',),
    'trader/trading/position_sizing.py': ('_confidence_scale', '_volatility_multiplier', 'compute_atr'),
    'trader/trading/proposal.py': ('exit_geometry_errors', 'market_entry_reference', 'protective_trigger_error'),
    'trader/trading/proposal_authorization.py': ('size_approved', 'proposal_authorizes'),
    'trader/trading/proposal_outcome.py': ('submission_span', '_selected_events'),
    'trader/trading/protective_stop.py': ('protective_stop_plan',),
    'trader/trading/quote_usability.py': ('opening_quote_gap', 'max_age_seconds'),
    # exits_exceeding_position: integration, batch 12 (D47, decision 20). Report only - asked
    # by the pulse and by reconcile (Trader._exits_over_position, which never raises), by no
    # placement.
    # restorable_quantity: integration, batch 21 (D36; owner decision 4, BUG-05, BUG-30). The size a
    # cancelled exit is put back for: deal.safe, two preconditions (what was left of the order is a
    # quantity above zero; its side is BUY or SELL) and five postconditions on a total function of
    # three numbers and a string - None exactly for a position that cannot be read, never more than
    # is held, never more than was left, something exactly when the order still reduces the
    # position, and always what was left, the position, or nothing. ON the path of an exit's
    # PUT-BACK and of nothing else: asked in one place,
    # Trader._restore_displaced, once per cancelled exit, after the broker rejected the replacement
    # those exits were cancelled for (`protect`, the operator's approve). It is asked inside that
    # loop's own try: a contract that fails is caught there, said at ERROR ('could not restore
    # displaced protective order N') and that ONE exit is reported as not restored - the other
    # exits of the loop are still put back, and no new placement, close or stop meets it.
    'trader/trading/reduction_capacity.py': ('is_blocking', 'working_quantity', 'reserved_capacity',
                                             'exits_exceeding_position', 'restorable_quantity'),
    'trader/trading/reservation_release.py': ('operator_settlement_refusal',),
    'trader/trading/resize_plan.py': ('resize_plan',),
    # is_finite_number, first_non_finite: integration, batch 13 (C43; BUG-319, BUG-321, BUG-322). On
    # the list because the executor now imports signal_codec for close_by_time_note - which carries
    # no contract, never raises, and is asked by a report inside a try/except
    # (AutoExecutor._say_exit_rule_note). These two are the contracted forms CrossHair and the tests
    # call; nothing under trader/ calls them (signal_from_wire runs the plain forms), so no
    # placement meets them.
    'trader/trading/signal_codec.py': ('is_finite_number', 'first_non_finite'),
    'trader/trading/signal_decision.py': ('decide', 'opening_rules'),
    'trader/trading/submission_outcome.py': ('deferral_text', 'submission_outcome', 'classify_submission',
                                             'approval_reached', 'predates_process', 'never_submitted_verdict',
                                             'claim_never_sent',
                                             # Integration, batch 12 (D06): the executor's attested release
                                             # of a stop the broker has not reported on this connection
                                             # (AutoExecutor._stop_release) - an operator's act, no placement.
                                             'stop_release_refusal',
                                             # Integration, batch 15 (D10, D11; decisions 18 and 19): what the
                                             # trader's journal proves about an executor intent with no broker
                                             # order - never sent, resume, or unproven. A total function of five
                                             # values (it compares and returns; deal.safe); its postconditions
                                             # say that only a claim that ENDED with nothing reserved and no
                                             # order shown proves anything. Asked by the executor where it
                                             # resolves an OPEN (_resolve_unsubmitted_open) and a CLOSE
                                             # (_resolve_unsubmitted_close) that has no order; both catch what
                                             # it raises: the OPEN is then left unresolved, the CLOSE is handled
                                             # as it was before the units (resumed when the trader calls its
                                             # claim retry-safe, waiting otherwise). No placement is refused.
                                             'trader_proof'),
    'trader/trading/trading_filter.py': ('unreadable_identity',),
}


def _module_file(name: str):
    path = ROOT / (name.replace('.', '/') + '.py')
    return path if path.is_file() else None


def imported(source: str) -> set:
    """The ``trader`` modules a source imports, anywhere in it (a function-local import
    is an import), as files. ``from trader.trading import resize_plan`` names a module
    in its alias and is followed too."""
    names: set = set()
    for node in ast.walk(ast.parse(source)):
        if isinstance(node, ast.Import):
            names.update(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module and node.level == 0:
            names.add(node.module)
            names.update(f'{node.module}.{alias.name}' for alias in node.names)
    return {path for path in (_module_file(name) for name in names if name.startswith('trader')) if path}


def contracted(source: str) -> tuple:
    """The functions of a source that carry a ``@deal.<anything>`` decorator, in order."""
    found = []
    for node in ast.walk(ast.parse(source)):
        if not isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            continue
        for decorator in node.decorator_list:
            target = decorator.func if isinstance(decorator, ast.Call) else decorator
            if (isinstance(target, ast.Attribute) and isinstance(target.value, ast.Name)
                    and target.value.id == 'deal'):
                found.append((node.lineno, node.name))
                break
    return tuple(name for _line, name in sorted(found))


@functools.lru_cache(maxsize=1)
def self_checks_found() -> dict:
    found: dict = {}
    seen: set = set()
    pending = [ROOT / path for path in PLACING]
    placing = set(pending)
    while pending:
        path = pending.pop()
        if path in seen:
            continue
        seen.add(path)
        source = path.read_text()
        names = contracted(source)
        if names:
            found[str(path.relative_to(ROOT))] = names
        if names or path in placing:
            pending.extend(imported(source))
    return found


def test_every_self_check_an_order_can_meet_is_on_the_list():
    """The pin. Add a ``@deal`` contract to a function the placing code can reach and
    this fails, naming it, until it is added to ``SELF_CHECKS``."""
    found = self_checks_found()
    unlisted = {module: [name for name in names if name not in SELF_CHECKS.get(module, ())]
                for module, names in found.items()}
    unlisted = {module: names for module, names in unlisted.items() if names}
    assert not unlisted, (
        f'self-check(s) on the order path that are not on the list: {unlisted}. A contract that fails while an '
        'order is being placed refuses the placement, an exit included (owner decision 94). Read what the new '
        'contract can refuse, then add it to SELF_CHECKS in tests/test_self_checks_on_the_order_path.py')


def test_the_list_names_nothing_that_is_not_there():
    """The other direction, so that the list stays what an operator can read: a
    function that lost its contract, was renamed, or left the path is taken off."""
    found = self_checks_found()
    gone = {module: [name for name in names if name not in found.get(module, ())]
            for module, names in SELF_CHECKS.items()}
    gone = {module: names for module, names in gone.items() if names}
    assert not gone, f'listed as a self-check on the order path, and not one any more: {gone}'
    assert {module: tuple(names) for module, names in found.items()} == SELF_CHECKS


def test_the_ten_modules_the_owner_was_told_about_are_on_the_path_and_contracted():
    found = self_checks_found()
    assert NAMED_BY_DECISION_94 <= set(found), sorted(NAMED_BY_DECISION_94 - set(found))
    assert 'trader/trading/exit_class.py' in found
    assert all(module in found for module in PLACING if contracted((ROOT / module).read_text()))


# ---------------------------------------------------------------------------
# The finder finds: a contract added to the path is seen
# ---------------------------------------------------------------------------

ADDED = '''
import deal
from trader.trading.order_math import reducible_quantity


@deal.safe
@deal.ensure(lambda _: _.result >= 0)
def a_new_check(quantity: float) -> float:
    return reducible_quantity(quantity, quantity)


class Holder:
    @deal.pre(lambda self, value: value > 0)
    def a_checked_method(self, value):
        return value

    @property
    def not_a_contract(self):
        return 1


@staticmethod
def plain(value):
    return value
'''


def test_the_finder_sees_a_contract_of_any_kind_on_a_function_or_a_method():
    assert contracted(ADDED) == ('a_new_check', 'a_checked_method')
    assert contracted('def plain():\n    return 1\n') == ()
    assert ROOT / 'trader/trading/order_math.py' in imported(ADDED)
    local = 'def later():\n    from trader.trading import resize_plan as rule\n    return rule\n'
    assert ROOT / 'trader/trading/resize_plan.py' in imported(local)


@pytest.mark.parametrize('module, function', [
    ('trader/trading/order_split.py', 'split_order'),
    ('trader/trading/reduction_capacity.py', 'reserved_capacity'),
    ('trader/trading/order_structure.py', 'structural_rejection'),
    ('trader/trading/exit_class.py', 'reduces_exposure'),
    ('trader/trading/protective_stop.py', 'protective_stop_plan'),
])
def test_a_check_taken_off_the_list_is_reported_as_unlisted(monkeypatch, module, function):
    """The pin above, shown to bite: with one function struck from the list, the
    comparison names exactly that function."""
    shorter = dict(SELF_CHECKS)
    shorter[module] = tuple(name for name in SELF_CHECKS[module] if name != function)
    found = self_checks_found()
    unlisted = {name for names in ([n for n in found[module] if n not in shorter[module]],) for name in names}
    assert unlisted == {function}
