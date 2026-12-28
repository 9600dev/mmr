"""The list of self-checks an order - an exit included - can meet on its way out
(fix unit C98: the go-ahead part of owner decision 94, BUG-250).

THE OWNER'S RULE OF 2026-12-16 (answer C to "decision 94", "guarded and counted"): a
self-check may sit where an exit passes in ONE form - asked through
``Trader._asked_guarded``, where a failing check is caught, logged at ERROR, counted in
the self-check report (the pulse, `mmr status`) and the order goes on without it. The
functions asked in that form are ``GUARDED`` below, and this file fails when one of them
is asked anywhere else; a new contract on the path of an exit takes that form or is not
added.

A self-check is a function that carries a runtime contract (a ``@deal`` decorator).
One that fails while an order is being placed refuses the placement, AN EXIT AS WELL
AS AN OPENING - unless it is asked in the guarded form above. The contracts that were
on the path before the rule are not changed by it (an exit that meets a failed one of
those is still not sent), so every such function is one more way an exit can be
refused, and adding one is made a reviewed act: ``SELF_CHECKS`` below is the list, and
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
status`) - so if an exit can reach it, ask it through ``Trader._asked_guarded`` and
enter it in ``GUARDED`` as well. Then add the function to the list, in the commit that
adds the contract.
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
    # built, each GUARDED AND COUNTED (Trader._asked_guarded; the owner's rule of 2026-12-16, unit
    # W3): a contract that fails is caught, said and COUNTED as a failed self-check (the SELF-CHECK
    # FAILED line, which says that the order was not stopped; the pulse count; `mmr status`, marked
    # "guarded: the order went on") and the order goes on with what it had before decision 6: with
    # contradictions failing nothing is found and the whole order is placed as before D79; with
    # refusal_text failing the opening part is not refused for the contradiction (the notes of what
    # is placed are still said); with reading_notes failing the notes are missing from the reply
    # and the opening part keeps the decision already made. The try around the three stays for what
    # is no contract (the reads of the position and of the sync): that is said at ERROR ('could not
    # judge whether ... contradicts itself') and counted nowhere. Held with each of the three made
    # to RAISE (tests/test_direct_order_contradictions.py::
    # test_a_judgement_that_fails_never_costs_an_exit) and with each made to FAIL ITS CONTRACT
    # (tests/test_self_checks_guarded_and_counted.py: counted once, the exit sent;
    # tests/test_guarded_self_checks_exit_differential.py: every exit and cancel as on the base).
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
    # checked_after_own_fill, checked_after_position_message, checked_behind_until - unit W1,
    # revision R2 (the owner's answer 2 of 2026-12-18, "Compare with expected size"). Is the
    # broker's position report for an instrument behind this service's own fills: per instrument
    # the size last told and a signed gap (what the own fills seen say the size should be, less
    # what was told), who made the gap and when. deal.safe on all three; preconditions: a picture
    # the transitions built, a fill that is a signed quantity, a clock that has not gone backwards.
    # ON THE PATH OF AN EXIT in one place and in the guarded form: checked_behind_until is asked
    # by Trader._report_behind_until, through Trader._asked_guarded, where an order - an exit
    # included - asks before the account order lock whether it has to wait for the report. A
    # contract that fails there is caught, said and counted as a failed self-check, and the answer
    # is "not behind": the order does not wait and is judged on the picture there is, as before
    # the rule (tests/test_order_waits_for_the_position_picture.py::
    # test_a_question_whose_self_check_fails_is_counted_and_the_order_does_not_wait). The other
    # two are the contracted forms of the transitions; nothing under trader/ calls them: the
    # Trader runs the PLAIN after_own_fill / after_position_message on the broker's own events
    # (Trader._own_order_reported, Trader._note_position_report), inside those handlers' own
    # guards, where a contract that failed would cost the lifecycle tracker or the positions
    # observer its event. CrossHair and tests/test_position_picture_kernel.py ask them.
    'trader/trading/position_picture.py': ('checked_after_own_fill', 'checked_after_position_message',
                                           'checked_behind_until'),
    'trader/trading/position_sizing.py': ('_confidence_scale', '_volatility_multiplier', 'compute_atr'),
    # checked_rate_to_base, checked_base_per_dollar - the owner's decision of 2026-12-25: what a currency the account
    # states no rate for is worth, by IB's last price of its pair with the dollar. The contracted forms that
    # CrossHair and tests/test_an_opening_in_a_currency_not_held.py ask; nothing under trader/ calls them (PairPrices
    # runs the plain ones, for openings alone), so no order meets them.
    # checked_after_figures, checked_after_trade, checked_judged - 2026-12-27: what the daily-loss check judges when a
    # currency was traded. The contracted forms that CrossHair and tests/test_currency_day.py ask; nothing under trader/ calls
    # them (the Trader runs the plain ones, on the broker's events and in Trader._daily_result, each inside its own guard:
    # what fails there leaves IBKR's figure), so no order meets them.
    'trader/trading/currency_day.py': ('checked_after_figures', 'checked_after_trade', 'checked_judged'),
    # checked_held - 2026-12-28: what is held of a currency pair, by this service's own fills. The contracted form that CrossHair
    # and tests/test_pair_holding.py ask; nothing under trader/ calls it (Trader._held_of_a_pair runs the plain one, inside its own
    # guard: what fails there leaves IBKR's list), so no order meets it.
    'trader/trading/pair_holding.py': ('checked_held',),
    'trader/trading/pair_rate.py': ('checked_rate_to_base', 'checked_base_per_dollar'),
    # checked_money_multiplier - Cluster L (2026-12-23): what a price of 1 makes one unit worth where
    # IB quotes in hundredths. The contracted form that CrossHair and tests/test_prices_in_hundredths.py
    # ask; nothing under trader/ calls it (TradeExecutioner._multiplier runs the plain
    # money_multiplier, for the audit row of every order, an exit's included), so no order meets it.
    'trader/trading/price_units.py': ('checked_money_multiplier',),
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


# GUARDED AND COUNTED. Module -> its contracted functions that are asked ONLY through
# ``Trader._asked_guarded`` (the owner's rule of 2026-12-16): a failure of one is caught,
# counted and shown, and stops no order. Each is on ``SELF_CHECKS`` too.
GUARDED = {
    'trader/trading/direct_order_request.py': ('contradictions', 'refusal_text', 'reading_notes'),
    'trader/trading/order_reference.py': ('checked_broker_reference', 'checked_stamped_owner'),
    'trader/trading/position_picture.py': ('checked_behind_until',),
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
# The one form: a guarded self-check is asked through Trader._asked_guarded only
# ---------------------------------------------------------------------------

def unguarded_asks(source: str, module: str, names: tuple) -> list:
    """Where ``source`` asks one of the contracted functions ``names`` of ``module``
    (a dotted name) OUTSIDE the guarded form: every call of a name it imported from
    that module (under whatever alias), or reached through the module, that is not
    inside the ``checked`` argument - a lambda, the second argument - of a call of
    ``._asked_guarded``. As ``'<line>: <the call>'``."""
    tree = ast.parse(source)
    package, _, leaf = module.rpartition('.')
    local, modules = set(), set()
    for node in ast.walk(tree):
        if isinstance(node, ast.ImportFrom) and node.level == 0:
            if node.module == module:
                local.update(alias.asname or alias.name for alias in node.names if alias.name in names)
            elif node.module == package:
                modules.update(alias.asname or alias.name for alias in node.names if alias.name == leaf)
        elif isinstance(node, ast.Import):
            modules.update(alias.asname or alias.name for alias in node.names if alias.name == module)
    parent = {child: node for node in ast.walk(tree) for child in ast.iter_child_nodes(node)}

    def asks(node) -> bool:
        if not isinstance(node, ast.Call):
            return False
        if isinstance(node.func, ast.Name):
            return node.func.id in local
        return (isinstance(node.func, ast.Attribute) and node.func.attr in names
                and ast.unparse(node.func.value) in modules)

    def guarded(node) -> bool:
        while node in parent:
            above = parent[node]
            if (isinstance(node, ast.Lambda) and isinstance(above, ast.Call)
                    and isinstance(above.func, ast.Attribute) and above.func.attr == '_asked_guarded'
                    and len(above.args) >= 2 and above.args[1] is node):
                return True
            node = above
        return False

    return [f'{node.lineno}: {ast.unparse(node)}' for node in ast.walk(tree) if asks(node) and not guarded(node)]


def test_a_guarded_self_check_is_asked_in_the_guarded_form_and_nowhere_else():
    """The owner's rule, read from the source: under ``trader/``, outside the module
    that defines it, a ``GUARDED`` function is asked only as the ``checked`` argument
    of ``Trader._asked_guarded``. (Inside its own module only another guarded function
    may ask it: ``checked_stamped_owner`` asks ``checked_broker_reference``.)"""
    for module, names in GUARDED.items():
        assert set(names) <= set(SELF_CHECKS[module]), f'{module}: a guarded check that is not on the list'
        dotted = module[:-len('.py')].replace('/', '.')
        outside = {}
        for path in sorted((ROOT / 'trader').rglob('*.py')):
            if path == ROOT / module:
                continue
            found = unguarded_asks(path.read_text(), dotted, names)
            if found:
                outside[str(path.relative_to(ROOT))] = found
        assert not outside, (
            f'{module}: a guarded self-check is asked outside Trader._asked_guarded: {outside}. Asked bare, a '
            'contract that fails there refuses the order that met it, an exit included (the owner\'s rule of '
            '2026-12-16)')
        inside = ast.parse((ROOT / module).read_text())
        askers = {function.name for function in inside.body if isinstance(function, ast.FunctionDef)
                  for node in ast.walk(function)
                  if isinstance(node, ast.Call) and isinstance(node.func, ast.Name) and node.func.id in names}
        assert askers <= set(names), f'{module}: {sorted(askers - set(names))} ask a guarded check bare'


def test_the_guarded_form_is_one_method_that_counts_and_goes_on():
    """``Trader._asked_guarded``: one ``try`` around the checked form, whose handler
    catches everything, hands the failure to the self-check report as one that did not
    stop the order, and answers with the unchecked form. Nothing in it re-raises."""
    tree = ast.parse((ROOT / 'trader/trading/trading_runtime.py').read_text())
    method, = [node for node in ast.walk(tree) if isinstance(node, ast.FunctionDef) and node.name == '_asked_guarded']
    attempt, = [node for node in method.body if isinstance(node, ast.Try)]
    assert [ast.unparse(node) for node in attempt.body] == ['return checked()']
    handler, = attempt.handlers
    assert ast.unparse(handler.type) == 'Exception' and not attempt.finalbody and not attempt.orelse
    assert ast.unparse(handler.body[0]) == 'self._note_failed_self_check(ex, where, went_on=True)'
    assert ast.unparse(handler.body[-1]) == 'return unchecked()'
    assert not [node for node in ast.walk(handler) if isinstance(node, ast.Raise)]
    callers = [node for node in ast.walk(tree) if isinstance(node, ast.Call)
               and any(keyword.arg == 'went_on' for keyword in node.keywords)]
    assert len(callers) == 1, 'only the guarded form may say that a failed self-check did not stop its order'


def test_the_finder_of_unguarded_asks_finds_them():
    bare = (
        'from trader.trading.direct_order_request import contradictions, reading_notes\n'
        'from trader.trading.direct_order_request import refusal_text as contradiction_refusal\n'
        'from trader.trading import order_reference\n'
        'class Trader:\n'
        '    def place(self, order):\n'
        '        found = self._asked_guarded("judged", lambda: contradictions(order), lambda: ())\n'
        '        words = contradiction_refusal(found)\n'
        '        notes = self._asked_guarded("judged", lambda: (), lambda: reading_notes(found))\n'
        '        owner = order_reference.checked_stamped_owner(order, None)\n'
        '        plain = order_reference.stamped_owner(order, None)\n')
    judged = unguarded_asks(
        bare, 'trader.trading.direct_order_request', GUARDED['trader/trading/direct_order_request.py'])
    assert judged == ['7: contradiction_refusal(found)', '8: reading_notes(found)']
    owner = unguarded_asks(bare, 'trader.trading.order_reference', GUARDED['trader/trading/order_reference.py'])
    assert owner == ['9: order_reference.checked_stamped_owner(order, None)']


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
