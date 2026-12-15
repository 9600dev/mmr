"""The verification toolchain must not silently lose coverage.

Every layer here is configured by a hand-maintained list, each carrying a
"keep in sync" comment and nothing to enforce it. When such a list drifts the
failure is silent and flattering: the tool still runs, still passes, and simply
stops looking at something. These tests make the drift loud instead.

Concretely they would have caught:
  * a new ``@deal``-contracted function never added to crosshair's TARGETS
    (contract written, never symbolically checked);
  * the contracted safety kernel drifting out of mutmut's ``only_mutate``
    (mutation score still printed, that module no longer measured).
"""

from __future__ import annotations

import ast
import pathlib
import re

REPO = pathlib.Path(__file__).resolve().parent.parent


def _deal_contracted_functions() -> set[str]:
    """Dotted names of every function carrying a ``@deal.*`` decorator."""
    found: set[str] = set()
    for path in sorted((REPO / 'trader').rglob('*.py')):
        try:
            tree = ast.parse(path.read_text())
        except SyntaxError:  # pragma: no cover
            continue
        module = str(path.relative_to(REPO)).removesuffix('.py').replace('/', '.')
        for node in ast.walk(tree):
            if not isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                continue
            for dec in node.decorator_list:
                expr = dec.func if isinstance(dec, ast.Call) else dec
                root = expr
                while isinstance(root, ast.Attribute):
                    root = root.value
                if isinstance(root, ast.Name) and root.id == 'deal':
                    found.add(f'{module}.{node.name}')
                    break
    return found


def _crosshair_targets() -> set[str]:
    src = (REPO / 'scripts' / 'crosshair_check.py').read_text()
    block = re.search(r'TARGETS\s*=\s*\[(.*?)\]', src, re.S)
    assert block, 'could not locate TARGETS in scripts/crosshair_check.py'
    return set(re.findall(r'"([\w.]+)"', block.group(1)))


def _mutation_scope() -> set[str]:
    src = (REPO / 'pyproject.toml').read_text()
    block = re.search(r'only_mutate\s*=\s*\[(.*?)\]', src, re.S)
    assert block, 'could not locate only_mutate in pyproject.toml'
    return set(re.findall(r'"([\w/.]+\.py)"', block.group(1)))


def _mutation_oracle() -> set[str]:
    src = (REPO / 'pyproject.toml').read_text()
    block = re.search(r'pytest_add_cli_args_test_selection\s*=\s*\[(.*?)\]', src, re.S)
    assert block, 'could not locate the mutation oracle selection in pyproject.toml'
    return set(re.findall(r'"([\w/.]+\.py)"', block.group(1)))


# Spec files deliberately absent from the mutation oracle, with the reason. Any
# OTHER omission is drift and fails the test below.
_ORACLE_EXCLUSIONS = {
    # Shells out to `ty`/uv to assert the type gate rejects gate-skipping calls:
    # slow, environment-dependent, and unrelated to the mutated pure kernels.
    'tests/invariants/test_approved_order.py',
    # Static assertions about the strategy manifest, not kernel behaviour.
    'tests/invariants/test_manifest.py',
    # The gates on both order paths (2026-12-10). System properties through the
    # real RPC handlers, Trader and executioner: what they constrain lives in
    # trading_runtime.py, trader_service_api.py and executioner.py, none of it in
    # only_mutate, and what verifies THEM is a kill table of hand-written wrong
    # implementations rather than mutmut. Measured with all three in the oracle:
    # no further mutant killed in exit_class (29 / 2), order_split (62 / 3) or
    # risk_gate (600 / 35 with 3 of 638 unfinished; 602 / 36 without them), while
    # every surviving mutant they cover costs their 70 s and every HANGING one
    # (order_split has three) holds a worker for that time x mutmut's timeout
    # multiplier - three were still running after 19 minutes. Move them into the
    # oracle when a module they drive end to end enters only_mutate.
    #
    # Measured again on 2026-12-13 (follow-up of the WP-05 review), because that
    # condition has been met since and "none of it in only_mutate" is no longer
    # exact. WP-01 extracted the chokepoint's two decisions from executioner.py
    # into gate_evidence.py and reduction_capacity.py, both in only_mutate, and
    # these files call them through the real sink: record_refusal / disqualifies
    # for every opening order that reaches it, working_quantity for every
    # working order beside a reduction (reserved_capacity never: nothing in
    # their world competes for the shares). Under coverage they run function
    # bodies in 24 of the 60 modules of the scope - the kernel of the order path.
    # What they add to the oracle for the two extracted modules is nothing:
    #   gate_evidence.py       21 killed, 2 survived under the five oracle files
    #       WP-01 listed for it (a subset of the oracle: what it kills the
    #       whole oracle kills). The survivors are x_disqualifies__mutmut_4 and
    #       _8, split(':', 1) -> split(':') and -> split(':', 2); element [0] is
    #       the same for any maxsplit >= 1, so nothing can tell them apart, and
    #       the three files, run against each by hand, do not (474 passed and
    #       20 expected failures, each time).
    #   reduction_capacity.py  46 killed, 0 survived: nothing is left to kill.
    # For the other modules they execute nothing was measured this time
    # (exit_class, order_split and risk_gate were, at a46ee8a: the paragraph
    # above). So they stay out, for the cost stated above
    # and more of it: 494 tests where there were 325, since the follow-up added
    # sections F and G to test_gates_both_paths.py, and 1.6 times the seconds
    # (386 s -> 623 s side by side on a loaded machine), paid by every
    # surviving mutant they cover. The condition to revisit is therefore not "a
    # module they drive enters only_mutate" - many have - but a mutant that
    # SURVIVES the oracle in a module they execute: run the three files against
    # it (MUTANT_UNDER_TEST in mutants/, or the change by hand in a scratch
    # copy), and take a file off this list only if it kills what nothing
    # cheaper does.
    #
    # Corrected, and measured once more, later on 2026-12-13 (second round of
    # that follow-up). The figure in the gate_evidence.py entry read "472
    # passed" and did not reproduce: the three files held 494 tests, and
    # against either survivor applied by hand they give what the unmodified
    # tree gives - 474 passed and 20 expected failures. The second round then
    # added 106 tests to two of the three (sections F and G of
    # test_direct_gate_moving_position.py, H and I of test_gates_both_paths.py):
    # 600 tests, 580 passed and 20 expected failures on the unmodified tree and
    # against each survivor, in 1.3 times the seconds again (366 s -> 478 s, the
    # runs side by side). The cost stated above has grown; nothing else in it
    # has changed.
    'tests/invariants/test_direct_gate_moving_position.py',
    'tests/invariants/test_expressive_gate_split.py',
    'tests/invariants/test_gates_both_paths.py',
    # WP-10: what the SDK and the CLI send across the RPC for a typed command.
    # Everything it constrains is in trader/sdk.py and trader/mmr_cli.py, which
    # are outside only_mutate; its wrong implementations are applied by hand
    # (the WP-10 kill table). Move it to the oracle if either file enters scope.
    # (To be exact: one of its properties, the resize one, also RUNS
    # trader/trading/base_currency.py, which is in scope. That module is at
    # 100% on its own three oracle files, so leaving this one out loses no
    # kill there; putting it in would add seventeen CLI-driven properties to
    # the coverage pass of every mutation run.)
    # (Twenty-four since the second review of the package, which gave its books
    # positions that only the positions read lists; the reason stands.)
    # (Twenty-nine since the two items the third review left open were closed:
    # a conId no position carries, and the row a number names; it stands.)
    # (Thirty since the second round of that follow-up: the row a number names
    # where the table's sort key does not tell the rows apart; it stands.)
    'tests/invariants/test_command_to_order.py',
    # WP-13: tick routing through StrategyRuntime.on_ticker_next / _reconcile_sync.
    # strategy_runtime.py is outside only_mutate, so no mutant is constrained by
    # it; in the oracle it would only add a real runtime, a temporary DuckDB and
    # sixty Hypothesis examples to every stats pass.
    'tests/invariants/test_tick_routing.py',
    # WP-15. A state machine that places real orders through both order paths
    # over a DuckDB event store: seconds per run, and minutes of Hypothesis
    # shrinking for every mutant only it would kill. What it adds over
    # tests/invariants/test_gate_decision.py (in the oracle, same window and
    # same fold, in milliseconds) is the audit WRITER in executioner.py, which
    # is not in the mutation scope.
    'tests/invariants/test_turnover_cap_machine.py',
    # Resolves the real Trader through the real Container from the shipped
    # config_defaults/trader.yaml, which mutmut does not copy into its sandbox
    # (also_copy): that is the whole reason. Most of its subjects
    # (Container.resolve, Trader.__init__) are outside the mutation scope, but
    # its risk-limits property exercises RiskLimits.load, which is in it
    # (trader/trading/risk_gate.py). With config_defaults/ copied, this file
    # can join the oracle and the exclusion can go.
    'tests/invariants/test_policy_keys.py',
    # WP-22: state machines over the connection driver on the real stack (a
    # Trader and an IBAIORx over real ib_async and an in-memory gateway). What
    # they constrain is trading_runtime.py and ibreactive.py, neither of which
    # is in only_mutate; every example boots a trader, so listing them would
    # add that cost to each order_lifecycle mutant their setup happens to
    # execute while constraining none of the mutated kernels. The farm tracker
    # they also touch has its own machine in the oracle.
    'tests/invariants/test_reconnect_driver_machine.py',
    'tests/invariants/test_ticker_publication_machine.py',
    # WP-23 (price provenance). The quote path lives in
    # trader/listeners/ibreactive.py, which is outside the mutation scope: no
    # mutant is generated there for these to constrain. Their measure is the
    # package's kill table (named wrong implementations applied by hand).
    'tests/invariants/test_quote_completeness.py',
    'tests/invariants/test_quote_request_leaves_feed.py',
    'tests/invariants/test_snapshot_batch_identity.py',
    # WP-23. Order-level properties through the real Trader on both order paths
    # and through MMR.approve: the '> 0' price readers and the (missing) age
    # check they pin are in trading_runtime.py, executioner.py and sdk.py, all
    # outside the mutation scope, and each example builds a Trader (seconds per
    # mutant if listed). They join the oracle of the pure module when the
    # price selection is extracted (trader/trading/quote_price.py, WP-30).
    'tests/invariants/test_no_quote_is_not_a_price.py',
    'tests/invariants/test_price_has_an_age.py',
    # WP-24 (G98): what Trader._run_order_intent tells a caller when storage
    # fails. Its subject is trading_runtime.py, which is outside the mutation
    # scope, and it says it by sending an order through the whole kernel some
    # 1,000 times (about 27 s). The cost is the reason: every mutant of a kernel
    # function on the order path would pay it, for a file whose statements are
    # about a module that is not mutated.
    'tests/invariants/test_placement_fault_table.py',
    # WP-24 (G76), statements 5 and 6 of test_unreadable_order_history.py where
    # an order path CALLS the gate: every kind of opening order in every way a
    # history read fails, a hundred opens in one outage, an outage that lasts a
    # day. What it constrains is the two call sites, in trading_runtime.py and
    # executioner.py, which are outside the mutation scope; it says it by
    # sending close to six thousand orders through the whole kernel (5,889
    # since the third review of the package, some 1,300 of them as approved
    # proposals through the real proposal store: 180 to 240 s on a machine
    # under heavy load, where the 3,035 orders of before took 45 s), which every
    # mutant of a kernel function on the order path would pay. The gate's half
    # of both statements is in test_unreadable_order_history.py, which IS in
    # the oracle.
    'tests/invariants/test_unreadable_order_history_at_the_broker.py',
    # WP-26: an exhaustive table and a sampled property over journal states,
    # each state built by two or three real trader starts (about 20 s). Its
    # subject - the reservation classifier in trading_runtime.py - is outside
    # the mutation scope; what it reaches inside the scope (the tracker's
    # hydration in order_lifecycle.py) is constrained by
    # tests/invariants/test_stale_checkpoint_release.py, which IS in the oracle.
    'tests/invariants/test_reservation_release_exists.py',
    # WP-28 (non-stock instruments). None of the four constrains a module in
    # only_mutate cheaply enough to run per mutant:
    # drives trader/sdk.py (buy_option / sell_option), which is not mutated.
    'tests/invariants/test_option_order_arguments.py',
    # ~4,300 orders through the whole Trader / executioner / gate stack per run
    # (18 s): the security-type switch it pins sits in trading_runtime.py and
    # executioner.py, outside only_mutate; the CASH exemption inside
    # risk_gate.py is constrained in the oracle by tests/test_risk_gate.py
    # (this file states nothing that needs the exemption: owner decision 18).
    'tests/invariants/test_gates_by_security_type.py',
    # Two state machines over the journaled Trader (a SQLite sidecar per
    # example), one of them a strict xfail: constrains no mutant today.
    'tests/invariants/test_external_position_change_machine.py',
    # Its true-today half (ticks that divide a cent) restates what
    # test_protective_stop.py already kills; the rest are strict xfails and
    # examples that open a DuckDB-backed executor each.
    'tests/invariants/test_stop_price_tick.py',
    # WP-29, the agent surface: these three state properties of the skill helpers
    # (skills/, loaded by path), the CLI's liquidation handler and the SDK's direct
    # order path - none of them a module in only_mutate, so no mutant is theirs to
    # constrain. Their wrong implementations are a hand catalogue (the WP-29 report).
    'tests/invariants/test_helper_order_argv.py',
    'tests/invariants/test_close_all_liquidation.py',
    'tests/invariants/test_sdk_script_is_one_program.py',
    # About the contract DECORATORS (they must not patch the process while a
    # contract is evaluated), which mutmut never mutates: no body mutant can
    # change its answer.
    'tests/invariants/test_contracts_leave_the_process_alone.py',
    # Self-tests of execution_spec.py, which imports nothing from trader/: no mutant can reach it.
    'tests/invariants/test_execution_spec.py',
    # Sequence-level test of orchestration (9,000 cells through the real chokepoint in a booted
    # trader_service): too slow to run per mutant; its teeth are the execution-model kill matrix.
    'tests/invariants/test_execution_chokepoint_table.py',
    # Sequences through the whole booted trader stack: too slow per kernel mutant; its teeth are the kill matrix.
    'tests/invariants/test_execution_path.py',
    # U33 (BUG-10, 2026-12-13): an opening order is judged on every working
    # order the broker reports on its side, and no count of working orders
    # stands between a holding and its exit - both through the real order
    # paths on a durable trader. What it constrains is
    # Trader.aggregate_position_value and Trader.every_working_order in
    # trading_runtime.py, which is outside only_mutate; their wrong versions
    # are applied by hand (63 of them: the unit's kill table). In the oracle
    # its 250-odd placements would be re-run for every mutant of every kernel
    # function an order passes through, which is the reason the
    # through-the-stack files of WP-03 are outside it. Not measured: whether
    # it would kill a mutant of gate_valuation.aggregate_exposure that the
    # two files of that function in the oracle leave alive. Move it in when
    # trading_runtime.py enters only_mutate.
    'tests/invariants/test_concentration_counts_every_order.py',
    # D73 (decision 8, 2026-12-13): what a fill records when its exit rule
    # cannot be kept. Its subject - AutoExecState.apply_fill / _bigint_or_none
    # and kept_close_by_time - IS in only_mutate (auto_executor.py); it is kept
    # out of the oracle for its cost, not its reach: 600-odd examples on a
    # DuckDB file and 100-odd DuckDB-backed executors, about 90 s, which every
    # mutant of auto_executor.py that it covers would pay. Its wrong
    # implementations were applied by hand (the rule bound inside the
    # transaction, both fields dropped when one cannot be kept, the entry
    # refused for its rule: each fails it). Neither it nor
    # tests/test_exit_rule_kept_or_none.py (D71) is in the selection: move both
    # in when the oracle for auto_executor.py is next measured.
    'tests/invariants/test_exit_rule_record.py',
}


# Contracted functions CrossHair cannot analyse, with the reason. The contract
# still runs at runtime and is still pinned by Hypothesis — what is excluded is
# only the SYMBOLIC pass. Any other omission is drift and fails the test below.
#
# The bar for entry here is "CrossHair would report success without having
# checked anything", which is worse than an honest gap: it executes symbolically
# and cannot see through numpy's C implementations, so a function whose entire
# body is array work yields a vacuous green tick.
_CROSSHAIR_EXCLUSIONS = {
    # Takes an ndarray of returns and an arbitrary-length trial vector; every
    # branch runs through numpy reductions and scipy's compiled norm.cdf.
    'trader.simulation.selection_bias.deflated_sharpe',
    # Enumerates C(S, S/2) numpy slicings — symbolically intractable, and the
    # properties that matter (noise -> 0.5, real edge -> low) are statistical
    # rather than per-input, so they are pinned by generated data instead.
    'trader.simulation.selection_bias.pbo_cscv',
    # Tried and rejected by the tool, not by us: CrossHair reaches
    # scipy.stats.norm.ppf and dies inside the compiled ndtri ufunc with
    # "not supported for the input types ... calling expected_max_sharpe(2, 0.5)".
    # That input is fine concretely (it returns 0.367, postcondition holds) — the
    # failure is symbolic values meeting C code, which no rewrite of this
    # function fixes short of reimplementing the inverse normal CDF.
    'trader.simulation.selection_bias.expected_max_sharpe',
    # WP-13. Exactly the bar for entry stated above: under CrossHair,
    # BarSize.to_pandas_freq raises "SystemError: Objects/dictobject.c: bad
    # argument to internal function" for EVERY bar size (its dict display of 21
    # enum-keyed entries; seventeen entries are fine), the conversion's own
    # `except Exception` answers 0.0 - "unknown" - and every path satisfies any
    # contract that allows unknown. A body that answers sixty seconds for every
    # bar size was "confirmed over all paths". The domain is 21 bar sizes and
    # None, so the contract is evaluated for all of it at run time instead
    # (tests/test_signal_contracts.py), and wrong bodies are held to it there.
    'trader.strategy.signal_handoff.bar_interval_seconds',
    # D71 (decision 8). Not the bar above - CrossHair reports nothing at all:
    # it cannot IMPORT trader.strategy.auto_executor ("Could not import your
    # code ... SideEffectDetected: We've blocked a file writing operation":
    # the module imports duckdb_store, whose import of dill probes the
    # temporary directory), so as a target it is NOT-CLEAN whatever its body
    # is. The function is where its unit's brief puts it, beside the one
    # caller (AutoExecState.apply_fill). Its contract runs at every call, and
    # its domain is held by tests/test_exit_rule_kept_or_none.py: the table,
    # the property over generated values, and the property that what is kept
    # is read back by both readers of a holding and compared with any bar.
    # Moving it to a module the checker can import (as WP-11 did for the
    # executor's other pure decisions) makes it a target and ends this entry.
    'trader.strategy.auto_executor.kept_close_by_time',
    # D16 (BUG-45, decision 50). The body of events_for_proposal over lists:
    # its rows are journal events of any shape (TradingEvent from the store,
    # stand-ins in tests), annotated List[Any], and through such a parameter
    # CrossHair explores nothing and confirms everything. The decision it
    # makes for each order id is submission_span - precisely annotated, a
    # TARGET, and a wrong body of it is reported with a counterexample. This
    # function's own contract (a subsequence of the events given, nothing
    # below the lower bound, one submission per order id, everything where a
    # number was never re-used) is evaluated at run time on every call:
    # tests/test_proposal_event_span.py runs it over generated journals and
    # shows it refusing two wrong selections.
    'trader.trading.proposal_outcome._selected_events',
    # D68 (decision 59). The same reason as kept_close_by_time above, and no
    # other: CrossHair cannot IMPORT trader.strategy.auto_executor
    # (SideEffectDetected at the module's import of duckdb_store), so as a
    # target it reports NOT-CLEAN whatever the body is. The function is where
    # its unit's brief puts it, beside its one caller
    # (AutoExecutor._execute_open). Its contract - a gap exactly when a row's
    # size is not finite or the read says it is incomplete - runs at every
    # call, and its whole domain is held by
    # tests/test_executor_position_read_gap.py: the table and the property over
    # generated reads, which state the answer and not only when there is one.
    'trader.strategy.auto_executor.position_read_gap',
}


class TestCrossHairTargetsInSync:
    def test_every_contracted_function_is_symbolically_checked(self):
        """A ``@deal`` contract that CrossHair never runs is decoration."""
        missing = (_deal_contracted_functions() - _crosshair_targets()
                   - _CROSSHAIR_EXCLUSIONS)
        assert not missing, (
            'these @deal-contracted functions are absent from crosshair TARGETS '
            '(add them to scripts/crosshair_check.py, or to _CROSSHAIR_EXCLUSIONS '
            f'here with a reason): {sorted(missing)}'
        )

    def test_no_stale_targets(self):
        """A renamed/removed target makes CrossHair error rather than check —
        it fails closed, but the list should still be truthful."""
        stale = _crosshair_targets() - _deal_contracted_functions()
        assert not stale, (
            'these crosshair TARGETS are no longer @deal-contracted functions: '
            f'{sorted(stale)}'
        )


class TestMutationScopeCoversTheContractedKernel:
    def test_every_contracted_module_is_mutated(self):
        """The contracts are the spec; mutation is what proves the TESTS enforce
        them. A contracted module outside only_mutate is unmeasured."""
        contracted_modules = {
            name.rsplit('.', 1)[0].replace('.', '/') + '.py'
            for name in _deal_contracted_functions()
        }
        missing = contracted_modules - _mutation_scope()
        assert not missing, (
            'these modules hold @deal contracts but are outside mutmut only_mutate '
            f'in pyproject.toml: {sorted(missing)}'
        )

    def test_exit_class_decision_is_in_scope(self):
        """Pinned explicitly: this is the predicate whose absence from the
        mutation scope let a size-triggered backdoor survive the entire suite."""
        assert 'trader/trading/exit_class.py' in _mutation_scope()


class TestMutationOracleIncludesTheSpec:
    """A spec file absent from the oracle does not constrain any mutant.

    This is not hypothetical: adding tests/invariants/test_exit_class.py left the
    exit_class mutation score unchanged at 61.3%, because mutmut only runs the
    hand-listed oracle. Adding the file to `pytest_add_cli_args_test_selection`
    took it to 93.5%. The file existed, passed, and measured nothing.
    """

    def test_every_invariants_file_is_in_the_oracle_or_documented_as_excluded(self):
        spec_files = {
            str(p.relative_to(REPO))
            for p in (REPO / 'tests' / 'invariants').glob('test_*.py')
        }
        missing = spec_files - _mutation_oracle() - _ORACLE_EXCLUSIONS
        assert not missing, (
            'these invariants files are not in the mutmut oracle selection, so no '
            'mutant is constrained by them — add them to '
            'pytest_add_cli_args_test_selection in pyproject.toml, or to '
            f'_ORACLE_EXCLUSIONS here with a reason: {sorted(missing)}'
        )

    def test_oracle_has_no_dangling_entries(self):
        missing = {f for f in _mutation_oracle() if not (REPO / f).exists()}
        assert not missing, f'oracle references nonexistent test files: {sorted(missing)}'

    def test_exclusion_list_has_no_dangling_entries(self):
        """BUG-455. A property file can be switched off by renaming it: pytest
        collects ``test_*.py`` and nothing else. For a file the oracle lists,
        the test above fails when it is gone. For a file on the EXCLUSION list
        nothing did: its entry stayed, naming a file that was no longer there,
        ``test_every_invariants_file_is_in_the_oracle_or_documented_as_excluded``
        subtracted it from a set that no longer held it, and the suite was
        green with the properties never run again."""
        missing = {f for f in _ORACLE_EXCLUSIONS if not (REPO / f).is_file()}
        assert not missing, (
            'the oracle exclusion list names spec files that are not there '
            '(renamed, moved or deleted - their properties are not being run): '
            f'{sorted(missing)}')


def _ty_scopes() -> dict[str, list[str]]:
    """SCOPES read from the real gate module, not re-parsed by hand."""
    import importlib.util
    spec = importlib.util.spec_from_file_location(
        'ty_gate', REPO / 'scripts' / 'ty_gate.py')
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return {name: list(scope['dirs']) for name, scope in mod.SCOPES.items()}


# Modules that place orders, run strategies, or front the trading API. Every one
# must sit in SOME ty scope. Listed as directories so a NEW file appearing in one
# fails this test until someone assigns it a scope — the alternative is a module
# quietly joining the trading path with zero type coverage, which is exactly how
# auto_executor.py (1052 lines, places the live orders), strategy_runtime.py and
# sdk.py sat unchecked until 2026-07-24.
_MUST_BE_TYPE_CHECKED = ['trader/trading', 'trader/strategy', 'trader/rebalance', 'trader/lowfreq_live']


class TestTradingPathIsTypeChecked:
    def test_every_trading_path_module_is_in_a_ty_scope(self):
        covered: list[str] = [d for dirs in _ty_scopes().values() for d in dirs]

        def is_covered(rel: str) -> bool:
            return any(rel == c or rel.startswith(c.rstrip('/') + '/') for c in covered)

        uncovered = sorted(
            str(p.relative_to(REPO))
            for root in _MUST_BE_TYPE_CHECKED
            for p in (REPO / root).rglob('*.py')
            if not p.name.startswith('__')
            and not is_covered(str(p.relative_to(REPO)))
        )
        assert not uncovered, (
            'these trading-path modules are in NO ty scope — add them to SCOPES in '
            f'scripts/ty_gate.py (kernel if clean, advisory otherwise): {uncovered}'
        )

    def test_auto_executor_is_in_the_kernel_scope_at_zero(self):
        """It places the live orders and is type-clean; it must be held at zero,
        not baselined, so a new diagnostic there fails the gate."""
        assert 'trader/strategy/auto_executor.py' in _ty_scopes()['kernel']

    def test_paper_sleeve_order_path_is_in_the_kernel_scope_at_zero(self):
        """trader/rebalance/ and trader/lowfreq_live/ turn a targets file into
        propose->approve orders on a real (paper) IB account. Both were
        type-clean when adopted (2026-09-29), so they are held at ZERO in the
        kernel scope — a new diagnostic there fails the gate, it is never
        baselined away. Pinned as whole directories so a new module in either
        package is covered the moment it appears."""
        kernel = _ty_scopes()['kernel']
        assert 'trader/rebalance/' in kernel
        assert 'trader/lowfreq_live/' in kernel


class TestPaperSleeveOrderPathIsMutationTested:
    """The five modules that decide what the sleeve sells, buys and journals
    must be measured, and the tests that constrain them must be in the oracle
    (a test file outside the oracle constrains no mutant — see the class above)."""

    MODULES = {
        'trader/rebalance/targets.py',
        'trader/rebalance/plan.py',
        'trader/rebalance/propose.py',
        'trader/rebalance/fills.py',
        'trader/lowfreq_live/targets.py',
    }
    ORACLE = {
        'tests/test_rebalance_targets.py',
        'tests/test_rebalance_plan.py',
        'tests/test_rebalance_propose.py',
        'tests/test_rebalance_fills.py',
        'tests/invariants/test_rebalance_sleeve.py',
        'tests/test_lowfreq_live_targets.py',
        'tests/test_rebalance_mutation_kills.py',
        'tests/test_lowfreq_live_mutation_kills.py',
        # U14 (BUG-09): what holds fills.check_journal_current's refusal on an
        # order that has not finished, its text included.
        'tests/test_rebalance_orders_working.py',
    }

    def test_modules_are_in_only_mutate(self):
        missing = self.MODULES - _mutation_scope()
        assert not missing, f'paper-sleeve modules outside mutmut only_mutate: {sorted(missing)}'

    def test_their_tests_are_in_the_oracle(self):
        missing = self.ORACLE - _mutation_oracle()
        assert not missing, f'paper-sleeve test files outside the mutmut oracle: {sorted(missing)}'


# --- the commit hooks run for what they guard (C93: BUG-450, BUG-451) -------
#
# .pre-commit-config.yaml is the repository's only enforcement point (there is
# no CI), and a hook that is not TRIGGERED is a gate that passes because it did
# not run. Nothing above reads that file: the tests of the type gate compare its
# scopes with the tree, never with the hook that decides when the gate runs.

_PRE_COMMIT_CONFIG = REPO / '.pre-commit-config.yaml'


def _pre_commit_hooks() -> dict[str, dict]:
    """Every hook of .pre-commit-config.yaml by id, as written."""
    import yaml
    config = yaml.safe_load(_PRE_COMMIT_CONFIG.read_text())
    hooks = {hook['id']: hook
             for repo in config['repos'] for hook in repo['hooks']}
    assert hooks, 'no hook found in .pre-commit-config.yaml'
    return hooks


def _hook_is_triggered_by(hook: dict, rel_path: str) -> bool:
    """pre-commit's own rule for `files` / `exclude`: a SEARCH of each pattern
    in the path relative to the repository (pre_commit.commands.run.Classifier:
    `include_re.search(name) and not exclude_re.search(name)`; the defaults are
    '' - everything - and '^$' - nothing)."""
    return (re.search(hook.get('files', ''), rel_path) is not None
            and re.search(hook.get('exclude', '^$'), rel_path) is None)


def _ty_gate_module():
    import importlib.util
    spec = importlib.util.spec_from_file_location(
        'ty_gate_for_hook_wiring', REPO / 'scripts' / 'ty_gate.py')
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def _paths_the_type_gate_checks() -> dict[str, list[str]]:
    """Per scope of the gate: each file it names, every Python file under each
    directory it names, and - a file that does not exist yet is the one the
    trigger is for - a new module directly in, and one level below, each
    directory."""
    out: dict[str, list[str]] = {}
    for name, scope in _ty_gate_module().SCOPES.items():
        paths: list[str] = []
        for entry in scope['dirs']:
            if entry.endswith('.py'):
                assert (REPO / entry).is_file(), f'{entry}: a ty scope names a file that is not there'
                paths.append(entry)
                continue
            root = REPO / entry
            assert root.is_dir(), f'{entry}: a ty scope names a directory that is not there'
            found = sorted(str(p.relative_to(REPO)) for p in root.rglob('*.py'))
            assert found, f'{entry}: a ty scope names a directory with no Python file'
            paths += found
            paths += [entry.rstrip('/') + '/a_module_added_tomorrow.py',
                      entry.rstrip('/') + '/a_package_added_tomorrow/module.py']
        out[name] = paths
    return out


class TestTypeGateHookRunsForEveryPathTheGateChecks:
    """BUG-450. The type gate checks two scopes; the commit hook that runs it
    had a hand-written trigger of its own (trading, data, simulation, strategy,
    sdk.py), and seventeen files the gate holds to its rules were outside it:
    the rebalancer (11) and the paper-sleeve code (4), both held at ZERO
    diagnostics, and trader/config.py and trader/container.py, which decide
    which account and mode a process acts on. A commit touching only those
    skipped the hook and a new type error was committed unchecked."""

    def test_every_path_in_a_scope_of_the_gate_triggers_the_hook(self):
        hook = _pre_commit_hooks()['ty-gate']
        missed = {
            scope: [p for p in paths if not _hook_is_triggered_by(hook, p)]
            for scope, paths in _paths_the_type_gate_checks().items()
        }
        missed = {scope: paths for scope, paths in missed.items() if paths}
        assert not missed, (
            'the type gate checks these paths and a commit that touches only '
            'them does not run it - widen `files` of the ty-gate hook in '
            f'.pre-commit-config.yaml: {missed}')

    def test_the_gate_itself_and_its_baselines_trigger_the_hook(self):
        """An edit to the gate's script or to a baseline is the edit most able
        to loosen the gate; it is re-validated by the gate it changes."""
        hook = _pre_commit_hooks()['ty-gate']
        gate = _ty_gate_module()
        own = ['scripts/ty_gate.py'] + sorted(
            str(pathlib.Path(scope['baseline']).relative_to(gate.REPO))
            for scope in gate.SCOPES.values())
        missed = [p for p in own if not _hook_is_triggered_by(hook, p)]
        assert not missed, f'the ty-gate hook is not triggered by {missed}'

    def test_the_hook_still_runs_the_gate_at_commit(self):
        """What the trigger is for is as it was: the entry, the stage, and that
        the gate is handed no file names (it decides what it checks)."""
        hook = _pre_commit_hooks()['ty-gate']
        assert hook['entry'] == 'uv run python scripts/ty_gate.py'
        assert hook['stages'] == ['pre-commit']
        assert hook['pass_filenames'] is False
        assert 'exclude' not in hook
        assert 'always_run' not in hook


import pytest  # noqa: E402  (appended block; the file's import list is left alone)

# `pre-commit run [hook-id] [options]` as a document gives it. A token ends at
# the first character a command line would not hold (a backtick, a quote, a
# bracket), so the sentence around the command is not read as part of it.
_PRE_COMMIT_RUN = re.compile(r'pre-commit run((?:[ \t]+[A-Za-z0-9_./=-]+)*)')
_OPTIONS_WITH_A_VALUE = {'--hook-stage', '-c', '--config', '-s', '--source',
                         '-o', '--origin', '--from-ref', '--to-ref'}

# The four places that state the command for the symbolic check. Two are
# documents, which no fix unit edits: their line is handed to the closing step
# and pinned below as a strict expected failure until it is made.
_PLACES_THAT_GIVE_THE_CROSSHAIR_COMMAND = {
    '.pre-commit-config.yaml',
    'scripts/crosshair_check.py',
    'CLAUDE.md',
    'skills/mmr-verification/SKILL.md',
}
_DOCUMENT_LINES_HANDED_TO_THE_CLOSING_STEP = ('CLAUDE.md', 'skills/mmr-verification/SKILL.md')


def _files_that_may_give_a_pre_commit_command() -> list[pathlib.Path]:
    found = [_PRE_COMMIT_CONFIG, *REPO.glob('*.md')]
    for root, pattern in (('docs', '*.md'), ('skills', '*.md'),
                          ('tests/invariants', '*.md'),
                          ('scripts', '*.py'), ('scripts', '*.sh')):
        found += (REPO / root).rglob(pattern)
    return sorted(set(found))


def _documented_pre_commit_commands() -> list[dict]:
    """Every `pre-commit run ...` the repository's documents, scripts and the
    hook configuration's own comments give: where, the hook it names (None =
    every hook of the stage), the stage it runs and whether it carries
    --all-files."""
    commands: list[dict] = []
    for path in _files_that_may_give_a_pre_commit_command():
        for number, line in enumerate(path.read_text().splitlines(), 1):
            for match in _PRE_COMMIT_RUN.finditer(line):
                tokens = [t.rstrip('.,;:') for t in match.group(1).split()]
                hook_id, stage, takes_value = None, 'pre-commit', None
                for token in tokens:
                    if takes_value is not None:
                        if takes_value == '--hook-stage':
                            stage = token
                        takes_value = None
                    elif token in _OPTIONS_WITH_A_VALUE:
                        takes_value = token
                    elif token == '--files':
                        break                       # the rest are file names
                    elif not token.startswith('-') and hook_id is None:
                        hook_id = token
                commands.append({
                    'where': f'{path.relative_to(REPO)}:{number}',
                    'file': str(path.relative_to(REPO)),
                    'hook': hook_id, 'stage': stage,
                    'all_files': '--all-files' in tokens or '-a' in tokens,
                })
    return commands


def _is_a_manual_hook_that_takes_no_file_names(hook: dict) -> bool:
    return 'manual' in hook.get('stages', []) and hook.get('pass_filenames') is False


def _documented_runs_of_a_manual_hook() -> list[dict]:
    hooks = _pre_commit_hooks()
    return [c for c in _documented_pre_commit_commands()
            if c['hook'] in hooks
            and _is_a_manual_hook_that_takes_no_file_names(hooks[c['hook']])]


class TestTheDocumentedCrossHairCommandRunsCrossHair:
    """BUG-451. CLAUDE.md, the verification skill, the check's own script and
    the hook's comment give `pre-commit run crosshair-check --hook-stage manual`
    as the way to run the symbolic check of the contracted kernel. The hook
    took no file names and had no `always_run`, so with nothing staged
    pre-commit (4.7.0, commands/run.py) printed `(no files to check)Skipped`
    and ended with 0: the gate passed because it did not run. With something
    staged it ran, but a run given neither --all-files nor --files first sets
    every unstaged change aside - the check was not of the files being
    edited."""

    def test_every_manual_hook_that_takes_no_file_names_always_runs(self):
        """A hook that is handed no file names and has no `files` to match is
        skipped when nothing is staged, unless it says `always_run`. For a hook
        somebody runs by hand, "nothing staged" is the ordinary case."""
        manual = {hook_id: hook for hook_id, hook in _pre_commit_hooks().items()
                  if _is_a_manual_hook_that_takes_no_file_names(hook)}
        assert 'crosshair-check' in manual, 'the crosshair hook is no longer a manual hook: re-read this test'
        skipped = sorted(h for h, hook in manual.items() if hook.get('always_run') is not True)
        assert not skipped, (
            'these manual-stage hooks take no file names and lack `always_run: '
            'true`: run by hand on a clean tree they are skipped and pre-commit '
            f'reports success: {skipped}')

    def test_crosshair_stays_a_manual_gate(self):
        """The gate itself is as it was: the same command, and the manual stage
        only - `always_run` must not put tens of seconds per function on every
        commit."""
        hook = _pre_commit_hooks()['crosshair-check']
        assert hook['entry'] == 'uv run python scripts/crosshair_check.py'
        assert hook['stages'] == ['manual']
        assert hook['pass_filenames'] is False
        assert 'files' not in hook

    def test_every_documented_pre_commit_command_names_a_hook_of_its_stage(self):
        """A document that names a hook that does not exist, or runs one in a
        stage it does not have, gives a command that checks nothing."""
        hooks = _pre_commit_hooks()
        commands = _documented_pre_commit_commands()
        places = {c['file'] for c in commands}
        assert _PLACES_THAT_GIVE_THE_CROSSHAIR_COMMAND <= places, (
            'the search for documented pre-commit commands no longer finds the '
            f'places known to give one: {sorted(_PLACES_THAT_GIVE_THE_CROSSHAIR_COMMAND - places)}')
        wrong = []
        for command in commands:
            if command['hook'] is None:
                continue
            hook = hooks.get(command['hook'])
            if hook is None:
                wrong.append(f"{command['where']}: no hook `{command['hook']}`")
            elif command['stage'] not in hook.get('stages', [command['stage']]):
                wrong.append(f"{command['where']}: hook `{command['hook']}` has stages "
                             f"{hook['stages']}, the command runs stage `{command['stage']}`")
        assert not wrong, f'documented pre-commit commands that run nothing: {wrong}'

    def test_a_documented_run_of_a_manual_hook_checks_the_working_tree(self):
        """Without --all-files (or --files) pre-commit sets the unstaged changes
        aside for the length of the run: the symbolic check would be of the
        last staged state, not of the function just edited."""
        runs = [c for c in _documented_runs_of_a_manual_hook()
                if c['file'] not in _DOCUMENT_LINES_HANDED_TO_THE_CLOSING_STEP]
        assert {c['file'] for c in runs} >= (
            _PLACES_THAT_GIVE_THE_CROSSHAIR_COMMAND
            - set(_DOCUMENT_LINES_HANDED_TO_THE_CLOSING_STEP))
        without = [c['where'] for c in runs if not c['all_files']]
        assert not without, (
            'these give the command for a manual hook without --all-files: '
            f'{without}')

    @pytest.mark.parametrize('document', [
        pytest.param(name, marks=pytest.mark.xfail(strict=True, reason=(
            'BUG-451 (C93): the document still gives the command without '
            '--all-files. No fix unit edits a document; the line is handed to '
            'the closing step. Remove this marker in the commit that edits it.')))
        for name in _DOCUMENT_LINES_HANDED_TO_THE_CLOSING_STEP])
    def test_the_documents_give_the_command_with_all_files(self, document):
        runs = [c for c in _documented_runs_of_a_manual_hook() if c['file'] == document]
        assert runs, f'{document} no longer gives the command: re-read this test'
        without = [c['where'] for c in runs if not c['all_files']]
        assert not without, (
            'these give the command for a manual hook without --all-files: '
            f'{without}')
