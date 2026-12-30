#!/usr/bin/env python3
"""Symbolic-execution gate: run CrossHair over the deal-contracted pure kernel.

CrossHair reads the ``deal`` ``@pre`` / ``@post`` / ``@ensure`` / ``@raises``
contracts on a function and tries to find a concrete input that satisfies the
preconditions yet violates a postcondition (or raises an undeclared exception).
On these small, referentially-transparent kernel helpers it explores far more of
the input space than Hypothesis's random sampling: it walks execution paths
symbolically via the z3 SMT solver, so it reaches the pathological float corners
(denormal underflow, inf) that sampling almost never hits. This is how we found
the ``price * multiplier`` underflow → ``ZeroDivisionError`` in
``_floor_shares_for_notional``.

It is NOT a proof. Each condition runs under ``--per_condition_timeout``, so a
clean result means "no counterexample found within the budget", not "no
counterexample exists" — paths can be left unexplored when the solver runs out
of time. Stronger than sampling on this code; weaker than verification.

TARGETS are only the genuinely pure, contracted functions. The stateful
entry points — ``PositionSizer.compute`` (reads config + portfolio/liquidity
state), the ``ProposalStore`` methods (DuckDB I/O) — are deliberately NOT here;
only their extracted pure sub-parts are contracted and checked.

Usage:
    uv run python scripts/crosshair_check.py                  # all targets
    uv run python scripts/crosshair_check.py --timeout 30     # per-condition cap (s)
    uv run python scripts/crosshair_check.py order_math       # filter by substring

Exit code: 0 if every target is clean, 1 if any target is not clean
(counterexample found or tool error). Wired into .pre-commit-config.yaml as a
MANUAL-stage hook — CrossHair is too slow (tens of seconds/function) to run on
every commit, so it does not block ``git commit``. Invoke deliberately with:

    uv run pre-commit run crosshair-check --hook-stage manual --all-files

(``--all-files`` checks the working tree: without it the tool sets unstaged
changes aside for the length of the run. The hook carries ``always_run``, so
the command runs this script also when nothing is staged.)

`crosshair` is dev-only (in the `dev` extra); run via `uv run`.
"""
from __future__ import annotations

import argparse
import os
import subprocess
import sys

# The deal-contracted pure kernel functions, in kernel order. Keep in sync with
# the @deal decorators in the source modules (and the tests that exercise them).
#
# An entry may be a bare dotted name (uses --timeout) or a (name, seconds) pair
# capping that one target. The cap is a WALL-CLOCK decision, not a statement
# that the target is less important: CrossHair's per-condition timeout is a
# budget it will always spend, and a function containing a loop over a symbolic
# integer explores paths without bound. protective_stop_plan's cent step-down
# is exactly that shape — clean in 43s at 10s/condition, still running after 18
# MINUTES at 30. A gate that takes 20 minutes is a gate nobody runs.
TARGETS = [
    "trader.trading.exit_class.reduces_exposure",
    "trader.trading.order_structure.structural_rejection",
    ("trader.trading.protective_stop.protective_stop_plan", 10),
    "trader.trading.order_split.split_order",
    "trader.trading.order_math.reducible_quantity",
    "trader.trading.order_math.order_notional",
    "trader.trading.order_math.whole_shares_for_notional",
    "trader.trading.order_math._floor_shares_for_notional",
    "trader.trading.position_sizing._confidence_scale",
    "trader.trading.position_sizing._volatility_multiplier",
    "trader.trading.position_sizing.compute_atr",
    "trader.simulation.selection_bias.infer_periods_per_year",
    "trader.simulation.signal_eval.ic_t_statistic",
    "trader.simulation.signal_eval.newey_west_variance",
    "trader.simulation.signal_eval.periods_needed_for_significance",
    "trader.simulation.panel.target_positions",
    "trader.simulation.panel.rebalance_orders",
    "trader.simulation.panel.apply_no_trade_band",
    "trader.simulation.panel.buffered_membership",
    "trader.simulation.panel.gross_exposure",
    "trader.simulation.panel.normalise_weights",
    "trader.simulation.walk_forward.plan_fold_offsets",
    "trader.simulation.walk_forward.pick_best",
    "trader.simulation.walk_forward.selection_stability",
    "trader.simulation.signal_combine.combined_ic_estimate",
    "trader.data.fundamentals.is_knowable_at",
    "trader.data.fundamentals.latest_known",
    "trader.data.fundamentals.reporting_lag_days",
    "trader.data.fundamentals.safe_ratio",
    "trader.data.bar_quality.is_test_ticker",
    "trader.data.bar_quality.explained_by_split",
    "trader.data.bar_quality.price_spikes",
    "trader.data.bar_quality.check_bar",
    ("trader.data.bar_quality.check_series", 10),
    ("trader.data.bar_quality.spacing_findings", 10),
    ("trader.data.bar_quality.unexplained_jumps", 10),
    ("trader.data.adjustment_seams.basis_verdict", 10),
    "trader.data.running_total.is_running_total",
    "trader.data.running_total.own_volume",
    "trader.data.split_morning.opens_apart",
    "trader.data.split_morning.divided_twice",
    "trader.data.proposal_transitions.is_known_status",
    "trader.data.proposal_transitions.is_valid_transition",
    # WP-01: the placement chokepoint's two pure decisions. The scalar targets
    # (disqualifies, is_blocking, working_quantity) are where the symbolic
    # search is strongest: is_blocking and working_quantity are confirmed over
    # all paths, and each wrong implementation of the three from the
    # assessment's catalogues is found within the default budget (0-40 s).
    # Through a Mapping, CrossHair realizes the element strings at .split()
    # and no longer sees a vocabulary bug in record_refusal (it still finds
    # an empty record being authorised); the vocabulary is checked on
    # disqualifies instead. On reserved_capacity it finds sum-for-max, the
    # last order only and a group summed (41-91 s); a type-3 group treated as
    # blocking it finds on is_blocking.
    "trader.trading.gate_evidence.disqualifies",
    "trader.trading.gate_evidence.record_refusal",
    "trader.trading.reduction_capacity.is_blocking",
    "trader.trading.reduction_capacity.working_quantity",
    "trader.trading.reduction_capacity.reserved_capacity",
    # D47 (owner decision 20): which instruments hold working exits larger
    # than the position. Report only - it decides nothing about an order.
    ("trader.trading.reduction_capacity.exits_exceeding_position", 20),
    # D36 (owner decision 4): the quantity a cancelled exit is put back for -
    # never above the position, never above what was left of it, None only
    # for a position that cannot be read. It takes numbers and one string
    # that is compared with two literals; a body without the minimum is found
    # at once (tried when the unit was built).
    "trader.trading.reduction_capacity.restorable_quantity",
    # WP-04. Both take only booleans and numbers and are CONFIRMED over all
    # paths (not merely "no counterexample in the budget"); the text-level
    # comparison beside them is deliberately not contracted, because CrossHair
    # cannot explore string equality and reported a deleted condition clean.
    "trader.trading.proposal_authorization.size_approved",
    "trader.trading.proposal_authorization.proposal_authorizes",
    "trader.trading.resize_plan.resize_plan",
    "trader.trading.gate_valuation.opening_valuation",
    "trader.trading.gate_valuation.tier_valuation",
    "trader.trading.gate_valuation.aggregate_exposure",
    "trader.trading.base_amount.local_amount",
    "trader.trading.base_amount.shares_for_base_amount",
    # WP-06 (2026-12-10). Listed because every contracted function must be, and capped
    # because the budget is spent in full: a clean result on these two is WEAK evidence.
    # Both normalise the side with .upper() before any float work, and CrossHair does not
    # get past that within this budget - it reported no counterexample for nine of ten
    # seeded mutants of them. Their contracts are enforced at runtime and each is shown
    # to refuse a wrong answer in tests/test_proposal_contracts.py.
    ("trader.trading.proposal.exit_geometry_errors", 10),
    ("trader.trading.proposal.protective_trigger_error", 10),
    # U32 (BUG-44): the price a MARKET entry's legs are judged against, for
    # propose and for the server. Floats only, no text before the float work.
    "trader.trading.proposal.market_entry_reference",
    "trader.trading.base_currency.to_base",
    "trader.data.proposal_expiry.proposal_ttl",
    "trader.data.proposal_expiry.is_expired",
    # WP-11 (2026-12-10): the executor's pure decisions. submission_outcome,
    # approval_reached and emergency_reduction_quantity are confirmed over all
    # paths in seconds. The others take text, floats or unbounded tuples and
    # spend their whole per-condition budget, so they are capped.
    ("trader.trading.signal_decision.decide", 10),
    "trader.trading.submission_outcome.submission_outcome",
    ("trader.trading.submission_outcome.classify_submission", 10),
    ("trader.trading.submission_outcome.deferral_text", 10),
    "trader.trading.submission_outcome.approval_reached",
    ("trader.trading.submission_outcome.predates_process", 10),
    ("trader.trading.submission_outcome.never_submitted_verdict", 10),
    ("trader.trading.emergency_quantity.emergency_inventory", 10),
    "trader.trading.emergency_quantity.emergency_reduction_quantity",
    # WP-13, strategy runtime hand-off. The numeric admission of a signal that
    # crossed the callback-worker pipe, and three scalar decisions of the
    # signal -> SignalWork mapping. Each target is the CONTRACTED twin of a
    # plain function the live path runs (see the two modules' docstrings). Its
    # contract states the VALUE the decision returns, not only its type:
    # CrossHair finds the counterexample when the plain function returns one
    # more than a stated count, a doubled whole number, a number that lost its
    # sign, an envelope with a conId dropped, added or out of order, or admits
    # a NaN. tests/test_signal_contracts.py holds the same wrong bodies to the
    # same contracts at run time, so that a contract cannot go soft unnoticed
    # between two runs of this script.
    #
    # NOT here, on purpose:
    #  * signal_handoff.bar_interval_seconds. Under CrossHair
    #    BarSize.to_pandas_freq raises SystemError (its dict display of 21
    #    enum-keyed entries; a limit of the checker), the conversion's own
    #    `except` turns that into 0.0, and every path is then confirmed
    #    whatever the body computes - a wrong body that answers 60 seconds for
    #    every bar size was reported clean. It is in _CROSSHAIR_EXCLUSIONS
    #    (tests/test_verification_wiring.py); its domain is finite and the
    #    contract is evaluated for all of it in tests/test_signal_contracts.py.
    #  * the whole-payload codec functions and build_signal_work, which carry
    #    no contract: a symbolic checker cannot construct a payload that passes
    #    the shape check, nor a strategy context, and would report them clean
    #    without having examined them.
    "trader.trading.signal_codec.is_finite_number",
    "trader.trading.signal_codec.first_non_finite",
    "trader.strategy.signal_handoff.stated_number",
    ("trader.strategy.signal_handoff.stated_count", 10),
    ("trader.strategy.signal_handoff.declared_conids", 10),
    # WP-15: the risk gate. coerce_limit: a limit that gets through is finite,
    # not negative, at most 1 when a fraction, of its field's type.
    # gate_decision: an approved open implies every limit held on inputs that
    # were read and are finite (three conditions, ~20 s each).
    "trader.trading.gate_decision.coerce_limit",
    "trader.trading.gate_decision.gate_decision",
    # WP-15, after review: the five checks gate_decision is made of, each on
    # its own. When the decision was one function, the review seeded six
    # defects into it and ran this budget: one was reported. The search spent
    # its 20 s on the first checks and never reached concentration or
    # turnover, so a clean result said nothing about them. Each check is now
    # contracted and searched alone - it refuses exactly when its fact does
    # not hold, and only a refusal carries a reason - and fifteen defects
    # seeded one at a time into the checks (isfinite guards removed, a cap that
    # forgets the order being judged, a limit that never binds, a history that
    # was not read taken as empty, ...) are each reported NOT-CLEAN on their
    # own check at 20 s per condition.
    # KNOW WHAT EACH ENTRY COVERS. CrossHair does not report a callee's failed
    # postcondition against its caller, so a defect INSIDE a check shows on
    # the check's entry and not on gate_decision's: all fifteen are clean
    # there, by design. The gate_decision entry covers the composition - that
    # the decision stops at the first refusal and approves only on all five
    # facts. Of eight defects seeded into the composition itself, six are
    # reported at this budget; a check dropped from the END of the sequence
    # (order rate, turnover) is not, and is held by tests instead
    # (tests/test_gate_decision_kills.py, tests/invariants/test_gate_decision.py).
    # The matrix, with timings, is in the WP-15 report.
    "trader.trading.gate_decision.open_orders_check",
    "trader.trading.gate_decision.daily_loss_check",
    "trader.trading.gate_decision.concentration_check",
    "trader.trading.gate_decision.order_rate_check",
    "trader.trading.gate_decision.turnover_check",
    # D86 (decision 27 (4)): the account-wide ceiling on opening orders per
    # hour - refuses exactly when the ceiling is on and reached or its count
    # was not read; records nothing while it is off.
    "trader.trading.gate_decision.account_order_rate_check",
    # WP-14. What this run covers is narrow, and worth knowing: the parameters
    # are unannotated and the body tests `action not in {'BUY', 'SELL'}`, a
    # set, which CrossHair cannot solve a symbolic string through. Measured by
    # running it on deliberately wrong contracts: it explores the REFUSALS and
    # reports an exception type that is not declared (ValueError taken out of
    # deal.raises: a counterexample within a second). It reaches neither the
    # accepting path nor the unscoped one, and it does not evaluate deal.reason:
    # a quantity clause no scope can satisfy, an unscoped-form clause turned
    # upside down and a refusal clause that justifies the wrong scopes are all
    # reported clean. Those are covered by tests instead
    # (tests/test_reservation_write_failure.py: a 47,520-point grid against an
    # independent statement of the rule, every clause of the contract against
    # the wrong result it names, the refusal clause in both directions, and the
    # contracted function against its own body over 8,232 scopes).
    ("trader.data.server_order_journal._reservation_metadata", 10),
    # WP-16. Capped, and weaker than it looks: the argument is a mapping of
    # arbitrary values, and within any budget tried (up to 60 s a condition)
    # CrossHair explores snapshots of one key - it finds a missing close
    # fallback in seconds and does not find the close returned in place of a
    # last trade, which needs two keys. tests/test_rebalance_contracts.py runs
    # each postcondition against those wrong answers directly.
    ("trader.rebalance.sdk_gateway.price_from_snapshot", 10),
    "trader.trading.service_identity.normalise_mode",
    # Ten postconditions over two symbolic mappings, 10 s each (about two minutes
    # for the target). That finds the gross wrong variants - both accounts or
    # both ports swapped, the paper flag constant, another default mode. It is
    # NOT the net for the account rule: at this budget it reports nothing for a
    # rule that selects the LIVE account in paper mode when the paper account is
    # missing, nor for one that lets a YAML ib_account beat IB_ACCOUNT (two
    # independent measurements; the second rule also at 40 s per condition).
    # Those are held by examples, and by properties that compare the function
    # with the rule as it was written inline: tests/test_identity_precedence.py
    # (sections 8b and 9) and tests/invariants/test_service_identity.py.
    ("trader.trading.service_identity.resolve_identity", 10),
    "trader.trading.supervision_policy.restart_decision",
    # WP-25. is_lock_contention takes the error TEXT so that the symbolic pass
    # has something to vary (CrossHair only builds BaseException() with no
    # message); with one of the two words dropped it reports 'conflict' /
    # 'lock' as the counterexample inside the default budget. backoff_delays
    # loops over a symbolic attempt count, so it is capped like the others of
    # that shape; every wrong schedule tried is found inside 10 s.
    "trader.data.lock_retry.is_lock_contention",
    ("trader.data.lock_retry.backoff_delays", 10),
    # WP-17: the fill-pairing arithmetic of the PnL ledger. What an OK from
    # this gate means differs from target to target, so it was measured: one
    # defect at a time seeded into a copy of the module, this gate's command
    # run on the function at this budget (20 s per condition). The defects are
    # the 37 of SEEDED_DEFECTS in tests/test_fill_pairing_contracts.py, where
    # each is refused by the function's own contract on an ordinary call.
    # (No word in double quotes and no closing square bracket anywhere in
    # this comment: the wiring test reads this list up to the first closing
    # bracket, and every double-quoted word in it as a target.)
    #
    # WHAT CROSSHAIR SAYS ABOUT ONE DEFECT IS NOT A FIXED FACT. The budget is
    # wall-clock, so what is explored inside it depends on the machine and on
    # what else the machine is doing. The same defects were measured five
    # times with the same command: by the package (2026-12-11, load average
    # 40 to 80), by its reviewer (load 18 to 40), by the follow-up
    # (2026-12-14, load 26 to 67; 102 runs, 3 to 5 of every defect of the
    # three steps), by the follow-up's verifier (the same day, load 21 to
    # 74; 63 runs: every one of the 37 once, the rows of the table below two
    # to four times) and by a second follow-up (the same day, load 36 to 70;
    # 12 runs, the two rows of closed_against_lot only). Inside one
    # measurement a verdict repeated itself run after run, with two
    # exceptions that the table shows (5/8 and 3/4). Between measurements
    # seven verdicts differ, in both directions:
    #
    #                              package  reviewer   follow-up  verifier   second
    #   closed_against_lot
    #     half the PnL             clean    found 4/4  clean 5/5  clean 4/4  clean 4/4
    #     one and a half times
    #       the PnL                clean    .          clean 3/3  found 4/4  found 5/8
    #   extended_lot
    #     the higher of the two
    #       prices as the basis    clean    found 4/4  found 5/5  found 2/2  .
    #     the basis unchanged      found    .          clean 3/3  clean 2/2  .
    #     the new fill's price     found    .          clean 3/3  clean 2/2  .
    #   merged_exit
    #     at its latest partial    found    clean 3/4  clean 5/5  clean 2/2  .
    #     at its first partial     found    clean 2/2  clean 5/5  clean 2/2  .
    #   (a dot: no verdict on record from that measurement - the reviewer
    #   ran 23 of the defects and reported four verdicts as different and no
    #   others, the second follow-up ran two rows. found 5/8: found in five
    #   runs of eight and not in the other three, minutes apart on one
    #   machine.)
    #
    # So the conclusions are drawn per KIND of defect, from what the
    # measurements have in common.
    #
    #   Found in every run that was made of them, 20 defects:
    #     the row readers and summed_pnl, all 10 - zero, a boolean, infinity
    #       read as a quantity; the unset sentinel, an unproven price, zero,
    #       twice the price given read as a price; the PnL of a merged
    #       partial ignored, subtracted, or an unknown one passed over
    #     the SHARES, all 6 - the shares bought missing from a lot; the
    #       shares of a partial missing from an exit; a close with no cap,
    #       with half of a partial sell closed, with the lot left as it was
    #       (whatever the fill, and for a partial close only)
    #     the UNKNOWN PRICES, all 3 - an unknown fill price leaving the old
    #       basis; an unpriced partial leaving the exit price standing; an
    #       unknown price given a PnL of zero
    #     the SIGN of realized PnL, flipped
    #
    #   Found in some runs and not in others, or in none, 17 defects:
    #     the ARITHMETIC of extended_lot, 6 - the basis a plain mean, with
    #       swapped weights, one part in a million too high (found by the
    #       package and in every run of the follow-up and of its verifier);
    #       unchanged, the new fill's price, the higher of the two prices
    #       (the table above)
    #     the ARITHMETIC of merged_exit, 5 - the exit priced at the plain
    #       mean of its partials, one part in a million too high (found by
    #       the package and in every run of the follow-up and of its
    #       verifier); at its latest partial, at its first (the table); at
    #       its larger partial (found in none of the measurements above, in
    #       at least five runs, nor at 60 s)
    #     the AMOUNT of realized PnL in closed_against_lot, 6 - half of it,
    #       one and a half times it (the table); the PnL of the whole
    #       oversized fill, always zero, one part in a million too high
    #       (found in none of the measurements above, in at least five runs
    #       of each - which is what this comment said of one and a half
    #       times the PnL after four clean runs, one measurement before it
    #       was found in four runs of four); a cent a share skimmed off
    #       (found, but through the SIGN: a sale at the basis that loses,
    #       with both prices zero)
    #
    # So an OK on extended_lot, merged_exit and closed_against_lot says that
    # their shares and their unknown prices are right, and for
    # closed_against_lot the sign of realized PnL. For the basis of a lot,
    # the price of a merged exit and the AMOUNT of realized PnL an OK is WEAK
    # evidence: a defect there is found in one run and not in the next - on
    # another machine, under another load, and for one and a half times the
    # PnL in runs minutes apart on one machine. It is not no evidence
    # either. Runs have produced counterexamples to the statement that the
    # PnL is the proceeds less the cost removed, which an earlier version of
    # this comment said no seed had produced:
    #   half the PnL (the reviewer's runs)
    #     closed_against_lot(999750062482381.0, 4001.5,
    #                        999750062482380.0, 0.75)
    #   one and a half times the PnL (the verifier's runs, then the second
    #   follow-up's: the same sale, 4000 below a basis of about 1e15)
    #     closed_against_lot(1000000000000000.0, 1000000000000000.0,
    #                        1000000000000000.0, 999999999996000.0)
    #     closed_against_lot(1000000000000000.0, 999999999999999.5,
    #                        1000000000000000.0, 999999999995999.5)
    # and one to the statement that a lot keeps its cost, with the higher of
    # the two prices as the basis (the follow-up's runs):
    #     extended_lot(1.0, 3.0, 500000000000001.0, 1.0)
    # What carries the basis, the exit price and the amount does not depend
    # on the machine: the contract when it runs and the books of the ledger
    # (both held defect by defect beside SEEDED_DEFECTS, with these
    # counterexamples pinned, PINNED_COUNTEREXAMPLES), the spec
    # (tests/invariants/test_fill_pairing.py) and the mutation score.
    #
    # The docstring of trader/data/fill_pairing.py (WHAT THEY DO NOT SAY)
    # still gives the verdicts of the first measurement as if they were
    # fixed. Where it and this comment differ, this comment is the later one.
    #
    # _paired is listed because it carries a contract and every contracted
    # function has to be a target (tests/test_verification_wiring.py) - NOT
    # because this gate checks its loop. It runs over a symbolic list of rows
    # and CrossHair barely gets in. Six defects seeded in the loop, 20 s per
    # condition (2026-12-11, measured once: what is said above about a
    # verdict on one defect holds for these too):
    #   found   unmatched sells counted twice (one SELL row shows it)
    #   clean   a new lot holding twice the shares bought - which ONE BUY row
    #           turns into a PostContractError at runtime
    #   clean   an add that doubles what it adds; a trade that reports the
    #           shares sold instead of the shares closed; a sell that leaves
    #           the lot as it was - two rows each at runtime
    #   clean   unmatched sells not counted - which the contract cannot see at
    #           all: it only holds that count between zero and the SELL rows
    # So an OK on _paired does not say the loop is right, not even for
    # one-row ledgers. What the loop is held to (the books balance) is carried
    # by the check that runs on every call and by Hypothesis
    # (tests/invariants/test_fill_pairing.py, tests/test_fill_pairing_contracts.py).
    "trader.data.fill_pairing.fill_price_or_none",
    "trader.data.fill_pairing.fill_quantity_or_none",
    "trader.data.fill_pairing.extended_lot",
    "trader.data.fill_pairing.closed_against_lot",
    "trader.data.fill_pairing.merged_exit",
    "trader.data.fill_pairing.summed_pnl",
    "trader.data.fill_pairing._paired",
    # Gateway recovery (2026-12-11): is the gateway logged out of IBKR with its
    # API port up, and may the watchdog restart it. Capped at 10 s a condition
    # (about two minutes for the eight). CrossHair is deep on the record and
    # integer decisions here - it found 20 of the 22 defects planted when the
    # module was designed - and shallow on the two text functions,
    # statement_of and parse: the two it missed (held rounded up; parse
    # skipping the one-story rule) are pinned by the properties in
    # tests/invariants/test_gateway_recovery.py and by the shared list of
    # damaged statements in tests/gateway_statements.py.
    ("trader.trading.gateway_recovery.assess", 10),
    ("trader.trading.gateway_recovery.continues", 10),
    ("trader.trading.gateway_recovery.statement_of", 10),
    ("trader.trading.gateway_recovery.render", 10),
    ("trader.trading.gateway_recovery.parse", 10),
    ("trader.trading.gateway_recovery.effective_policy", 10),
    ("trader.trading.gateway_recovery.watchdog_step", 10),
    ("trader.trading.gateway_recovery.watchdog_gate", 10),
    # U26 (BUG-01): what the direct order path hands the concentration check -
    # the larger of its old figure and opening_valuation's, and nothing where
    # either has none. KNOW WHAT THIS ENTRY COVERS. Thirteen wrong bodies were
    # seeded one at a time and searched at this budget (20 s a condition).
    # Eleven are reported NOT-CLEAN: the old figure alone (the defect), the
    # rule alone, the smaller of the two, the close tried before the last
    # trade, the multiplier or the abs() dropped from the old figure, an
    # unevaluable rule taken as zero, the finiteness guard removed, the
    # caller's limit asked of the rule in place of the built order's, a
    # missing old figure taken as nothing to compare, a guess reported beside
    # "not evaluable". Two are reported clean. A walk of the quote that SKIPS
    # the last trade has a counterexample (the side unset, a last trade above
    # the close, a usable limit below both) and it is not found in the budget.
    # A walk that reads the marketable side ONLY has none: it is only ever too
    # cautious ("not evaluable"), and the contract states the harm - never
    # below either figure - not the exact value. Those two, and any body that
    # over-values, are held by tests/test_direct_opening_valuation.py, which
    # fails for each of the thirteen.
    "trader.trading.gate_valuation.direct_opening_valuation",
    # D67 (BUG-155, owner decision 72): the position an OPENING order is
    # valued against - unknown (None) exactly when a position row of the
    # instrument states no size, and otherwise the sizes added as the exit
    # classifier adds them. KNOW WHAT THIS ENTRY COVERS. Sixteen wrong bodies
    # were seeded one at a time and searched at this budget (20 s a
    # condition). Fourteen are reported NOT-CLEAN, each with its
    # counterexample: the size-less row skipped (the defect), NaN for a
    # missing size, a zero row taken for a missing one, unknown only when
    # every row or only when the last row is missing, unknown for no rows at
    # all, a sum that starts from one, subtracts, drops the last row, keeps
    # only the last row, adds sizes without their sign, counts a zero row as
    # one share or reads NaN as flat, and math.fsum (which RAISES on an
    # infinity beside its opposite: the function is deal.safe). Two are
    # reported clean: the builtin sum() and the rows added from the last to
    # the first. Both are the right sum in another ORDER of rounding - they
    # differ from the classifier's figure in the last place, for sizes like
    # 1e16, 1.0, -1e16 - and the search does not construct such a list in the
    # budget. Those two are held by tests/test_opening_position.py, which
    # fails for each of the sixteen.
    "trader.trading.gate_valuation.opening_position",
    # D114 (decision 77): the one rule for a stock or option that names no
    # exchange. The contract states the harm - a US listing or a US-dollar
    # instrument never leaves SMART, and the answer is never a third venue;
    # that anything ELSE goes to its listing exchange (not SMART for all) is
    # held by tests/test_route_agreement.py, cell by cell.
    "trader.common.ib_compat.blank_exchange_route",
    # D84 (decision 26): a filter rule that cannot read the field it judges.
    # The contract states the rule from both sides (no rule of any kind ->
    # readable; a described contract -> readable; a configured kind whose
    # field is blank -> a reason). Its venue clause shares one helper with
    # the body, so "a router read as a listing venue" is held by
    # tests/test_filter_unreadable_identity.py, whose table is written out.
    "trader.trading.trading_filter.unreadable_identity",
    # U28 (BUG-24): the order that closes a position, or none. A size that is
    # not a finite, non-zero number plans nothing (NaN used to read as a
    # short and pass the clamp: BUY, for any quantity); otherwise the side
    # reduces and the quantity is never above what is held. The 3,000-case
    # differential against the inline arithmetic it replaces, and the
    # positions-read guard beside it, are tests/invariants/test_close_order.py.
    "trader.trading.close_order.close_order",
    # Fix unit D23 (owner decision 14a, BUG-86): which rules an OPEN is decided
    # under, from the executor's own mode and what the trader states. Takes a
    # mapping of text and booleans; capped like the other text-taking targets.
    ("trader.trading.signal_decision.opening_rules", 10),
    # D05 (decision 1, BUG-62): may the operator retire a reservation the
    # broker has not confirmed ended? Booleans and two small counts: the search
    # covers the domain. Its postconditions are the release's safety - accepted
    # implies a complete view; no live observation unless the broker's own
    # final word already settles; beside a journal-only row, this trader's
    # client id AND a successful open-order read; no session Trade or working
    # order - and "with no journal-only row, the rule as it stood".
    "trader.trading.reservation_release.operator_settlement_refusal",
    # Fix unit C22 (BUG-426): the figure the position cap is asked about for
    # the opening part of a position-crossing order - the one counted, and
    # never less than the part itself. Three floats, no text.
    "trader.trading.gate_valuation.opening_part_exposure",
    # D123 (decision 70). Capped: the arguments are sequences of journal rows
    # (a ten-field record with two dates), so each condition is a search over
    # rows. Three planted defects were each found inside the budget (the first
    # row dropped; every matched row returned; the two sides of a ticker
    # netted). The check that USES them is held by tests
    # (tests/test_rebalance_fills.py::TestUnjournaledFills and
    # tests/test_rebalance_exact_journal_check.py), not by this pass.
    ("trader.rebalance.fills.unjournaled_fills", 10),
    ("trader.rebalance.fills.missing_by_ticker", 10),
    # Fix unit D27 (owner decision 15, BUG-90 / BUG-28): what a trader.yaml
    # states that nothing understands. usable_threshold - a float exactly for
    # a finite number >= 0 that is not a boolean - is what the approver tier
    # compares with; held_findings is the two policy values as a Trader holds
    # them. The two functions that take text of any length (config_findings
    # over a document, refusal_text over key names) are capped; their tables
    # and properties are tests/test_config_findings.py.
    "trader.trading.config_findings.usable_threshold",
    "trader.trading.config_findings.held_findings",
    ("trader.trading.config_findings.refusal_text", 10),
    ("trader.trading.config_findings.config_findings", 10),
    # D09 (decision 18, BUG-85 the trader's half): does the journal prove an
    # intent's claim ended with no order sent? The contract is complete - five
    # clauses, one answer per input: never without a durable read, never beside
    # a reserved order on either row, never for "no claim", only for a row that
    # ended REJECTED or RETRYABLE, and always then. Text in two tuples: capped.
    ("trader.trading.submission_outcome.claim_never_sent", 10),
    # D125 (decision 44, BUG-19): a journaled fill counted in today's shares.
    # Capped like the two above, for the same reason: the arguments are
    # sequences of journal rows and a mapping of stored split rows (any value
    # in any field), so each condition is a search over rows. What a split
    # does to a quantity is held by tests/test_rebalance_splits.py against
    # exact rational arithmetic, and the wrong implementations tried there.
    ("trader.rebalance.splits.unusable_split", 10),
    ("trader.rebalance.splits.split_adjusted_holdings", 10),
    ("trader.rebalance.splits.split_dates", 10),
    # Fix unit D58 (owner decision 7, BUG-64): what makes a quote usable for an
    # opening. opening_quote_gap - None exactly when the quote was received
    # within the bound, after any recorded loss, is reported LIVE and reports
    # no halt - takes floats, a small integer and optionals: its postconditions
    # are the six clauses, one each. max_age_seconds is the setting's validator
    # (a number of seconds from 1 to 86400, or ValueError).
    "trader.trading.quote_usability.opening_quote_gap",
    "trader.trading.quote_usability.max_age_seconds",
    # Cluster L (2026-12-23): what a price of 1 makes one unit worth where IB
    # quotes in hundredths. A value that is too low lets an opening past the
    # gate, so: never lowered but by a magnifier IB uses, and never to nothing.
    "trader.trading.price_units.checked_money_multiplier",
    # The owner's decision of 2026-12-25: what a currency the account holds none
    # of is worth to an opening, by its pair with the dollar. A rate turned
    # upside down makes a million yen a hundred, and passes every gate.
    "trader.trading.pair_rate.checked_rate_to_base",
    "trader.trading.pair_rate.checked_base_per_dollar",
    # The owner's decision of 2026-12-27: what a called LLM may lose with what it
    # opens. A quantity that is too large is a loss beyond the limit, and with a
    # stop close to the entry a position beyond the account.
    "trader.triggers.risk_budget.loss_at_stop",
    "trader.triggers.risk_budget.largest_quantity",
    "trader.triggers.risk_budget.chance_needed",
    # D16 (BUG-45, owner decision 50): which rows of ONE order number are one
    # submission's - from its own ORDER_SUBMITTED row (else from the first
    # row) up to the next submission row that is not its own. The decision
    # proposal_outcome.events_for_proposal makes for each order id of a
    # proposal; the function that groups journal events around it
    # (_selected_events) takes events of any shape and is excluded in
    # tests/test_verification_wiring.py, with the reason.
    "trader.trading.proposal_outcome.submission_span",
    # Fix unit D37 (owner decision 12, BUG-34): who an order is - (client id,
    # order id) when it has an API order id, ('permId', permanent id) when it
    # has none, nothing otherwise - and whether a client placed it. The
    # parameters are what a broker record can carry (a whole number, a float,
    # text, nothing); the postconditions are the rule, clause by clause.
    "trader.trading.order_identity._whole",
    "trader.trading.order_identity.has_api_order_id",
    "trader.trading.order_identity._names_a_client",
    "trader.trading.order_identity._names_an_order",
    "trader.trading.order_identity.order_identity",
    "trader.trading.order_identity.placed_by",
    # D06 (decision 1, BUG-62 the executor's half): may the operator release a
    # protective stop the broker has not reported on this connection? The
    # contract is complete - six clauses that an acceptance implies (a
    # PROTECTIVE intent, both views complete, every row marked False, the
    # trader's own client id, a stated fill from 0 to the holding) and their
    # converse - so each input admits exactly one of accepted and refused. A
    # tuple of optional booleans and two floats: capped.
    ("trader.trading.submission_outcome.stop_release_refusal", 10),
    # D64 (BUG-23 / BUG-24, owner decision 11): which read `close` believes -
    # the portfolio row's size when it is a finite number other than zero,
    # otherwise the positions read's when that is one, otherwise none. Two
    # optional floats in, so the postconditions are checked over NaN, the
    # infinities, both zeros and None on either side.
    "trader.trading.close_order.close_source",
    # Totals per currency (decision 51, BUG-58): the `portfolio` header's
    # lines, the currency an instrument's fills are in, and the ledger's
    # buckets per (strategy, currency). Report code - no order path reads
    # any of them. The ledger takes conId -> currency as a MAPPING: handed a
    # callable, CrossHair answered with one that names two currencies for one
    # conId on successive calls, which no bucket can be checked against.
    "trader.data.currency_totals.book_totals",
    "trader.data.currency_totals.fill_currency",
    ("trader.data.currency_totals.ledger_by_currency", 30),
    # D15 (BUG-117 / BUG-118, owner decision 64): where an executor intent's
    # status may go. A status that has ended is never replaced by one that has
    # not; the answer is always the stored or the requested status; no status
    # asked for keeps the stored one. Two strings in, one out: capped like the
    # other text-taking targets (the nine statuses, pair by pair, are a table
    # in tests/test_execution_intents_rules.py).
    ("trader.strategy.execution_intents.next_status", 10),
    # D10 (owner decisions 18 and 19; BUG-85, BUG-41): what the trader's
    # journal proves about an executor intent that has no broker order. Never
    # anything but unproven unless the claim ended REJECTED or RETRYABLE
    # with no reserved order and no order is shown; the two exact answers
    # (never sent, resume) are stated clause by clause. Two strings in:
    # capped like the other text-taking targets (the whole table is in
    # tests/test_open_resolved_by_the_traders_journal.py and, as properties,
    # in tests/invariants/test_submission_outcome.py).
    ("trader.trading.submission_outcome.trader_proof", 10),
    # D24 (owner decision 2; BUG-63): whose the executor's holdings are. The
    # verdict over the two stores' markers against the account the trader
    # states: a mismatch exactly when something outstanding belongs to
    # another account, never with nothing outstanding, nothing decided on
    # an unreadable marker. Text and tuples in: capped (the whole table is
    # written out in tests/test_executor_account_verdict.py).
    ("trader.trading.executor_account.readable_account", 10),
    ("trader.trading.executor_account.store_account", 10),
    ("trader.trading.executor_account.store_verdict", 10),
    ("trader.trading.executor_account.account_verdict", 10),
    # D24, after its review: what the trader's journal names for the unmarked
    # stores' outstanding state is asked of ALL of it together (read store by
    # store, a holding of the stated account beside a stale intent of another
    # was a mismatch on the holding's own account), and a record with no
    # account in it is no record.
    ("trader.trading.executor_account.journal_record", 10),
    ("trader.trading.executor_account.names_one_other", 10),
    # D79 (owner decision 6; BUG-01, BUG-02, BUG-77): a direct order that
    # contradicts itself. Which of the two contradictions a request carries -
    # each named exactly when the order builder's own test of it holds - and
    # the words: none for no contradiction, one sentence or note for each, and
    # no word a reply is filed by in any of them. Text out (and, for the
    # notes, a currency in): capped like the other text-taking targets; the
    # whole table of contradictions against the builder's branches, and the
    # texts over generated values, are tests/test_direct_order_contradictions.py.
    ("trader.trading.direct_order_request.contradictions", 10),
    ("trader.trading.direct_order_request.refusal_text", 10),
    ("trader.trading.direct_order_request.reading_notes", 10),
    # W3 (the owner's answer of 2026-12-16; D87's contracts, owner decision 27,
    # BUG-26): the owner an opening is counted under by the risk gate. The
    # reference the reservation will build - a label that names a request is
    # sent as written, any other is cut by bytes, never through a character,
    # and ends with the id of its request - and the owner read back from it:
    # a name, never empty, and order_owner of what the reservation builds.
    # Text in and text out (encode / decode of symbolic strings): capped like
    # the other text-taking targets; the labels of one to four bytes a
    # character, the bare delimiter and what no reference can be built from
    # are tests/test_owner_label_contracts.py.
    ("trader.trading.order_reference.checked_broker_reference", 10),
    ("trader.trading.order_reference.checked_stamped_owner", 10),
    # W1, revision R2 (the owner's answer 2 of 2026-12-18, "Compare with
    # expected size"): is the broker's position report for an instrument
    # behind this service's own fills? The size last told, a signed gap, when
    # the latest own fill was counted and when the gap last moved. The
    # contracts state the arithmetic: after an own fill the gap is the gap
    # that stood plus the fill, the fill is the latest, and the report is
    # behind until the bound after it wherever the gap is not nothing; after
    # a position message the gap is the gap that stood less the change of the
    # size told, a size that repeats changes nothing, the picture holds the
    # size told and - a message being no fill - the report is behind exactly
    # where the gap is not nothing inside the bound of the latest own fill;
    # the question an order asks answers an instant if and only if the size
    # told is not the size the fills explain and an own fill is that young.
    # Floats under a NamedTuple with a tolerance (abs / max): the sizes,
    # quantities and clocks are bounded in the preconditions so the search
    # stays in magnitudes a position can have, and the bound is one the clock
    # can tell from nothing (CrossHair found a clock at 2**33 with a bound of
    # 1e-70, which vanishes when it is added). The six measured message
    # orders, own fills that went opposite ways, a report one fill behind, a
    # trade made elsewhere and the sizes that cannot be read are
    # tests/test_position_picture_kernel.py.
    # The caps are 60 s, above the default. Check of the checker: the four
    # wrong rules a review put in place of the plain twins - a question that
    # never says the report is behind, a message that ends the state at any
    # new size, a fill that is never waited for, a fill counted with the
    # wrong sign - passed every clause of the first contracts; planted in
    # copies of the module, CrossHair names each of them at 60 s a condition
    # - but one run over the second, made while the machine was busy (a load
    # average near 30, a ten-minute test run of this revision beside it),
    # ended without naming it, and the run after it, on a quieter machine,
    # named it: 60 s is no margin under load.
    # Run these with `scripts/crosshair_check.py position_picture --timeout
    # 60`; at the default the run is the 20 s one. (No bare word in double
    # quotes in this list's comments: tests/test_verification_wiring.py
    # reads every such word as a target.)
    ("trader.trading.position_picture.checked_after_own_fill", 60),
    ("trader.trading.position_picture.checked_after_position_message", 60),
    ("trader.trading.position_picture.checked_behind_until", 60),
    # currency_day (2026-12-27): what the daily-loss check judges when a currency was traded. The clauses: with no own
    # currency trade the figure is IBKR's and no entry comes into being; a trade alone changes nothing that is judged; what is
    # judged is never better than IBKR's figure without the purchases in it, never better at all where the account's worth is
    # not known, and never better than that worth bears out. The measured evening and the simulated market are
    # tests/test_currency_day.py.
    ("trader.trading.currency_day.checked_after_figures", 60),
    ("trader.trading.currency_day.checked_after_trade", 60),
    ("trader.trading.currency_day.checked_judged", 60),
    # pair_holding (2026-12-28): what is held of a currency pair, by the own fills. IBKR's word or the record's and nothing else;
    # IBKR's where an order is in doubt; and what is held by IBKR's word is held, on that side and no less of it, unless its word
    # is what the own orders after some moment add up to. tests/test_pair_holding.py has the measured rows.
    ("trader.trading.pair_holding.checked_held", 60),
    # price_steps (2026-12-28): which prices an instrument has. Nothing is said against a price without a schedule that has a step
    # for it, and what is named instead is around it and one step wide. IBKR's schedules are in tests/test_price_steps.py.
    ("trader.trading.price_steps.checked_between", 60),
]


def check(target: str, timeout: int) -> tuple[int, str]:
    # PYTHONINTMAXSTRDIGITS: realizing a symbolic float can make z3 hand back an
    # exact rational whose numerator has thousands of digits, and CrossHair
    # stringifies it — which trips CPython's 4300-digit int/str guard and crashes
    # the checker with a ValueError. That reads as NOT-CLEAN (this gate fails
    # closed), i.e. a tooling limit would look like a contract violation. Raising
    # the limit only affects int-to-string conversion inside the checker; it does
    # not weaken any check. Hit by protective_stop.protective_stop_plan, whose
    # domain includes broker-supplied prices near the float maximum.
    env = {**os.environ, "PYTHONINTMAXSTRDIGITS": "1000000"}
    proc = subprocess.run(
        [sys.executable, "-m", "crosshair", "check", target,
         "--per_condition_timeout", str(timeout)],
        capture_output=True, text=True, env=env,
    )
    return proc.returncode, (proc.stdout + proc.stderr).strip()


def main() -> int:
    ap = argparse.ArgumentParser(description="Run CrossHair over the contracted kernel.")
    ap.add_argument("--timeout", type=int, default=20,
                    help="per-condition timeout in seconds (default 20)")
    ap.add_argument("filters", nargs="*",
                    help="only run targets whose dotted name contains one of these substrings")
    args = ap.parse_args()

    resolved = [(t, args.timeout) if isinstance(t, str) else (t[0], min(t[1], args.timeout))
                for t in TARGETS]
    targets = [(name, cap) for name, cap in resolved
               if not args.filters or any(f in name for f in args.filters)]
    if not targets:
        print("crosshair_check: no targets matched filters", file=sys.stderr)
        return 1

    not_clean = 0
    for t, cap in targets:
        rc, out = check(t, cap)
        if rc == 0:
            print(f"OK    {t}")
        else:
            not_clean += 1
            print(f"NOT-CLEAN  {t}  (crosshair exit {rc})")
            for line in out.splitlines():
                print(f"    {line}")

    print(f"\ncrosshair: {len(targets)} target(s) checked, {not_clean} not clean")
    return 1 if not_clean else 0


if __name__ == "__main__":
    raise SystemExit(main())
