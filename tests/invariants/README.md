# tests/invariants — the human-owned spec

This directory is the Stage-1 "small spec, large implementation" layer: a
compact set of properties that state what the trading system **must** do,
independent of how any implementation happens to do it. The implementation is
large and machine-written; this spec is small and human-owned. When the two
disagree, the spec wins by default.

**What is here today (added 2026-12-20; counted on the commit `32b84941`).**
98 test files, from which pytest collects 13,434 tests at the default tier,
and two modules that are part of the specification without being test files:
`execution_spec.py`, the judge of the order-placement path, and
`order_paths_world.py`, the world three of the property files run in. The
words "compact" and "small" above are of July 2026 and are left as written:
at the start of the December 2026 verification (the commit `bb948829`,
2026-12-09) the directory held 25 test files. What has not changed is whose
it is. What these properties do and do not show - the method, the state of
every gate with the tree and the date of its last run, and the limits - is in
`docs/VERIFICATION_2026-12.md`; the manual of the execution model, whose
specification lives here, is `docs/EXECUTION_MODEL.md`; the record of every
repair is `docs/REMEDIATION_2026-12.md`.
Not every property here holds of the code today. A property that found a
defect which has not been repaired is pinned as a strict expected failure
(policy 2, below): on that commit, 149 of the collected tests, in 26 of the
files. A pin states what is wanted and that it is not so yet.

## Policy (binding on agents and humans alike)

1. **Agents must not modify existing properties to make an implementation
   pass.** Weakening a property — loosening a bound, narrowing a generator,
   deleting an assertion, adding an `assume()` that dodges the failing region —
   requires explicit human review and sign-off. An agent that believes a
   property is wrong must say so in its report and leave the property intact.

2. **A failing property is a finding, not an obstacle.** If a property uncovers
   a real bug, do not weaken the property. Mark the property
   `xfail(strict=True)` with a reason naming the bug, list the bug in the
   report's concerns, and fix the implementation in a separate change. The
   `strict=True` makes the xfail expire loudly the moment the bug is fixed.

3. **Every counterexample Hypothesis finds becomes a pinned regression test
   before the fix lands.** Shrunk counterexamples get promoted to named,
   deterministic test cases (e.g. the BRK.A case in `test_order_notional.py`)
   so the exact failure can never silently return — even if the property is
   later reorganised.

4. **Properties assert what is TRUE and DOCUMENTED.** The spec here mirrors
   documented behaviour (docstrings, CLAUDE.md, module headers) — for example
   the proposal transition table is written out literally in
   `test_proposal_machine.py` rather than imported from the implementation,
   so a change to the implementation's table cannot silently rewrite the spec
   into a tautology.

5. **Tolerant comparisons where the docs promise tolerance.** Sizing amounts
   are rounded to cents and have documented floors/clips, so monotonicity
   properties use small epsilons rather than strict inequalities. A property
   must not be *stricter* than the documented contract either — that produces
   noise that trains people to ignore this directory.

6. **A property may only be revised through the four-point protocol below.**
   Occasionally a property turns out to be wrong rather than the code: most
   often because it is unsatisfiable, or because it contradicts another
   property in this directory. That is a real category and it needs a route,
   or the pressure to "just adjust the test" finds an unofficial one. The
   route requires the agent to supply evidence a human can check in seconds,
   and to reduce the judgement call to a single sentence.


## Name the harm, not the mechanism

A property is a hypothesis about what the system must do. The useful ones are
as WEAK as they can be while still forbidding the harm: they constrain the
outcome and stay silent about how any implementation reaches it. Michael
Bennett's razor puts it as *explanations should be no more specific than
necessary*, on the grounds that a less specific statement contradicts fewer
possibilities (M. T. Bennett, [The Optimal Choice of Hypothesis Is the Weakest, Not the
Shortest](https://arxiv.org/abs/2301.12987), AGI 2023,
doi:10.1007/978-3-031-33469-6_5). Note that weak is not
short: "all things are blue crabs" is brief and maximally specific.

**Working rule.** Any invariant mentioning a string constant, an exact float
relation, or a specific call is a candidate for being too strong. Ask what
harm the property exists to prevent, and assert that.

Over-specification is not a tidiness problem. It has two failure modes, and
this directory has produced both:

| Symptom | What it means | Example |
|---|---|---|
| The property fails against CORRECT code | It is unsatisfiable, or contradicts another property | `reduce + open == qty` could only be satisfied by overselling, which the same file forbids |
| The property breaks whenever benign behaviour is added, or is quietly false | It enumerates instances where it should name a category | An approved order "carries no `skipped:` except `zero-notional`" was already false for forex, and had never fired |

Both were found by machinery rather than by reading, and it is worth knowing
which machinery finds which:

- **Contracts and CrossHair detect over-specification.** A property that is too
  strong fails against a correct implementation, which is exactly what a
  `deal` postcondition firing on correct code means.
- **Mutation testing detects under-specification.** A property that is too weak
  lets mutants live.

The target sits between them. That also gives the equivalent-mutant ledger in
`scripts/run_mutation.sh` a better reading than "mutmut noise": it is a record
of DELIBERATE weakness, the dimensions where the spec is correctly silent (log
text, `approved=False` versus `None`, a boundary whose branches compute the
same value).

**A safety property is not an exception to this.** It should be strong about
the harm and weak about everything else, which is the weakest form that still
forbids the harm. "Never oversell" names a harm and says nothing about
mechanism. `checks['daily_loss'] == 'skipped:not-evaluable'` names a mechanism.

**Where the razor stops.** Bennett maximises the probability that a hypothesis
generalises, counting tasks under a uniform distribution. This system is not
optimising that. It minimises expected HARM, and the harm here is wildly
asymmetric: refusing an exit is catastrophic, refusing an open costs an
opportunity. That asymmetry is why fail-closed exists, and it is not something
weakness maximisation can express. Use the razor on descriptive properties
(what the code does); keep consequence-weighting for normative ones (what it
must never do).

## Revising a property: the four-point protocol

The spec guard (`scripts/invariants_guard.py`) stops an agent changing a
property and its implementation in one commit. It does not stop an agent
persuading a human to accept a bad revision across two commits. The guard is
mechanical; this protocol is what makes the review real.

An agent proposing a revision MUST supply all four. The human only has to judge
the fourth.

1. **The counterexample, as runnable values.** Not a description. The concrete
   inputs that break the property.

2. **A falsification the reviewer can run in seconds.** Output, not argument.
   Something that demonstrates the old form cannot hold, ideally by showing
   there is no implementation that satisfies it rather than that this one does
   not.

3. **What the new form still catches.** Everything the old one did, or an
   explicit list of what it no longer catches.

4. **What is now allowed that was not.** One sentence, in units the reviewer
   cares about. THIS is the line to judge. If it is acceptable, the revision is
   sound. If it is not, the answer is to change the design, not to restore an
   unsatisfiable property.

If a revision cannot produce point 2, it is not a revision. It is a weakening,
and policy 1 applies.

### Worked example (2026-07-27, `test_order_split.py`)

The conservation property was written as exact float equality:

```python
assert plan.reduce_qty + plan.open_qty == qty
```

1. **Counterexample:** `held = -1.2890519581908961`, `BUY 513.7350762451457`,
   found by the `deal` postcondition under Hypothesis.

2. **Falsification:** with the reduction pinned to the full position
   (`1.2890519581908961`), no float value of `open_qty` within 6 ULP in either
   direction makes the halves sum to the request. The only way to reach exact
   equality is to let the reduction grow to `1.289051958190953`, which is
   LARGER than the position being closed. That is an oversell, and this same
   file already pins "the reduction never exceeds the position it claims to
   reduce". The old property did not merely fail to hold; it contradicted a
   more important property beside it.

3. **Still caught:** everything. Summing to MORE than the request is now
   refused with no tolerance at all, which is the direction that invents
   exposure out of rounding.

4. **Newly allowed:** a split may lose up to one ULP of the request (about
   1.1e-13 shares on a 513-share order). It may not gain any.

Point 4 was the whole review. The revision was accepted on that sentence.

### What the guard reads (added 2026-12-20)

Written from `scripts/invariants_guard.py` as it is on that day. The
paragraph that opens this section names one of the guard's rules and is left
as written. The guard has checked the commit message for the four points
since the day the protocol was written (2026-07-28). Since 2026-12-14 it
also reads git in one fixed form on every machine, holds a module of the
specification that is not a test file to a rule of its own, and takes a
property file that is renamed out of collection to be deleted. It runs at two
stages of every commit, as two hooks of `.pre-commit-config.yaml`:

- **At the commit (`invariants-guard`).** A commit that stages any file under
  `tests/invariants/` together with any file under `trader/` is refused:
  split it. A file counts as a file of this directory if it WAS one before
  the commit. A deletion counts, and so does a file that is renamed or moved
  out, whatever it is called afterwards.
- **At the commit message (`invariants-revision-evidence`).** A commit that
  removes lines of the spec is a revision. It is refused unless its message
  holds all four of `Counterexample:`, `Falsification:`, `Still caught:` and
  `Newly allowed:`. The guard checks that the four words are there. Whether
  what follows them is true is the reviewer's to judge, and point 4 is still
  the line to judge.

What counts as a removed line:

- **In a test file** - and in every other file of this directory, this
  README included: a removed or changed line that does not begin with `#`
  and holds one of `assert`, `def test`, `@given`, `@settings`,
  `@_SETTINGS`, `st.`, `assume(` or `xfail`. Changing a line is removing it.
  A comment, a blank line and reworded prose that holds none of those words
  are not counted. A commit that only adds lines to such a file is never
  asked.
- **In a judge** - a Python module of this directory that is not a test
  file; today `execution_spec.py` and `order_paths_world.py` - every removed
  or changed line of CODE, on top of the rule above. A judge's rules are
  conditions, arithmetic and literal tables, and none of that looks like an
  assertion. A line that is still there as text and is no longer the line of
  code it was (inside a string now, or the continuation of another line)
  counts too. A judge that is renamed or deleted is every line of it
  removed. The commit that makes a judge unreadable (it can no longer be
  split into tokens) is asked for the argument whatever it adds.
- **A test file renamed to a name pytest does not collect** (anything but
  `test_*.py`), or moved out of the directory, is deleted: every property
  line it held is a removed line. A rename from one `test_*.py` name to
  another inside the directory, with no line changed, is no revision.

What the guard does not see is what an ADDED line does to the lines that are
kept. Adding to the spec has to stay cheap, so new lines alone are never
asked for the argument - and a line added above a rule can switch the rule
off or loosen it. In a judge that is held by the review of the diff, line by
line. A rule that is switched off also fails the judge's own tests
(`test_execution_spec.py`); one that is loosened fails nothing there, and is
caught only where a seeded defect of the execution model's kill matrix turns
on what was loosened (`docs/EXECUTION_MODEL.md`, section 9).

**The overrides are the owner's**, for a deliberate act: `ALLOW_SPEC_REVISION=1`
skips the check of the message, and `ALLOW_INVARIANTS_IMPL=1` skips both
stages. The hooks are local (`uv run python scripts/install_git_hooks.py`
installs them in a clone) and `git commit --no-verify` goes around them: the
guard is review hygiene, not a security control.

**A pin is removed in a commit of its own.** Policy 2 marks a property that
found a bug `xfail(strict=True)`. The marker comes off only when the bug is
fixed, and it has to: once the fix is in, the pinned property passes where it
is expected to fail, and that is a failure of the suite until the marker
goes. The guard refuses a commit that holds both a file of this directory
and a file under `trader/`, so the fix and the removal of a pin that lives
here are two commits; and a line that holds `xfail` is removed, so the second
one carries the four points. The commit `fef1ba19` (2026-12-14) is one to
copy. It takes the pins off nine sequences of `test_execution_path.py` whose
findings merged repairs had closed, and keeps every sequence as the
regression test of its fix; its fourth point reads "Newly allowed: nothing.
Nine sequences that were allowed to say one pinned thing are now allowed to
say none." A pin is never deleted together with its property, reworded into
passing, or turned into a skip.

**A new test file here** is entered in the mutation oracle
(`pytest_add_cli_args_test_selection` in `pyproject.toml`) or, with its
reason, in `_ORACLE_EXCLUSIONS` of `tests/test_verification_wiring.py`: that
test fails otherwise.

## Contents

| File | Invariant of record |
|------|---------------------|
| `test_approved_order.py` | The IB placement chokepoint accepts only an `ApprovedOrder`, which only `mint_approved_order` can construct, so a path that never met the gate cannot build the argument. |
| `test_auto_execute_decision.py` | Auto-execution arming: kill switch, live double-arm, RUNNING/paper_only, per-bar dedup, cooldown, stale-bar gate. Closes are never gated. |
| `test_exit_class.py` | The exit-class decision: direction-aware, not size-clamped; an order that reduces the live position is never refusable. |
| `test_gate_properties.py` | RiskGate: approval implies no failed check; not-evaluable critical inputs refuse opens naming the missing datum; exit-class orders are never refusable by gates; rate limit counts ORDER_SUBMITTED only. |
| `test_manifest.py` | The strategy manifest is an OPENS-ONLY envelope: allowed conids, direction and per-strategy turnover may refuse an ENTRY, but must be structurally incapable of blocking an exit. |
| `test_order_notional.py` | `whole_shares_for_notional` never returns a quantity whose notional exceeds the sized amount; refuses (never 0, never bump-to-1). An unvaluable order is distinguishable from a $0 one, and a float sentinel is never mistaken for a price. |
| `test_order_split.py` | A position-crossing order decomposes into an unrefusable reduction and a gated remainder; the halves never exceed the request; the reduction never exceeds the position. |
| `test_order_structure.py` | Structural refusals before IB: non-positive or non-finite quantity, bad action, priced order type with no price. Applies to exits too. |
| `test_proposal_gate_split.py` | No opening quantity survives `require_proposal_approval`, at any size from any position, AND a reduction is never blocked. One resolver answers "how much of this opens exposure" for every gate. |
| `test_proposal_machine.py` | Proposal state machine: exactly the documented transition table; terminal rows immutable (status, metadata, deletion-without-force); proposals are born PENDING. |
| `test_protective_stop.py` | The disaster stop never oversells and never sits at or above entry. |
| `test_rebalance_sleeve.py` | The paper-sleeve rebalancer (`trader.rebalance`, `trader.lowfreq_live`): a plan never sells more than the sleeve holds, nor shares held outside the sleeve, and every sell reduces the live broker position; buys never exceed sleeve cash plus the plan's own sale proceeds; written targets always load through the reader (positive weights, exact decimal sum ≤ 1); propose mirrors the plan or creates nothing; a journaled fill is always a finite, side-signed quantity. Pins bugs A (NaN fill receipts journaled) and B (a NaN journal row crashing every later plan). |
| `test_reduction_coordination.py` | Physical reduction coordination at the chokepoint (distinct from the gates above, which never refuse an exit): an exit with no competing reservation is always placed as requested; an exit may displace only working reductions of its own owner class (a strategy is its own class, every operator path is one class); when another owner's working reduction claims the shares, the exit is refused `DEFERRED` before any cancel is sent and that order is left working, and a partial claim clamps the exit around it. |
| `test_sizing_properties.py` | PositionSizer: amount respects every active cap; ATR↑ ⇒ size non-increasing; confidence↑ ⇒ size non-decreasing; amount ≥ 0; degenerate spread configs never crash. |
| `execution_spec.py` | Not a test file: the executable specification of the order-placement path, as a judge. It imports the standard library and nothing else, and is shown three things: what a caller asked, what the broker's socket received and the broker holds, and what the caller was told. I1–I12 and the chokepoint rule, each a harm: exposure nobody authorised or the gate was not shown; a book that can fill past what was held and authorised; a position that cannot be left; a malformed, misrouted or duplicate order; an answer that is false; protection removed, missing or lost; a failure nobody sees; a gate that refuses everything. |
| `test_execution_spec.py` | That judge, tested on itself (no production code runs): every clause of every rule has a hand-made trace that produces exactly it and a neighbour that produces nothing; the envelope survives every fill; the policy table, the list of causes and how an answer is read are restated row for row; a place where a verdict can be said cannot be added, renamed or dropped around those teeth. |
| `test_execution_path.py` | The order path itself in front of that judge: short sequences of caller actions and broker events run through production's own trader stack on the simulated gateway (`tests/execution_model/`), every one of them on production's own event table (`EventStore` on a DuckDB file of the world's own; the harness's in-memory table is never used here, and a test holds the file to that). At least one green sequence per rule, each saying why it is not vacuous (an open is refused on both paths in every world that refuses one; with no readable quote and no approver tier, a MARKET open on either path and a short through the approve path do not reach the broker, and the real risk gate approves nothing for them — the direct-path short is FN-D; a short is covered the way a long is sold); one intent refused before the journal, asked again and placed exactly once; and each place where the unmodified code is known to leave the specification (FN-A … FN-M, FN-T, FN-V, FN-W) as its sequence under a strict `xfail` that forgives nothing but its own pinned verdicts — to the number, to the instrument, to what the caller was told, and to the mechanism where `tests/execution_model/findings.py` keeps a predicate for it. `--runxfail` shows each naming its rule. Two findings that are not about orders (FN-R, FN-S) are pinned on what they are; four things only read in the code (FN-N … FN-Q) have their sequence too, green, each saying why the judge is silent; FN-U needs a second API client and is pinned in `tests/test_execution_model_judge.py`. A fix takes the `xfail` off and deletes the finding's entry in `findings.py` in the same change. |

Deeper example-based cases live in the ordinary unit-test files
(`tests/test_order_math.py`, `tests/test_proposal_store.py`, ...); the files
here are the invariants of record.

**Note on the table above (added 2026-12-20).** The table is left as it was
written, between July 2026 and 2026-12-11. It has a row for 16 of the 98
test files and for `execution_spec.py`; the list that follows names every
file. One row no longer says what is so: the last, `test_execution_path.py`.

- Not every finding it lists is still pinned. FN-D, FN-J, FN-L, FN-N and
  FN-R have been closed by merged repairs. FN-K, FN-V and FN-W are closed in
  the sequence that was pinned for them and still show in another, which is
  pinned beside it. So "the direct-path short is FN-D" names a finding that
  is closed, and of the four things only read in the code, three are still
  green sequences on which the judge is silent (FN-O, FN-P, FN-Q).
- A fix does not delete what it closes. The sequence of a closed finding
  stays in the file as it was, held to the specification saying nothing of
  it, under `@closed`, which names the defect and the commit that closed it;
  and a finding of the design that was closed is kept, with what closed it,
  in the register `CLOSED` of `tests/execution_model/findings.py`. Where the
  pin lives in this directory it comes off in a commit of its own, with the
  four points ("What the guard reads", above), not in the change that fixes
  the code.

The list of the findings as they stand is section 10 of
`docs/EXECUTION_MODEL.md`. Every finding id written in this file has to be a
row of that list (`tests/test_execution_model_docs.py`).

### Contents, 2026-12 (added 2026-12-20: every test file, by the harm it forbids)

The 98 test files of this directory, as `git ls-files tests/invariants` lists
them on the commit `32b84941`, each once, under the harm its properties exist
to forbid ("Name the harm, not the mechanism", above). A file that guards
against more than one harm stands under the one its own first sentence
names. What follows a file's name is that sentence, shortened; "(row above)"
means the file has a row in the table. The number after a heading is the
number of files under it.

**Exposure nobody authorised: an opening order that no gate saw, or that a
gate judged on less than it can cost** (20)

- `test_approved_order.py` - (row above)
- `test_gate_evidence.py` - what the placement chokepoint accepts as
  authorisation: the evidence is demanded where the token is spent
- `test_gate_properties.py` - (row above)
- `test_gate_decision.py` - what an approval by the risk gate means against
  the limits, not only against its own record
- `test_gate_valuation.py` - an opening order is never judged on less than it
  can cost
- `test_valuation_path_parity.py` - the same order gets the same verdict on
  both order paths
- `test_gates_both_paths.py` - every gate, on both order paths: an opening
  share is sent only when all of them allow it, and a reducing share whatever
  any of them says
- `test_gates_by_security_type.py` - only the named exemption skips a check,
  and an exempt order is still an opening
- `test_concentration_counts_every_order.py` - an opening order is judged on
  every working order the broker reports on its side
- `test_turnover_cap_machine.py` - the daily turnover cap, over days, restarts
  and both order paths
- `test_unreadable_order_history.py` - an order history that cannot be read
  never approves an opening order
- `test_unreadable_order_history_at_the_broker.py` - the same through the real
  Trader: no order of an outage opens exposure
- `test_trading_filter_properties.py` - the trading filter: the denylist and
  allowlist rules
- `test_proposal_gate_split.py` - (row above)
- `test_direct_gate_moving_position.py` - with `require_proposal_approval` on,
  the direct order path never opens exposure, judged against the position the
  server acts on
- `test_expressive_gate_split.py` - the expressive order path opens exposure
  only with authority, and never needs any to reduce
- `test_proposal_authorization.py` - an approved proposal authorises its own
  order, and no other
- `test_no_quote_is_not_a_price.py` - "no quote" is never a price
- `test_price_has_an_age.py` - a price has an age
- `test_quote_usability.py` - a quote an opening may be sized or valued on:
  fresh, live, not halted

**An exit refused, shrunk or stranded - or a book that can sell more than is
held** (15)

- `test_exit_class.py` - (row above)
- `test_position_readers.py` - an order is an exit only on the strength of a
  position the pinned account really holds
- `test_order_split.py` - (row above)
- `test_reduction_coordination.py` - (row above)
- `test_reduction_coordination_books.py` - reduction coordination over
  generated books, through the real stack
- `test_reduction_capacity.py` - what the working reductions on a position
  reserve
- `test_reservation_release_exists.py` - every reservation that defers an exit
  has a release, and only this account's own records count as a reservation
- `test_stale_checkpoint_release.py` - a working order's journal row does not
  outlive the order as live evidence
- `test_external_position_change_machine.py` - working exits follow the
  position, whoever changed it
- `test_close_order.py` - a close reduces, and only a size that is a number
  says how
- `test_close_all_liquidation.py` - closing everything closes everything
- `test_resize_plan.py` - a resize only shrinks
- `test_emergency_quantity.py` - the emergency reduction never oversells
- `test_exit_scope_merge.py` - an exit request never loses authority it was
  given, and never gains any by being retried
- `test_manifest.py` - (row above)

**Protection that is none: a stop that oversells, fires on arrival or cannot
be placed** (5)

- `test_protective_stop.py` - (row above)
- `test_stop_price_tick.py` - a stop price the system computes can be placed,
  and is in the instrument's own unit
- `test_protective_trigger.py` - a standalone protective order never executes
  on arrival
- `test_exit_geometry.py` - no exit leg that fires on arrival; no exit refused
  for its legs
- `test_exit_rule_record.py` - what a fill records when its exit rule cannot
  be kept, and what the rule never touches

**An order other than the one that was asked for or reviewed, or a proposal
that executes twice or after its time** (8)

- `test_order_structure.py` - (row above)
- `test_command_to_order.py` - the order that reaches trader_service is the
  order the operator asked for
- `test_helper_order_argv.py` - the order an agent names is the order that is
  sent, or nothing is
- `test_option_order_arguments.py` - an option order reaches the server as it
  was given, or not at all
- `test_sdk_script_is_one_program.py` - a symbol is data: the program a helper
  runs is the same program whatever it is given
- `test_approve_sends_what_was_reviewed.py` - what approve sends is what was
  reviewed
- `test_proposal_machine.py` - (row above)
- `test_proposal_expiry_rule.py` - a proposal has an age, and past its time to
  live it cannot open

**Money and size: a number that is not one, an amount in the wrong currency, a
quote of another instrument** (7)

- `test_order_notional.py` - (row above)
- `test_sizing_properties.py` - (row above)
- `test_approve_amount_sizing.py` - an amount is a budget in the account's
  currency
- `test_base_currency.py` - a value is converted to base currency by its own
  currency's rate, or not at all
- `test_broker_numbers.py` - a broker value that carries no number never
  becomes one
- `test_quote_completeness.py` - what counts as a quote: a request is answered
  without waiting exactly when IBKR has spoken for the bid, the ask and the
  last
- `test_snapshot_batch_identity.py` - a quote belongs to the instrument it is
  reported for

**The wrong account or the wrong instrument: identity, configuration and the
catalogue** (5)

- `test_service_identity.py` - which account, port and mode a process acts on
- `test_policy_keys.py` - a safety setting that is written down is in force,
  or the service does not start, or it starts and sends no opening order
- `test_catalogue_resolution_machine.py` - what a symbol resolves to while the
  catalogue changes under it
- `test_universe_row_precedence.py` - which stored row answers an integer
  conId
- `test_venue_collapse.py` - the venue collapse never merges two instruments
  and never drops one

**An order or a share counted twice, or not at all: the journals, the fills
and the ledger** (8)

- `test_order_journal_model.py` - the intent and reservation journals: the
  claim on a caller's intent id and the reservation of the physical order
- `test_placement_fault_table.py` - a storage failure on the placement path
  never misreports, duplicates or invents an order
- `test_sidecar_two_connections.py` - the execution journal means the same
  thing to every connection that has it open
- `test_submission_outcome.py` - how a submission that did not succeed is
  filed, and when an opening with no broker order may be declared never sent
- `test_fill_accounting_machine.py` - every share the broker executed is in
  the ledger once
- `test_fill_pairing.py` - the PnL ledger neither loses nor invents a share or
  a dollar, and reports no figure it has no evidence for
- `test_fill_outcome_average.py` - what an EXECUTED proposal says it filled,
  and at what price
- `test_lock_retry.py` - waiting for the trading database: bounded, and only
  for another process

**An order nobody is watching: from the strategy to the executor** (7)

- `test_auto_execute_decision.py` - (row above)
- `test_open_implies_every_gate.py` - an unattended OPEN implies every gate
  held at once
- `test_signal_codec.py` - what a strategy returns in its child process is
  what the parent acts on, or nothing
- `test_signal_handoff_fields.py` - nothing execution-relevant is lost or
  invented between a strategy and the executor
- `test_tick_routing.py` - a strategy only ever sees, and so only ever trades,
  the instruments it declared
- `test_supervision_policy.py` - what follows the end of a service's runtime
  generation
- `test_gauntlet_verdict.py` - every gauntlet stage that can fail must be able
  to fail the verdict

**Connected and deaf: the link to the broker, and the feed** (5)

- `test_reconnect_driver_machine.py` - after anything the link can do, the
  trader is connected and subscribed on the connection it has now, or it is
  still trying, on schedule
- `test_ticker_publication_machine.py` - every ticker a client asked for is
  streamed on the current connection, once, and one tick from IB is published
  once
- `test_quote_request_leaves_feed.py` - asking for a price never changes the
  feed
- `test_ib_farms_machine.py` - which IB data farms are broken, and the one
  alert there is while the gateway itself cannot reach IBKR
- `test_gateway_recovery.py` - when a gateway may be restarted for a lost IBKR
  session

**The paper sleeve: selling what is not the sleeve's, or buying the same
shares twice** (4)

- `test_rebalance_sleeve.py` - (row above) - P1 to P7
- `test_rebalance_unreadable_book.py` - P8 to P11: a broker quantity the
  sleeve could not read never becomes inventory, nor a reason to trade
- `test_rebalance_journal_current.py` - P12 to P14: nothing is planned on a
  journal that is behind the broker, and the journal is exactly what the
  broker executed for the sleeve, or it is untouched
- `test_rebalance_unfinished_orders.py` - nothing is planned for a sleeve
  while one of its orders has not finished at the broker

**A result that is not one: stored data and the research instruments** (10)

- `test_bar_quality.py` - what must be true of a stored OHLCV bar, and what
  must not be claimed
- `test_fundamentals.py` - a backtest may only see what had been filed
- `test_walk_forward.py` - walk-forward folds are never judged on data they
  were fitted on
- `test_null_market.py` - the negative control's null is null
- `test_selection_bias.py` - what a selection-bias correction must say,
  including when it hurts
- `test_signal_eval.py` - a signal is scored against the future, never against
  the present
- `test_signal_combine.py` - standardise across names, never across time
- `test_panel.py` - weight-to-share translation never invents exposure
- `test_panel_execution.py` - a panel book cannot trade on the bar it is
  deciding from
- `test_panel_lookahead.py` - the panel research path is leak-checked, not
  trusted

**The order path as a whole, and the checks themselves** (4)

- `test_execution_spec.py` - (row above)
- `test_execution_path.py` - (row above), with the note above
- `test_execution_chokepoint_table.py` - the placement chokepoint as a
  decision table: what it does with every token that can be made
- `test_contracts_leave_the_process_alone.py` - evaluating a contract never
  changes what another thread sees

Two modules of the directory are not test files and hold no test. For the
guard both are judges ("What the guard reads", above):

- `execution_spec.py` - (row above)
- `order_paths_world.py` - the world the order-path properties run in:
  support for `test_direct_gate_moving_position.py`,
  `test_expressive_gate_split.py` and `test_gates_both_paths.py`

How these files came about, and what the whole of them does not show, is in
`docs/VERIFICATION_2026-12.md`.

## Running

```bash
~/miniforge3/envs/mmr/bin/python3 -m pytest tests/invariants/ -q --timeout=120
```

Requires `hypothesis` (in the `test` extra: `pip install -e '.[test]'`).

Added 2026-12-20. The project's own environment is the uv one, on the
container's Python version; the command above is left as written, for a
machine that still has that conda environment. `uv sync --all-extras`
installs what this directory needs (`hypothesis` and `pytest` are in the
`test` extra; `ty`, which `test_approved_order.py` starts, is in the `dev`
extra):

```bash
uv sync --all-extras
uv run python -m pytest tests/invariants/ -q --timeout=120
```
