---
name: mmr-verification
description: The MMR verification checklist - how to change trading-critical code without breaking what keeps the book safe. Use when modifying the order path (trading_runtime, executioner, sdk, the RPC handlers), the risk gate, order construction, position sizing, the proposal state machine, the strategy gauntlet, or anything under trader/trading/; when adding or changing a strategy, a contract, a CLI command, a config key or a document sentence that a test reads; or when a gate goes red and you need to know how to respond. Covers the human-owned invariants spec and its guard, pinned defects (strict expected failures), differentials of exits, the ty type gate, the wiring tests, deal contracts with CrossHair, mutation testing, the coverage gate, the end-to-end execution model and its kill matrix, the suite in shards, the tests that read the documents, and the strategy gauntlet.
metadata:
  author: mmr
  version: "2.0"
---

# MMR Verification Skill

MMR trades real money behind a double-arm. Safety here is not "write careful
code": it is a set of gates that make the unsafe change fail loudly before it
ships. This is the operating checklist for those gates. Read it before you
touch trading-critical code; follow it when a gate goes red.

What the gates give is bounded evidence, never a proof: each one says what it
looked at and nothing about the rest. This file holds no sizes, run times or
results, on purpose, so that it does not go stale. They are in:

- `docs/VERIFICATION_2026-12.md` - the summary: what was verified and how, the
  state of each gate with the tree and the date of its last run, the rules
  for a change, and the limits.
- `docs/EXECUTION_MODEL.md` - the manual of the end-to-end execution model.
- `docs/REMEDIATION_2026-12.md` - the record: every repair, unit by unit, and
  at its end what is still open with the owner.
- `docs/BEHAVIOUR.md`, "Verification toolchain" and "Testing" - the gates in
  full; `CLAUDE.md` has the short version of both.

Run everything through `uv run` (the project is uv-managed; `ty`, CrossHair,
mutmut, `pre-commit` and Hypothesis are dev-only and never enter the
container). If the calling process has `VIRTUAL_ENV`, `UV_PROJECT_ENVIRONMENT`,
`UV_RUN_RECURSION_DEPTH` or `CONDA_PREFIX` set (another tool's environment, a
conda shell), strip them first, or `uv run` targets that environment instead
of this checkout's:
`env -u VIRTUAL_ENV -u UV_PROJECT_ENVIRONMENT -u UV_RUN_RECURSION_DEPTH -u CONDA_PREFIX uv run ...`.

## 1. The division of labour (read this first)

- **`tests/invariants/` is the owner's specification.** It states the safety
  properties as executable checks: an order that reduces a position is never
  refused by a gate, gates fail closed, a sized order never exceeds its
  notional, a strategy with no PASS cannot arm, what may reach the broker and
  what a caller may be told. `tests/invariants/README.md` is its policy.
- **You own the implementation; you do not own the spec.** A red property
  means the implementation is wrong: fix it. Do not weaken, loosen or delete
  a property to make code pass. Adding a property is always allowed.
- **The spec guard (`scripts/invariants_guard.py`) holds that in two stages.**
  At the commit: a commit that stages a file under `tests/invariants/`
  together with a file under `trader/` is refused - split it. At the commit
  message: a commit that removes or changes a spec line (an assertion, a
  test, a property decorator, a generator bound, an `xfail`) is refused
  unless its message carries the four points `Counterexample:`,
  `Falsification:`, `Still caught:` and `Newly allowed:`. In a judge - a spec
  module that is not a test file (`execution_spec.py`,
  `order_paths_world.py`) - every removed or changed line of code counts. The
  two overrides the guard names are the owner's to use, not yours. Every rule
  of the guard, and a commit to copy for taking a pin off, is in
  `tests/invariants/README.md` ("What the guard reads").
- **A defect that is found is pinned before it is fixed.** The pin is a test
  marked `xfail(strict=True)` that states the behaviour wanted. It comes off
  only with the fix: in the fix's own commit for a pin outside
  `tests/invariants/`; for a pin inside it, in a commit of its own (the guard
  refuses it beside `trader/`), with the four points in the message. Never
  delete a pin, reword it into passing or turn it into a skip.
- **Every counterexample becomes a pinned regression.** A falsifying example
  from a property, a contract, CrossHair or the field is added as a named,
  deterministic test before its fix lands. It stays.

## 2. Before you touch the order path

The order path is `trader/trading/trading_runtime.py`, `executioner.py`,
`trader/sdk.py`, the RPC handlers and what they call. Three rules held every
repair of December 2026, and they hold yours:

1. **An exit that goes out today is not refused, shrunk or delayed.** A
   change may refuse or report more for an OPENING order. Show it with a
   differential of exits against the tree before your change (section 4).
2. **Pin first.** A defect you find is pinned before it is fixed, and the pin
   goes only with the fix.
3. **Read the record before assuming what a function does.** Many known
   defects are open and wait for the owner's answer, not for code. Read the
   "Not built / handed back" line of the unit that last touched the function,
   and the open questions at the end of `docs/REMEDIATION_2026-12.md`.

Then know which property governs the code you are changing. If none does and
the change is safety-relevant, the property is missing: say so, and the owner
adds it to `tests/invariants/`.

## 3. The gates

Fastest first. "When" is the least you run; before a push of trading code,
run all that can run.

| Gate | Command | When | What red means |
|---|---|---|---|
| Type gate (`ty`) | `uv run python scripts/ty_gate.py` | Any change under `trader/` (the commit hook runs it too) | A new diagnostic: fix the code. Not a pass when `ty` could not be run: the gate fails closed. |
| Wiring tests | `uv run python -m pytest tests/test_verification_wiring.py tests/test_kernel_purity.py tests/test_mutation_gate.py tests/test_self_checks_on_the_order_path.py -q` | After adding a contract, a module, a spec file, a hook or a documented command | You did not enter something in a list (section 4). Enter it; do not edit the list around it. |
| The specification | `uv run python -m pytest tests/invariants/ -q --timeout=120` | Any change to trading code | The implementation is wrong. An unexpected pass means a pin has to go (section 5). |
| Contracts, symbolically (CrossHair) | `uv run python scripts/crosshair_check.py` | After adding or changing a contracted function | A counterexample: a real bug (pin it, fix it) or a contract that mis-states the documented behaviour (correct the contract). |
| Mutation - cannot complete today | `scripts/run_mutation.sh` then `scripts/run_mutation.sh check` | After changing a module in the mutation scope, or its tests | A survivor is a test gap (add a test) or a documented equivalent. Read "Cannot be leaned on today" below first. |
| Coverage - no floor recorded | `uv run python scripts/coverage_gate.py run` then `uv run python scripts/coverage_gate.py check` | Before a deploy, in place of the suite: it runs the suite too (six processes, one to one and a half hours) | A file with more statements or branches that no test executes than its floor. Without a recorded floor `check` fails by design. |
| Execution model, tier 2 | `scripts/run_execution_model.sh` | Before pushing a change to the order path, to the model's harness or to its specification | Read the tally, not pytest's exit code (section 5). |
| Execution model, kill matrix | `scripts/run_execution_model.sh kill` | After any change to the harness or the specification | Read which row is red before anything else. |
| The suite | `uv run python -m pytest tests/ --timeout=60 -q --ignore=tests/test_ibrx_async.py` | Before a push | A failure, or an unexpected pass. Expected failures in a green run are the pins. |
| Tests that read the documents | section 6 | After editing a document | The sentence the test reads stays, or the test changes with it. |
| Strategy gauntlet | `mmr strategies gauntlet strategies/<file>.py --class <Class>` | Before deploying or arming a strategy; after any edit of its source | No PASS for this exact source: the strategy cannot arm (section 7). |

Notes on the table:

- **Type gate.** Two scopes, each with its own baseline (`SCOPES` in
  `scripts/ty_gate.py` is the list). The kernel scope - `trader/trading/`,
  the executor and the other named files of `trader/strategy/`,
  `trader/rebalance/`, `trader/lowfreq_live/` - is held at zero diagnostics.
  The advisory scope - `trader/data/`, `trader/simulation/`,
  `strategy_runtime.py`, `sdk.py`, `config.py`, `container.py` - carries a
  baseline that may only go down. Do not add a blanket `# ty: ignore`; a
  genuine false positive gets a targeted `# ty: ignore[rule]` with a one-line
  reason.
- **CrossHair.** One module: `uv run python scripts/crosshair_check.py order_math`
  (a substring of the target's name); a longer budget:
  `uv run python scripts/crosshair_check.py position_picture --timeout 60`.
  Through the manual-stage hook:
  `uv run pre-commit run crosshair-check --hook-stage manual --all-files`
  (`--all-files` is part of the command: without it the unstaged changes are
  set aside for the length of the run, and the check is of the last staged
  state, not of the function you just edited). A clean result means no
  counterexample was found inside the time budget. The budget is wall-clock,
  so on a busy machine a clean result rests on less exploration.
- **Execution model.** `scripts/run_execution_model.sh --plan` says which
  process would run what and runs nothing; `scripts/run_execution_model.sh tier3`
  is the deeper tier; `scripts/run_execution_model.sh kill --list` names the
  rows of the kill matrix and `scripts/run_execution_model.sh kill D6 JS9`
  runs some of them. Tier 2 is also a manual-stage hook:
  `uv run pre-commit run execution-model-tier2 --hook-stage manual --all-files --verbose`.
  After editing one of the placement functions,
  `./.venv/bin/python scripts/execution_reach.py static` says whether the
  reach ledger is still of the source as it stands (the default suite holds
  the same in `tests/test_execution_reach.py`). Tier 1 and the model's own
  tests run in the ordinary suite. Tier 2 and the kill matrix are long; the
  manual, section 4, has every command and what each costs. Nothing runs any
  of them on a schedule.
- **The suite.** It is large, and for iteration it is run as whole files in
  several processes: `docs/VERIFICATION_2026-12.md`, where it says how the
  gates are run, has the commands. A file that fails in a shard is re-run
  alone, serially, and that run is its verdict. `docs/BEHAVIOUR.md` ("Testing") lists
  the tests known to be unstable under load.
- **Hooks.** They are local: install them once per clone with
  `uv run python scripts/install_git_hooks.py`. `uv run pre-commit run --all-files`
  runs the commit-stage hooks ahead of time. `git cherry-pick` does not run
  them, and the repository has no CI: nothing runs any gate for you.

**Cannot be leaned on today** (the summary's limits say where each stands):

- **Mutation.** When a pass was last tried through the runner (December
  2026, on the tree with unit W1) it ran no mutant: one test of the mutation
  oracle fails under the mutation tool, and the run ends there. Whether that
  still holds on a later tree has not been tried. Floors are recorded for
  only some of the modules in scope, they predate the December repairs, and
  `check` reads recorded modules only: a module with no floor is not checked
  at all. No score can be quoted for the code as it stands. When it runs again:
  always through `scripts/run_mutation.sh`, never a bare `mutmut run`
  (mutmut skips every `@deal`-decorated function and reports a score for
  code it never changed; the runner patches that). Do not edit production
  code to raise a score: only add tests.
- **Coverage.** No floor is recorded (`scripts/coverage_baseline.json` does
  not exist), so `check` fails by design. `run` measures the whole suite
  under coverage and `uv run python scripts/coverage_gate.py report` reads
  the measurement; recording a floor is the owner's act.

## 4. Checklists for adding things

**A contract (a new pure decision).**

- A new pure decision goes in its own module. `deal.pre` / `deal.ensure`
  under `deal.safe`. Never `deal.has()` or `deal.pure`: they replace
  `socket.socket`, `sys.stdout` and `sys.stderr` for the whole process around
  every call, while other threads write and log
  (`tests/invariants/test_contracts_leave_the_process_alone.py`).
- Annotate precisely. Through a parameter annotated `object` CrossHair
  explores nothing and reports a broken function as confirmed.
- Stay inside the purity vocabulary: `tests/test_kernel_purity.py` reads the
  source of every function under `deal.safe` and of every helper it calls.
  Widening the vocabulary is a change to a gate, for the owner.
- Enter the function in `TARGETS` of `scripts/crosshair_check.py` and its
  module in `only_mutate` under `[tool.mutmut]` in `pyproject.toml`:
  `tests/test_verification_wiring.py` fails otherwise. Enter the tests that
  hold it in the mutation oracle (`pytest_add_cli_args_test_selection`, same
  file).
- If the order-placing modules can reach it, list it in `SELF_CHECKS` of
  `tests/test_self_checks_on_the_order_path.py` in the same commit. A
  contract that fails while an order is being placed refuses the placement,
  an exit included. Where an exit can pass, ask it in the one form that does
  not stop the order - guarded and counted, through
  `Trader._asked_guarded(where, checked, unchecked)` - and list it in
  `GUARDED` of the same file.
- Run the wiring tests and CrossHair for the module.

**A test of an exit (the differential).**

- The pattern is `tests/test_close_reduce_only_exit_differential.py`. For
  every exit and protective order your change can reach, record on the tree
  before it what reaches the broker - the orders, the cancels, their order -
  and what the caller is told; compare on your tree, cell by cell.
- A cell that differs is listed in the test with the owner's sentence that
  accepts it. With no such sentence the change is wrong, or it is a question
  for the owner.
- Fixtures are not unit: a second instrument and account, an exchange rate
  other than 1, a multiplier of 100, a short position, more than one working
  order.
- A shared order fixture's quote says when it was received
  (`tests/quote_support.py`; a new shared fixture joins the census in
  `tests/test_order_fixture_quotes.py`). The order instant is pinned per test
  function (`ORDER_INSTANT` in `tests/conftest.py`): a module- or
  session-scoped fixture that places an opening limit order pins it itself.

**A CLI command or sub-action.**

- A row in `_ROLE_TABLE` of `trader/mmr_cli.py`. Without one both restricted
  roles are refused the command and `tests/test_cli_role_surface.py` fails.
- A value the command did not write is printed as text: `escape(str(value))`
  in a print, `_cell(value)` in a table row (`tests/test_cli_markup_scan.py`).
  Order sizes and prices go through `figure_in_full`, never `:g`, `:.0f` or
  `int()`.
- A test that dispatches with `--json` puts `mmr_cli._json_mode` back.

**A config key (a constructor parameter or a flat key of `trader.yaml`).**

- Add it to `KNOWN_TOP_LEVEL_KEYS` of `trader/trading/config_findings.py`. A
  file that states a key the list does not know is a configuration finding,
  and trader_service then refuses every opening
  (`tests/test_config_findings.py`).
- The constructor parameter's name is the key's name (the Container matches
  them).

**Other lists a change is entered in.** A type on the wire: a line in
`_DILL_GLOBALS` (`trader/messaging/clientserver.py`) and an instance in
`tests/wire_corpus.py`. An RPC endpoint or a new order entry: its row in
`tests/test_rpc_surface_classification.py`. A list of order-status words:
`tests/test_order_status_tables.py`. A module under `trader/trading/`,
`trader/strategy/`, `trader/rebalance/` or `trader/lowfreq_live/`: a scope of
the type gate. A scheduled job: its YAML entry and its `-s` in
`scripts/start_services.sh` (`tests/test_ops_scripts.py`). A runtime dependency:
`pyproject.toml`, then `scripts/lock_requirements.sh`, the suite, and an
image rebuild.

**A sentence in a document that a test reads.** See section 6 first.

## 5. When a gate goes red

- **A property under `tests/invariants/`.** The implementation is wrong.
  Reproduce it; if Hypothesis printed a falsifying example, pin that example
  as a named regression; then fix the code. If you believe the property
  itself is wrong (unsatisfiable, or it contradicts another), leave it as it
  is and report with the four points of `tests/invariants/README.md`. The
  owner judges.
- **An unexpected pass (`XPASS(strict)`).** A pinned defect no longer shows.
  Check that the behaviour the pin states is really there, not masked, then
  take the marker off as section 1 says. The test stays as the regression
  test of the fix.
- **A CrossHair counterexample.** A real bug (pin and fix) or a contract that
  mis-states the documented behaviour (correct it). Never weaken a contract
  to hide a bug.
- **The execution model's runner.** It ends 0 (GREEN: the run is evidence,
  and every test passed or failed exactly as it is pinned), 1 (RED: the tally
  names each test) or 2 (EVIDENCE OF NOTHING: read nothing else in it, and
  repair the run). A skip, an error or an unexpected pass is red there, where
  pytest alone may end 0. For a verdict of the specification, read the
  manual's sections 6 and 7 before changing anything. The model's records
  (`tests/execution_model/expected_counts.json`, the reach ledger) and its
  specification are not re-recorded or revised to make a run green: the
  manual says how each is changed (section 7 for a record, section 9 for the
  specification).
- **A red kill matrix.** Read which row. A seed that no longer applies to the
  tree is held by `tests/test_execution_kill_matrix_wiring.py` and is not the
  same thing as a seeded defect the model failed to name.
- **A wiring test.** It names the list and the entry. Enter it. An exclusion
  needs a reason that is true, written beside it.
- **A test that reads a document.** Section 6.
- **A session that ends with `container runtime reached` or with
  `live configuration directory changed`.** The first: a test started
  `docker` or `podman`, and outside the guard it would have run a command in
  the running stack. Fix the test. The second: something changed the real
  configuration directory during the run. That is a test's fault, or the
  operator or a container restart at work; find out which before re-running.
  Both guards cover pytest only: a script or a probe run outside pytest that
  can reach the CLI or the `mmr-skill` helpers needs stub `docker` / `podman`
  first on `PATH` and a scratch `HOME`.
- **A file that fails in a shard.** Re-run it alone, serially. That run is
  its verdict.

## 6. Documents are under test

Some sentences of the documents are read by tests, so a document edit can
fail the suite, and a number in a document can be held to the code.

- `tests/test_verification_wiring.py` reads every `pre-commit run` command in
  the top-level `*.md` files, under `docs/`, `skills/` and
  `tests/invariants/`, and in the scripts. Each must name a hook of its
  stage, and a run of a manual-stage hook must carry `--all-files`. In prose,
  never let an ordinary word follow those two words outside a code span: it
  is read as a hook's name.
- `tests/test_execution_model_docs.py` and `tests/test_execution_model_tally.py`
  hold `docs/EXECUTION_MODEL.md` to the model: its numbers, its finding ids,
  what it quotes of the record. The first also reads
  `tests/invariants/README.md`: an `FN-` id written there must be a row of
  the manual's section 10.
- `tests/test_execution_model_gateway.py` holds verbatim quotations of
  `docs/BEHAVIOUR.md` that the simulated gateway cites as measurements. Reword a
  quoted sentence and it fails.
- `tests/test_gateway_wrong_code_lists.py` holds what `docs/BEHAVIOUR.md` and
  `docs/MONITORING.md` say of the gateway watchdog's two wrong-code lists
  (their sizes) and of the Trader's part in gateway recovery (its methods,
  by name).

Checklist for a document edit:

- Run those files after the edit:
  `uv run python -m pytest tests/test_verification_wiring.py tests/test_execution_model_docs.py tests/test_execution_model_tally.py tests/test_execution_model_gateway.py tests/test_gateway_wrong_code_lists.py -q`.
- If a test reads the sentence, the sentence stays, or the test changes with
  the text in the same commit.
- A dated or historical passage is left as written; a correction is a dated
  note beside it.
- A figure of a run is written with the commit and the date it was run on.
  "Not run", "not measured" and "paper only" are said where true.
- `tests/invariants/README.md` is under the spec guard like the rest of that
  directory: no file under `trader/` in the same commit, and a removed or
  changed line that holds one of the guard's words asks for the four points.

## 7. The strategy gauntlet - "no hash, no live"

No `auto_execute` strategy arms without a PASS recorded for its exact source
hash and class.

```
mmr strategies gauntlet strategies/<file>.py --class <Class>
```

- Stages: S1 import allowlist (a static scan of the source, not a sandbox),
  S2 lookahead, S3 the nasty-market battery, S4 PSR and S5 DSR. S4 and S5
  only record unless `--min-psr` / `--min-dsr` make them gates; a PASS whose
  PSR or DSR is below its bar carries `edge_credible: false` and warnings. A
  PASS means "safe to run", not "has an edge": read
  `docs/STRATEGY_EVALUATION.md` before believing a backtest.
- S2 and S3 run on session-stamped frames in the class's own session
  (`--bar-size` picks the family) and fail when they examined nothing
  (`vacuous: true`). `--param KEY=VALUE` / `--params JSON` run the stages
  under a deployment's params; the PASS is still keyed by source hash and
  class, not by params.
- Any edit of the source changes the hash: re-run. There is no override
  flag. `strategies deploy` and `strategies enable` refuse without the PASS,
  and the runtime's loader is the authoritative check: under
  `MMR_GAUNTLET_ENFORCE` (anything but unset, empty or exactly `0`) a
  strategy with no PASS loads disarmed - it can close, never open.
- A PASS recorded after a disarmed load arms nothing by itself:
  `mmr strategies enable NAME` or `mmr strategies reload` does.
- An `auto_execute` strategy may not be named `global`, `proposal`, `manual`
  or `operator` (the operator's order-owner labels).
- In a strategy's own test file, `assert_no_lookahead(strategy, prices)`
  (`trader.simulation.lookahead_check`) catches the common leaks early.

## 8. What NOT to do

- Do not weaken a property, widen an allowlist or raise a limit to make a
  test pass. That inverts the whole safety model.
- Do not delete, reword or skip a pin.
- Do not re-record a baseline or a record casually. The `--update` of
  `scripts/ty_gate.py`, `scripts/run_mutation.sh baseline`,
  `scripts/coverage_gate.py baseline`, the model's records and the reach
  ledger are human-reviewed acts.
- Do not run a bare `mutmut run`.
- Do not commit with `--no-verify`, and do not set the spec guard's
  overrides yourself.
- Do not use `deal.has()` or `deal.pure`.
- Do not bypass a gate in trading code (`skip_risk_gate` is deprecated and
  ignored server-side; exit classification, not a flag, decides what a gate
  exempts).
- Do not add a runtime dependency casually: it forces an image rebuild and
  widens the trusted surface.
- Do not silence `ty` broadly.
- Do not quote a green run as more than it is. The gates give bounded
  evidence; `docs/VERIFICATION_2026-12.md` lists the limits, and section 2 of
  the model's manual says what a green model cannot show.

Deploying is not part of this skill: `docs/MONITORING.md` and `CLAUDE.md`
("Build & Run") describe it. `docs/OPERATIONAL_STATE.md` is local-only and is
absent from a fresh clone (`docs/OPERATIONAL_STATE.README.md`).

See also: `docs/VERIFICATION_TUTORIAL.md` (the layers taught from scratch),
`docs/SAFETY_ROADMAP.md`, and the `mmr-skill` skill (operating the platform).
