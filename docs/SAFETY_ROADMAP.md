# MMR Safety Roadmap

Staged hardening plan for the trading stack. The dated sections below are the
chronological record: each says what shipped on its date and is left as
written. Where a later change made a sentence false of the tree, a dated note
beside it says what is so now.

**Status, 2026-12-20** (the tree at `32b84941`, which the paper stack runs;
nothing here was measured on a live account):

- **Tranche 1** (2026-07-23) - shipped, all five items, and part of the tree
  the paper stack runs: the exit-class boundary, order math, the restricted
  unpickler, the gauntlet, the invariants suite. Four descriptions in it have
  been overtaken and carry a note in place: the exit-class predicate
  (direction-aware, and a position-crossing order is split), the check states
  (four, not three), the order rate (per owner, beside an account-wide
  ceiling) and the resize grow (deferred by the server).
- **Tranche 2** - Phase 0 (the verification toolchain) and Phase 1
  (`ApprovedOrder`) shipped. Phase 2 (proposer/approver split) is built: the
  trusted / untrusted review surface is always on, the notional tier and the
  role gate are off by default. Phase 2b (proposer context isolation) is
  designed and nothing of it is built. Turnover caps are built and off by default. Of the
  five numbered items under "Tranche 2 - designed, not built": **1** (leverage
  check on the direct order path) built, 2026-09-14; **2** (strategy runtime
  isolation) built in part - callbacks run in a child process per strategy,
  which is a liveness boundary and not a sandbox; **3** (`deal` contracts +
  CrossHair) built; **4** (a reviewed grow path for resize) not built;
  **5** (strategy manifest) built, 2026-07-25.
- **Tranche 3** (kernel extraction) - not built as designed: there is no
  `trader/kernel/` and no Rust port. Pure decisions have been extracted one
  by one into contracted modules under `trader/trading/` instead.
- **December 2026** - the order path as a whole was assessed, covered by
  tests and repaired in part: the section "Execution verification and
  remediation - December 2026" below.

How the order path is verified today, and what that does not cover:
[`VERIFICATION_2026-12.md`](VERIFICATION_2026-12.md) (the summary: method,
counts, limits), [`EXECUTION_MODEL.md`](EXECUTION_MODEL.md) (the end-to-end
model's manual) and [`REMEDIATION_2026-12.md`](REMEDIATION_2026-12.md) (the
record: every repair, what is not built, the open questions).

---

## Principles

1. **Convert conventions into invariants that can't be silently skipped.**
   A safety property that lives in a code-review comment, a client-side flag,
   or a "we always do it this way" habit will eventually be skipped by an
   agent, a script, or a refactor. Tranche 1 is largely this conversion:
   `skip_risk_gate=True` (a client's *claim* of being a liquidation) became
   `Trader.order_reduces_exposure()` (the server *checking* the live broker
   position); `getattr(trader, 'risk_gate', None)`-and-proceed became a
   declared `risk_gate: Optional[RiskGate] = None` that fails **closed**;
   "round the quantity, bump to 1" became floor-and-refuse with an asserted
   postcondition; "we validated it before deploying" became a SHA-256-keyed
   gauntlet PASS record that deploy/enable/arm all check.

2. **Exit-class orders are never refusable.** An order that reduces the live
   broker position must never be blocked by a risk limit, a trading filter, a
   missing gate, an unreadable account feed, or an approval requirement —
   refusing an exit is worse than any limit it would enforce. Every gate in
   the system applies to exposure-*increasing* orders only. The classifier is
   server-side and conservative: "can't prove it reduces exposure" (unknown
   conId, oversized quantity that would flip the position, unreadable
   portfolio) means it's treated as an open and gated.

   **Note, 2026-12-20 - two things in this principle have moved.** The
   classifier is direction-aware and not size-clamped: an order whose quantity
   would flip the position is no longer treated as an open whole. It is split,
   its reduction is placed and only the remainder is gated ("Flip residual
   CLOSED", below). And "never refusable" is not "always placed at once, at
   the size asked": an exit must be structurally valid, it can be DEFERRED
   behind working orders this client did not place or behind shares held for
   want of a release record, it can wait up to 3 s before the account order
   lock for the broker's position picture, and `mmr close` only reduces. The
   December section below says where each of these is described. The rule
   that governed every December repair is this principle applied to repairs:
   a repair may refuse or report more for an opening and must not refuse,
   shrink or delay an exit that goes out today.

3. **Counterexample-first verification.** Every property claimed above is
   backed by a test that encodes the exact failure it prevents (the BRK.A
   bump, the poisoned pickle, the gated close, the not-evaluable-PnL open).
   When a property is violated in the field, the counterexample becomes a
   pinned regression test before the fix lands. The `tests/invariants/` suite
   (human-owned — see below) is the durable statement of what must stay true.

   **Note, 2026-12-20.** Since December 2026 a defect that is found is pinned
   BEFORE it is fixed: a test marked `xfail(strict=True)` states the behaviour
   wanted, and the marker is removed only by the fix, in the same change. At
   `32b84941` 650 collected tests carry such a marker. Each records a defect
   that is not repaired; a pin shows the defect is reproducible and protects
   nothing.

4. **Fail closed on exposure, fail open on exits.** The two halves of the same
   rule: when a critical input can't be read (daily PnL, NetLiquidation, a
   price to value a market order), opening exposure is refused with a reason
   naming the missing datum; closing is never affected.

---

## Tranche 1 — SHIPPED (2026-07-23)

### 1. Exit-class trust boundary

Files: `trader/trading/trading_runtime.py` (`order_reduces_exposure`,
`_signed_position`, `gather_risk_inputs`, `place_expressive_order`,
`place_standalone_order`), `trader/trading/executioner.py` (`place_order`),
`trader/messaging/trader_service_api.py` (`place_order_simple`),
`trader/trading/risk_gate.py` (`RiskGate.evaluate`, `RiskInputs`,
`RiskLimits.load`).

- **`Trader.order_reduces_exposure(contract, action, quantity)`** is the
  single server-side exit-class predicate: True iff SELL with qty ≤ held
  long, or BUY (cover) with qty ≤ |held short|, against the live broker
  position in the pinned account. No position, unknown conId, a
  position-flipping oversize, or an unreadable portfolio all classify as an
  *open* (fail-closed).
- **Note, 2026-12-20 - the bullet above describes the predicate as it WAS.**
  Since 2026-07-25 the decision is `trader/trading/exit_class.py`
  (`reduces_exposure`), direction-aware and deliberately independent of
  quantity: a SELL against any net long is exit-class whatever its size, and a
  BUY against any net short likewise. `Trader.order_reduces_exposure` only
  resolves the signed position and delegates. An oversize is not classified
  as an open: since 2026-07-27 `Trader.split_for_order()` is the one resolver
  of how much of an order opens exposure, and a position-crossing order is
  split into a reduction that is placed and a remainder that faces every gate
  ("Flip residual CLOSED", below). No position, a flat position, an unknown
  conId and an unreadable position still classify as an open.
- **Gates apply only to exposure-increasing orders.** Exit-class orders skip
  the trading filter, leverage check, risk gate, and the
  `require_proposal_approval` gate entirely (the filter still runs in
  observability mode on exits — a would-have-blocked exit is logged, never
  refused).
- **`skip_risk_gate` is deprecated and IGNORED** — kept in RPC signatures for
  wire compatibility only. Passing it logs a warning; whether gates apply is
  decided server-side by the exit-class predicate, never by a client flag.
- **`place_standalone_order` is exit-class ONLY.** The protective-order path
  (STP/TRAIL/LMT covering an existing position) refuses anything that does
  not reduce the live position — it was an ungated exposure door. No risk
  limits beyond that: protectives must never be refusable by limits.
- **Fail-closed when the gate is missing.** `Trader.__init__` declares
  `risk_gate = None`; the executioner and `place_expressive_order` use hard
  attribute access and refuse exposure-increasing orders when the gate is
  None (previously a `getattr(..., None)` default let everything through).
- **Tri-state checks.** `RiskGate.evaluate` records per-check results
  (`pass` / `fail` / `skipped:<reason>`) in `RiskGateResult.checks`, and
  `RiskInputs` carries per-field `*_evaluable` flags distinguishing "read
  succeeded, value is 0" from "could not read". A not-evaluable critical
  input (daily PnL, NetLiquidation, no price to value the order) **REFUSES
  the open**, naming the missing datum — previously those checks silently
  degraded to no-ops. Market orders are now valued off a snapshot (ask for
  BUY, bid for SELL) so the concentration check is evaluable for them too.
  - *Live implication*: for a brief window after connect, while IB's PnL /
    account-value feeds warm up, market opens can be refused with
    "could not be read — fail-closed". This is by design; it self-clears
    within seconds and **closes are never affected**. Expect these lines in
    the first minutes of a session log after restart.
  - **Note, 2026-12-20 - the checks have FOUR states**, wherever this page
    says "tri-state". Since 2026-07-28 a check is `pass`, `fail`,
    `skipped:<why>` (the check does not apply to this order: a forex
    conversion is not position concentration, a cap is switched off) or
    `unevaluable:<what>` (it applies and its input could not be read). The
    chokepoint treats `unevaluable` exactly like `fail` for an
    exposure-increasing order; "does this recorded check refuse?" has one
    implementation, `gate_evidence.disqualifies`.
- **Rate limit counts real orders.** The hourly rate check counts
  `ORDER_SUBMITTED` events (which the order paths actually write) instead of
  `SIGNAL` events (which they never wrote — the old check was dead code).
  - **Note, 2026-12-20.** The count is per OWNER, and since December 2026 the
    owner is the name the row will be stamped with
    (`order_reference.order_owner`, `stamped_owner`, asked by both gate sites
    through `Trader.stamped_owner`; the record's entries U26 and D87). Beside
    it stands an account-wide ceiling, `max_opening_orders_per_hour`: it
    refuses an opening once the last hour's opening submissions by any owner
    have reached it, is off by default (0) and never asks an exit (the
    record's entry D86).
- **`RiskLimits` are operator-configurable** via a `risk_limits:` mapping in
  the `trader.yaml` the service was started with (`RiskLimits.load()`; `TRADER_CONFIG`, else `--config`, else `~/.config/mmr/trader.yaml`). Missing file/section =
  code defaults (unchanged). A present section with an unknown key or
  malformed value is logged at ERROR and the default is used for it; it is also a
  configuration finding, so trader_service starts and refuses every opening
  until it is restarted on a corrected file — never trade under limits the operator
  didn't actually set.
- **Wrongly-gated closes fixed**: single-position `close`, `resize-positions`
  trims, and AutoExecutor strategy exits (which route through
  propose→approve→`place_expressive_order`) previously ran the full gate on
  their SELLs and could be refused mid-exit; all are exit-class now.

**Known consequence — resize grows are gated.** `resize-positions
--min-bound` BUY deltas *increase* exposure, so under
`require_proposal_approval: true` they are refused like any other direct
open (trims are unaffected). This is accepted for now: growing the book
should be a reviewed decision. If grow-resize is ever needed it gets its own
reviewed path (tranche 2).

**Note, 2026-12-20 - a grow is no longer "refused under
`require_proposal_approval`": it is DEFERRED by the server in every
configuration.** A resize is server-coordinated (`Trader.resize_position`)
and what it may send is a pure function (`trader/trading/resize_plan.py`): a
trim when the target lies between zero and the position, anything else
`DEFERRED: coordinated resize supports reductions; use a reviewed proposal to
grow`. A position with a working exit on the side the trim would trade is
deferred with nothing changed, and there is no client-side cancel and
re-create. The reviewed grow path (tranche 2, item 4) is not built.

### 2. Order math

Files: `trader/trading/order_math.py` (new), `trader/sdk.py` (`approve`),
`trader/trading/executioner.py` (`helper_create_order`),
`trader/trading/position_sizing.py`.

- **`whole_shares_for_notional(amount, price, multiplier)`** is the single
  amount→shares conversion: floor, postcondition
  `1 <= shares` and `shares × price × multiplier <= amount` (with a
  float-boundary step-down), and **refuse-at-zero** (`ValueError`) when the
  amount doesn't cover one whole share. Never bumps to 1 — the old
  `round(...)`-plus-bump turned a ~$340 auto-sized amount on a >$510 stock
  into a full share at inflated notional (the BRK.A-class bug). Fixed in
  **both** conversion sites: `sdk.approve()` (proposal fails with a clear
  error, transitions APPROVED→FAILED) and `executioner.helper_create_order`.
- **BUY sized by ask, SELL by bid** in `helper_create_order` (previously both
  sized off bid — a BUY was sized against the price it *wouldn't* pay).
- **Position-sizing hardening**: `spread_penalty_threshold <= 0` now disables
  the spread penalty instead of dividing by zero, and a penalty factor > 1
  can no longer produce a *negative* size that escaped the min-size refusal
  (clamped to 0).

### 3. Restricted unpickler in the ZMQ layer

File: `trader/messaging/clientserver.py`. Tests:
`tests/test_serialization_security.py`, `tests/test_serialization.py`,
`tests/test_clientserver_rpc.py`.

- **`_RestrictedUnpickler` is ALWAYS ON** — the actual deserialization
  boundary for every dill payload (msgpack `EXT_OBJECT` *and* the raw-dill
  legacy fallback, both routed through `_decode_payload`). `find_class` is
  **type-first** (hardened after the adversarial review — see Remediation
  below): a resolved global is admitted only if it is a *class/type* whose
  module matches the prefix allowlist (`trader`, `ib_async`, `numpy`,
  `pandas`, `datetime`, …), OR a member of an explicit hand-audited
  `_DILL_ALLOWED_RECONSTRUCTORS` frozenset (`copyreg._reconstructor`, the
  `dill._dill` array/namedtuple helpers, `numpy…_reconstruct`/`scalar`, …),
  OR a curated safe builtin. **Every other callable — every plain function
  under any allowed prefix — is refused**, which is what closes the
  `pandas.read_pickle`/`numpy.load` re-entrant-`pickle.load` escape. Module
  gating runs *before* resolution, so an attacker-named module is never
  imported; `_DILL_DENIED_GLOBALS` additionally blocks socket-opening
  messaging classes (`RPCClient`, `MessageBus*`, …) that are types under the
  `trader` prefix. `getattr` and `dill._dill._load_type` resolve to guarded
  stand-ins (no dunder access, data types + exceptions only).
- **Known residual (tracked for tranche 2).** The type-first rule still
  admits *construction* of any non-denied class under an allowed prefix. No
  reachable RCE was found on re-verification, but two surfaces are not
  `find_class`-gated: side-effectful `__init__` (file-I/O / DoS, e.g.
  `pandas.HDFStore`), and the pickle `BUILD` opcode applying attacker state
  via `__setstate__` without passing through `find_class`. The allowlist is
  also dependency-version-dependent. The robust end state is replacing the
  dill fallback with an **explicit codec for the known wire types** (tranche
  2); until then the denylist/frozenset must be revisited on dependency bumps.
- **2026-11-14 — the residual was real; the two bullets above describe the
  boundary as it WAS** (`docs/AUDIT_2026-11-14.md` B2.1). A reviewer drove the
  real `unpack()` to a file truncation (`numpy.memmap(path, 'w+')`), a file
  write (`getattr(ndarray, 'tofile')`), an arbitrary call (`DataFrame.eval`)
  and a `setattr` on the live `RiskLimits` class (BUILD); fixing those turned
  up command execution through `dill._dill._create_namedtuple('Popen', (),
  'subprocess')` — one of the "hand-audited" reconstructors — and two numpy
  `__setstate__` segfaults. The boundary now enforces at the instruction that
  does the work, not only at name resolution: names are an EXACT
  `(module, qualname)` table (`_DILL_GLOBALS`; no prefixes, no pandas, four
  numpy names), REDUCE calls only what that table resolved (by identity) and
  only with checked arguments, dataclasses are allocated and never
  constructed, `getattr` returns one exact `(owner, attribute)` pair, BUILD
  writes only to an object the same payload allocated, and numpy state is
  validated before numpy sees it. That needs the pure-Python unpickler (the C
  one exposes only `find_class`): a Ticker decodes in 0.14 ms instead of
  0.02 ms. The allowlist is still dependency-version-dependent, now loudly:
  `tests/wire_corpus.py` + `TestAllowlistShape` fail the suite when a library
  moves or adds a wire class. The explicit codec remains the end state.
- **Poisoned payloads produce structured errors, not silent death.** An
  undeserializable RPC request gets an error *reply* (req_id recovered from
  the msgpack framing) so the client sees `DillDeserializationError` with the
  reason instead of a blind timeout; an unserializable RPC *response* also
  degrades to an error reply. On PubSub and the MessageBus a poisoned message
  is dropped loudly and the read loop continues — **one bad message no longer
  tears down the ticker subject or the signal subscription**.
- `MMR_DILL_STRICT=1` and `set_dill_whitelist(...)` are unchanged as outer
  layers (strict mode disables the dill fallback entirely; the whitelist
  additionally restricts the top-level loaded type).

### 4. Strategy gauntlet — "no hash, no live"

Files: `trader/data/gauntlet_store.py` (new),
`trader/simulation/synthetic_markets.py` (new), `trader/mmr_cli.py`
(`strategies gauntlet` + deploy/enable refusals),
`trader/strategy/strategy_runtime.py` (`_gauntlet_allows_arming`). Tests:
`tests/test_gauntlet.py`.

- `mmr strategies gauntlet strategies/foo.py --class Foo [--min-psr F]
  [--name NAME]` runs four stages (five since 2026-07-30: the note under S4)
  and records the verdict:
  - **S1 — import allowlist (AST, no exec)**: denied imports (`os`, `sys`,
    `socket`, `subprocess`, `requests`/`urllib`/`http`, `ib_async`,
    `trader.messaging`, `trader.sdk`, `importlib`, `ctypes`,
    `multiprocessing`, `threading`, `pickle`, `dill`, `shutil`, …) **fail**
    with line numbers; unknown-but-not-denied imports are warnings only. S1
    failure skips S2/S3 — the module is never imported.
  - **S2 — lookahead**: `assert_no_lookahead` walk-forward consistency over
    seeded trending + choppy synthetic series. `not_evaluable` (vacuous for
    `on_prices`-only strategies) counts as pass-with-note, not fail.
  - **S3 — nasty-market battery**: the strategy runs over every synthetic
    frame in `trader/simulation/synthetic_markets.py` (gaps/halts, high
    volatility, zero volume, NaN rows, trending, choppy — the same seeded
    frames the conftest fixtures now delegate to). Any exception or
    malformed `Signal` fails the stage.
  - **S4 — PSR**: probabilistic Sharpe of the latest backtest run for this
    *exact source hash*, **record-only** by default (never fails on absence);
    `--min-psr F` makes it enforcing.
  - **Note, 2026-12-20 - there are five stages.** **S5 - DSR** was added on
    2026-07-30: the deflated Sharpe, PSR re-benchmarked against every
    evaluation this source has ever had. Record-only by default;
    `--min-dsr F` makes it a gate and it then fails closed when the trial
    history cannot be read. PSR is not a gate (it scored 0.96 or more on all
    thirteen sweeps measured on 2026-07-28, overfit ones included):
    [`STRATEGY_EVALUATION.md`](STRATEGY_EVALUATION.md).
- **Verdicts are keyed by the SHA-256 of the source bytes** in the
  append-only `gauntlet_runs` table (`GauntletStore`). Edit one byte and the
  PASS no longer applies.
- **`strategies deploy` and `strategies enable` refuse without a PASS record
  for the current file's hash.** There is deliberately **no override flag** —
  edit the file, run the gauntlet again. Any failure to *verify* (unhashable
  file, unreachable store) also refuses.
- **Load-time arm gate** (`StrategyRuntime._gauntlet_allows_arming`) is the
  authoritative server-side check for `auto_execute` strategies (the CLI
  checks alone are bypassable by hand-editing the YAML). Default is
  **warn-only** (arms anyway, logs current-hash vs last-PASS-hash and the
  exact command to run) so the live roster doesn't silently disarm on a
  restart before PASS records exist on that host. `MMR_GAUNTLET_ENFORCE=1`
  (or any other value than unset, empty or `0`; one that is not exactly `1` is
  also an ERROR line) flips it to enforcing: an unverified `auto_execute` strategy
  loads **DISARMED** — still able to close attributed positions, never able
  to open. A PASS recorded afterwards arms it only when the operator runs
  `mmr strategies enable NAME` or `mmr strategies reload` (a replacement load
  under a new generation); the reconcile pass never arms it.
- **Roster smoke status** (host run, 2026-07-23): OpeningRangeBreakout and
  KeltnerBreakout **PASS**; SMICrossOver **FAILS S1** (imports `ib_async`)
  and needs that import removed before it can ever be armed again.

### 5. Invariants suite (`tests/invariants/`)

A separate, **human-owned** test suite stating the safety properties as
executable spec: exit-class orders are never refused, gates fail closed,
share conversion never exceeds the sized notional, the unpickler refuses
gadget globals, no-PASS strategies can't arm. Policy:

- The suite is the spec. **Agents may not weaken, delete, or loosen a
  property to make an implementation pass** — a red invariant means the
  implementation is wrong (or a human explicitly revises the spec).
- **Counterexamples become pinned regressions**: any field incident or
  discovered violation is added as a concrete test case before its fix
  lands, and stays forever.

---

## Remediation — adversarial review of tranche 1 (2026-07-23)

Before commit, the tranche-1 diff was run through a 3-lens adversarial review
(capital-safety, bypass-hunting, regression) with refute-first verification.
1,693 passing tests had missed **9 confirmed defects**; all were fixed and
re-verified in the same session:

- **[critical] Unpickler callable escape** — the original module-*prefix*
  allowlist admitted `pandas.read_pickle` (→ re-entrant unrestricted
  `pickle.load`) and every other side-effecting callable under an allowed
  package. Fixed by the type-first rule above; independently re-verified that
  hand-assembled `read_pickle`/`numpy.load`/`os.system`/`eval` payloads are
  refused with no code execution. Residual class-construction surface tracked
  above.
- **[major] Order-rate limit was still dead code** — `ORDER_SUBMITTED` events
  were stamped `manual` but the approve/AutoExecutor path queried `proposal`,
  so the per-hour cap never fired on the automated open path (and the direct
  path false-refused off a shared bucket). Now stamped with the real
  `orderRef` and counted per-source, exit-class submissions excluded.
- **[major] Grow-resize stranded positions naked** — `place_standalone_order`'s
  new exit-class check refused the re-created (larger) protective before the
  BUY delta filled. `execute_resize_plan` now never cancels the old stop
  without a confirmed replacement (bounded fill-poll, else the smaller old
  stop is retained).
- **[major] `approve()` ignored the contract multiplier** — an OPT/FUT
  proposal sized by bare premium was 100× oversized. Multiplier now flows into
  `whole_shares_for_notional`.
- **[major] Daily-loss gate blind after a restart** — an empty PnL cache read
  as an evaluable `0.0`. Now treated as *not-evaluable* (fail-closed on opens)
  when the account has positions or fills today, self-clearing as the feed
  warms.
- **[minor] Forex concentration regression** (`--sectype CASH` exempted),
  **gauntlet S1 dynamic-import bypass** (`__import__`/`eval`/`exec`/`compile`
  Call-node checks added; S1 documented as a static advisory scan, not a
  sandbox), **gauntlet PASS keyed by `(hash, class)`** so a sibling class
  can't inherit a verdict, **enable-gate scoped to `auto_execute`** strategies,
  and **`RiskLimits.load` falls back to defaults** on a bad key instead of
  crash-looping trader_service into the supervise circuit breaker.

## Tranche 2 — in progress (2026-07-23)

**Phase 0 — verification toolchain (shipped, dev-only).** `ty` (Astral, pinned
`0.0.63`) type-checks the kernel (`trader/trading/`) via `uv run ty check`;
`scripts/ty_gate.py` gates on "no diagnostics beyond the recorded baseline"
(`scripts/ty_baseline.json`) so new code must type-clean while the pre-existing
23 are burned down per-file. `scripts/invariants_guard.py` + `.pre-commit-config.yaml`
enforce the spec-protection rule (no single commit may touch both
`tests/invariants/` and implementation — the repo has no CI, so pre-commit is
the enforcement point). The workflow is encoded in the `mmr-verification` skill.
`pydantic` v2 is now a runtime dependency (used for validated value objects;
came in nearly free via FastAPI). None of the tooling enters the container.

**Note, 2026-12-20 - the type gate has two scopes, and the 23 are gone.** The
command is `uv run python scripts/ty_gate.py`. The kernel scope
(`trader/trading/`, seven files of `trader/strategy/` with `auto_executor.py`
among them, `trader/rebalance/`, `trader/lowfreq_live/`: 75 files) is held at
zero diagnostics - its baseline `scripts/ty_baseline.json` is `{}`. The
advisory scope (`trader/data/`, `trader/simulation/`, `strategy_runtime.py`,
`sdk.py`, `config.py`, `container.py`: 47 files) has a baseline of its own,
`scripts/ty_baseline_advisory.json` (87 recorded diagnostics), and can only
ratchet down. Run once on `32b84941` (2026-12-20): kernel 0, advisory 84,
none beyond baseline. The gate fails closed since 2026-07-25 ("Verification
hardening", below).

**Phase 1 — `ApprovedOrder` capability token (shipped).** File:
`trader/trading/approved_order.py`. The single IB chokepoint
`TradeExecutioner.subscribe_place_order_direct` now accepts **only** an
`ApprovedOrder`; the token is minted (`mint_approved_order`) exclusively at the
authorization points (executioner `place_order`, `place_expressive_order` legs,
exit-class `place_standalone_order`) *after* the tranche-1 exit-class/risk-gate
decision, carrying `is_exit` + the tri-state check record. A path that skips the
gate cannot construct the argument, and `ty` flags the attempt — "every order
went through the gate" is now a checked type invariant, not a convention.
Deliberately a frozen `__slots__` class, **not** a Pydantic model: the Phase-1
adversarial review proved a `BaseModel`'s public `model_construct`/`model_copy`
forge a sink-accepted, type-clean token with no sentinel; the plain class has no
such bypass, is frozen, and refuses serialization (`__reduce__`). Residual
(malicious in-process reflection of the sentinel) is closed only by Phase 3
subprocess isolation. Invariants: `tests/invariants/test_approved_order.py`
(including the forge vectors pinned as regressions).

**Phase 2 — proposer/approver split (in progress, 2026-07-23).** Files:
`trader/trading/trading_runtime.py` (`Trader.__init__`,
`place_expressive_order`), `trader/messaging/trader_service_api.py`
(`place_expressive_order`), `trader/sdk.py` (`approve`, `proposal_detail`),
`trader/mmr_cli.py` (`_role_allows`/`_ROLE_CAPABILITIES`, dispatch gate,
`proposals show` trusted/untrusted render, `approve --approver-key`),
`config_defaults/trader.yaml`. Tests: `tests/test_role_gate.py`,
`tests/test_approver_tier.py`, `tests/test_backward_compat_phase2.py`,
`tests/invariants/test_gate_properties.py` (tier properties), extended
`tests/test_auto_executor.py`. **The threat model** is one agent context that
both PROPOSES trades and runs `approve`, with news/ideas/scanner text flowing
into that context — a prompt-injection channel aimed at the approve
capability. Three defenses, **all defaulting OFF/operator** so the current
human workflow AND the auto-executor are byte-identical on deploy:

- **Server-side NOTIONAL tier (the enforcement boundary).** The axis is the
  order notional **recomputed server-side**, un-forgeable by a proposer.
  Enforcement is unified in one method, `Trader.enforce_approver_tier`, called
  on **every** exposure-increasing path — the `approve()`/`place_expressive_order`
  proposal flow AND the direct `place_order_simple`/`executioner.place_order`
  buy/sell path (an adversarial review found the first cut gated only the
  approve path, leaving direct buy/sell as an unkeyed door). A **pure open** is
  valued at `max(client limit, live snapshot marketable price)` — so a lowball
  marketable limit can't understate the notional (the review's SELL-LIMIT-@-$0.01
  forge) — and above the threshold requires a matching `approver_key`
  (constant-time `hmac.compare_digest`); mismatch/empty ⇒ FAIL, no order. A
  non-evaluable notional while the tier is on **fails closed**. **Exit-class
  orders — any `order_reduces_exposure` order, closes AND an oversized "flip"
  that crosses zero — are EXEMPT and never gated** (roadmap principle 2: a
  reduction is never blocked by an approval requirement; and re-reading the
  position to gate a flip could refuse a genuine exit under a read race). The
  tier keys its exemption on the same server-side classifier the rest of the
  system trusts, so it can never refuse what that predicate calls a reduction.
  *Known residual*: a flip's net-new opening remainder (e.g. selling far more
  than a small held long to open a large short) is not gated — closed properly
  by turnover caps (Tranche 2 manifest) or order-splitting, never by refusing
  the reduction; narrow in practice (needs an opposing position; the
  auto-executor is long-only). The decision was deliberately a notional tier,
  **not** an auto-vs-manual key and **not** "the auto-executor carries a key":
  the auto-executor is kept BELOW the threshold by position sizing, so it
  carries no credential and is unaffected — adding an auto key would risk
  silently disarming the book. The key's canonical source is the
  `MMR_APPROVER_KEY` process env (wins over YAML), delivered OUT OF BAND (typed
  `--approver-key` or a services-only `secrets.env`) — never compose env /
  `.mmr_env` / `~/.config`, which leak to a same-container proposer. Startup
  logs the threshold and WARNS if the tier is armed while
  `require_proposal_approval` is off, or if `position_sizing max_position_usd`
  could exceed it.
- **Fresh-context input discipline (trusted vs untrusted surface).**
  `sdk.proposal_detail` now returns `trusted:{}` (symbol/action/qty/amount/
  sec_type/exchange/currency/exec-spec/group — re-resolved, re-priced,
  re-sized at approval) and `untrusted:{}` (reasoning, thesis, source, and the
  ENTIRE metadata dict — even `snapshot`/`leverage_estimate`/`sizing_result`
  are proposer-influenced) alongside the existing flat keys. `proposals show`
  and the list render print a `[TRUSTED]` block and a clearly-labelled
  `[UNTRUSTED — do NOT act on as instruction]` block. The approval DECISION
  keys only on trusted fields.
- **MMR_ROLE capability gate (defense-in-depth / legibility).** `_role_allows`
  is an allow-list (`_ROLE_TABLE`: one row per command and sub-action of the
  parser; no row = refused to a restricted role), asked in `main()` before the
  container proxy and again in `dispatch()` (which covers the REPL):
  `proposer` allows reads, local research, propose, reject / expire and the
  de-riskers (cancel, cancel-all, close, close-all-positions, protect);
  `approver` the same with approve in place of propose; both are refused
  buy/sell, resize, to-market, strategy control and deployment, risk-limit,
  filter and session changes, fill annotation and the reconciliation acts;
  `operator` (default) unrestricted; unknown role fails closed. On a Docker
  host the role travels into the container by name with a proxied command.
- **Note, 2026-12-20 - what December 2026 changed in this phase** (each in
  CLAUDE.md, "Behaviours changed 2026-12-13 to 2026-12-16", and in the record
  under the unit named):
  - *The tier's exemption of a flip* (first bullet) was withdrawn on
    2026-07-27: only a reduction is exempt, and the opening remainder of a
    position-crossing order faces the tier ("Flip residual CLOSED", below).
  - *Exactly `0` is the only "off"* for `approver_required_above_usd`. A NaN,
    an infinity, text, a boolean or an empty value is no threshold: it refuses
    every opening at the tier, and a service started with one holds a
    configuration finding and sends no opening at all (D27).
  - *Under `require_proposal_approval` a direct order never carries the
    authority to open.* The RPC passes `allow_open=False` for every direct
    order; its own look at the position is an early refusal only, and the
    server places what reduces the position it reads under the account order
    lock (U01).
  - *Only a proposal id that is exactly an `int` authorises an opening*:
    `7.0`, `'7'` and `True` name the same stored row and authorise nothing
    (D95).
  - *`approve` sends the size that was reviewed* (the quantity column, or the
    whole-share sizing of the amount), never a size read back from the
    untrusted metadata (U05).
  - *The trusted block* lists EVERY `ExecutionSpec` field (held to
    `dataclasses.fields(ExecutionSpec)` by
    `tests/test_propose_review_surface.py`) and carries `con_id`, the conId
    approval is pinned to, with `con_id_check` (U06, D83). Known and not
    repaired, found in the paper session of 2026-12-20: from the command line
    `con_id_check` always reads `not checked: ...`, because `proposals show`
    is a local command and the check asks trader_service's catalogue
    ([`AUDIT_ROADMAP.md`](AUDIT_ROADMAP.md), Cluster K).
  - *The role gate* is the allow-list described in the bullet above since
    D80; it was a deny-list, asked after the container proxy.

**Phase 2b — proposer context isolation (DESIGNED, not built — 2026-07-23).**
The Phase-2 tier is already an un-forgeable, server-side hard boundary for
*above-threshold* capital (the key is required in `enforce_approver_tier` and
recomputed notional can't be forged). So 2b has exactly **one job: the proposer
context must not be able to READ the approver key.** If the key is unreadable by
the proposer, the tier is a hard boundary; if it's readable, the tier is
theater. Everything below the threshold stays the proposer's (and the
auto-executor's) envelope by design — the tier, not isolation, bounds
capital-at-risk-per-decision.

**Go-live requirement (operator's stated intent).** Once live, no LLM loop
working with MMR may be able to execute a trade in violation of MMR's configured
policy (human-in-the-loop or not), no matter how it is prompted. Running the
proposing agent via `docker exec` is acceptable **only during development**; a
live autonomous loop must run in an isolated context per this design.

*Two findings that shape the build (traced 2026-07-23):*
- **The DB handle is a leak as bad as the key.** `propose` writes *directly* to
  the shared `mmr.duckdb` (no propose-over-RPC exists), and that same file holds
  the event-store audit trail, the **gauntlet PASS records** that enforce "no
  hash, no live," and the proposal state machine. A proposer with a handle to
  that file could forge a gauntlet PASS, tamper the audit trail, or self-CAS a
  proposal `PENDING→APPROVED`. So a naïve "separate container that mounts the DB
  volume" is a *regression*, not a fix. Host-side proposing is also **silently
  broken today**: a host `mmr propose` writes to a host-local DuckDB the
  container never reads (the named-volume/host-dir split). The prerequisite is
  to **RPC-back propose/list/reject** so the proposer holds no DB handle.
- **Direct-gateway hole.** IB Gateway's API is read-write (`READ_ONLY_API=no`)
  and its ports are host-mapped, so any proposer that can *route to the gateway*
  can `ib.connect()` and place orders directly, bypassing every trader_service
  gate. Isolation must also deny the proposer gateway reachability.

*The build (when it happens), in order:*
1. **RPC-back the proposal store.** Add `create_proposal` / `list_proposals` /
   `get_proposal` / `reject_proposal` `@rpcmethod`s on trader_service (which
   already holds a `ProposalStore`); the CLI/SDK prefer the RPC store when a
   service is reachable, falling back to the local store only when it isn't
   (keeps today's service-down and in-container workflows identical). Additive;
   does not touch the executioner, risk gate, or auto-executor.
2. **Secret-delivery channel.** Deliver `MMR_APPROVER_KEY` into **only** the
   trader_service child process env at runtime, via a compose **secret** (a
   root-owned `0600` file *outside* `$HOME` and outside every bind-mount,
   mounted at `/run/secrets/approver_key`) — never compose `environment:`, never
   `.mmr_env` (sourced by every login shell), never `~/.config/mmr` (bind-mounted
   and proposer-readable), never `trader.yaml`. Wrap only the trader_service
   launch in `scripts/start_services.sh` with `env MMR_APPROVER_KEY=$(cat /run/secrets/...)`.
   `approve` resolves the key from that root-only file so the in-container
   operator types nothing (no `/proc/<pid>/cmdline` / shell-history exposure).
3. **Proposer launch model** (given "usually host, occasionally docker"):
   *primary* = host-side proposer over RPC (`127.0.0.1:42001/42005`,
   `MMR_ROLE=proposer`, never enters the container, key lives only in the
   container) once (1) makes host proposing real; *fallback* = a dedicated
   **unprivileged `proposer` unix user** in the container (distinct UID from the
   root services and from `trader`, so it can't read `/proc/<svc>/environ` or the
   `0600` secret) exec'd via a new `docker.sh -P`. A whole new `mmr-proposer`
   compose service (variant A) is *not* recommended unless containerized
   isolation with a gateway-excluded network is specifically wanted.
4. **Deny gateway reachability** to the proposer (network scoping for a
   container proposer; for a host proposer, the host must not expose the gateway
   ports to the agent user, and — see below — the agent user must lack Docker
   access).

*The load-bearing decision (D1):* **the proposing agent's host context must NOT
have Docker access.** A host agent in the `docker` group can
`docker exec -u root mmr … cat /run/secrets/approver_key` and the entire model
collapses — no in-container secret is safe from a host caller that can become
root in the container. Host isolation holds only if the live loop runs as a
dedicated restricted host user with no docker socket and no ownership of the key
file. (This is why `docker exec` is a *development-only* convenience.)

*Verification (prove, don't assert):* **P1** the proposer context cannot read
the key — `env`/`grep`/`docker inspect .Config.Env`/`/proc/<svc>/environ` all
come up empty from the proposer, root positive-control succeeds; **P2** the
proposer cannot execute above threshold via any reachable path (role gate, raw
`place_order_simple`, raw `place_expressive_order` after force-CASing a proposal
to APPROVED) — each returns the tier refusal, no order (pin in
`tests/invariants/`); **P3** services + auto-executor unaffected (`mmr verify`,
auto-exec sized opens still fill below threshold, closes never gated).

*Staging:* land (1)+(2)+the `proposer` user with the full suite / invariants /
`ty` gate green; deploy with the **tier still OFF** (pure no-op on execution, so
any regression is in proposing, caught on paper without capital risk); confirm
host propose now round-trips to the container store; only then populate the key
file, set the threshold above the auto-executor ceiling, and run P1/P2/P3 — so
there is **no window where a real key sits on a leaky surface.**

**Note, 2026-12-20 - Phase 2b is still designed and not built, all four
steps.** The proposal store is not RPC-backed: `propose`, `proposals` and
`reject` are local commands that open the DuckDB file themselves, and
trader_service has no RPC for them. The secret-delivery step is unit D82 of
the December plan (decision 13 of 2026-12-13: the SDK sends only the approver
key it is handed, and the launcher gives the key to trader_service alone) and
was never started (the record, "Not built").
What December did build towards it is in Phase 2 above: the role gate is an
allow-list asked before the container proxy, the CLI's container proxy never
forwards the approver key, and the skill helper's `approve` takes no key
argument (a key reaches it through the environment or not at all). None of
that keeps a same-host proposer from reading the key or the database: the
isolated context the go-live requirement above asks for does not exist yet.

## Verification hardening — SHIPPED (2026-07-25)

> For an introduction to the tools themselves — contracts, property testing,
> symbolic execution, mutation testing — see
> [`VERIFICATION_TUTORIAL.md`](VERIFICATION_TUTORIAL.md).

A review of the verification toolchain itself ("who verifies the verifier"),
prompted by the observation that a tool reporting success is not the same as a
tool having run. Findings and fixes:

- **The `ty` gate failed OPEN.** It ignored the subprocess return code and
  regex-parsed stdout, so a missing/crashed/renamed `ty` parsed to zero
  diagnostics, hence zero regressions, hence "gate OK" with exit 0 — on the only
  enforcement point in a repo with no CI. It also then advised `--update`, which
  would have written an EMPTY baseline over a real one. Now fails closed on a
  non-zero exit or a missing summary line, `--update` included.
- **The exit-class decision was invisible to every layer.** A targeted backdoor
  (`if qty > 1000: return True`, permitting unlimited naked shorts past the
  filter, leverage check, risk gate, approval requirement AND the approver tier)
  passed all 41 invariants and all 1882 tests: the spec MOCKED the predicate, it
  carried no `deal` contract so CrossHair never saw it, `trading_runtime.py` was
  outside the mutation scope, and the unit examples all used qty <= 150.
  Extracted to `trader/trading/exit_class.py` — pure, contracted, CrossHair-clean,
  mutation-covered — with a Hypothesis property whose central claim is
  QUANTITY-INDEPENDENCE, so no size threshold can hide inside it.
- **`ApprovedOrder` was not the type invariant it was described as.**
  `mint_approved_order` verifies nothing, so the type only ever proved "someone
  called mint", not "the gate ran". Authorization evidence is now demanded where
  the token is SPENT (the placement chokepoint refuses an exposure-increasing
  token carrying no passing gate record), which also covers every future mint
  site. Exit exemptions must additionally name their justifying rule
  (`ExitReason`), enforced by an AST walk over every mint call.
- **Coverage rot made mechanical.** The live-order path (`auto_executor.py`,
  `strategy_runtime.py`, `sdk.py` — ~6.7k lines) was in NO ty scope;
  `auto_executor` was already clean so it went to the kernel at zero. Tests now
  fail if a new module under `trader/trading|strategy/` lands in no scope, if a
  `@deal`-contracted function is missing from CrossHair's TARGETS, or if a spec
  file is absent from the mutation oracle (adding one changed nothing until it
  was listed — the file existed, passed, and measured zero mutants).
- **The mutation score is now machine-checked** (`scripts/mutation_baseline.json`,
  `run_mutation.sh check`) instead of a stale shell comment, and fails closed on
  a missing baseline or an unexercised module.

Residual, recorded rather than fixed: ~~a flip's net-new opening remainder
stays ungated~~ **CLOSED 2026-07-27 by order-splitting** — see the entry below; ~~`check_leverage` still fails OPEN~~ — **CLOSED 2026-07-26**
(operator decision): `check_leverage` and the whatIfOrder call site now refuse
opens on unreadable inputs like every other gate, with the tri-state skip
states carried as the refusal's evidence. Exits never reach the margin section.
`PortfolioState.net_liquidation_evaluable` was the third item here and is now
closed (below).

---

---

---

---

## Stale-bar gate fails CLOSED, and an exemption audit — SHIPPED (2026-07-28)

**The gate.** A bar much older than its own interval means a stalled feed or a
reconnect flush, and opening at current market off it is trading on garbage.
The gate refuses such opens (3x bar size by default) and never applies to
closes. It needs two inputs, and missing either used to make it silently not
run:

* `bar_age_seconds is None` — the bar timestamp could not be dated
* `bar_size_seconds <= 0` — the interval could not be resolved

Both now refuse. That brings the last gate input into line with the rest of the
system (daily PnL, NetLiquidation, position value, and the leverage check since
2026-07-26 all refuse an open they cannot evaluate). Refusing is the benign
direction here because the check is OPENS ONLY: the worst case is no new
positions, while existing ones still exit and the broker-side disaster stops
are untouched, so the book stays closeable even if it refused everything.

**The second input was the real defect, and it was not in the gate.**
`SignalWork.bar_size_seconds` defaulted to `0.0`, which the gate read as
"interval unknown". Production always set it. No test ever did. So a
safety-critical input had a default that switched the check off, every caller
inherited it, and no test could reveal it. The field is now required: a caller
who forgets fails at construction instead.

**What that exposed.** Removing the default failed 31 tests at once. They had
been exercising the open path with the gate disabled, several against a
hardcoded bar timestamp three weeks stale. Fixing them moved auto_executor's
mutation score from 72.4% to 86-90% without changing a single assertion. The
tests were not checking what they appeared to check, and nothing could have
shown that while every caller shared the disabling default.

**Exemption audit (same day).** Every path that can skip a safety check was
walked: `skip_risk_gate` (deprecated and ignored server-side), the exit-class
predicate (two mismatches fixed 2026-07-27, now resolved through one function),
`POSITION_CLASSIFIED` (corroborated at the chokepoint), `VALIDATED_STANDALONE`
(validated on direction AND magnitude, fail-closed on an unreadable position),
`allow_open`, and the RPC surface (dotted traversal refused, so no client can
walk to `place_order_simple` around the gate). One gap found and closed:
`PROTECTIVE_CHILD` is the only exit exemption nothing corroborates, and its
justification — the leg reverses the entry, matches its quantity, and is
parented to it — was asserted in comments and enforced by nothing. Now pinned
across BRACKET/STOP_LOSS/TRAILING_STOP on both long and short entries, and
verified non-vacuous by injecting each violation.

**Still open:** turnover caps are built and calibrated but OFF in the live
config; enabling is a one-line change and is safe mid-session since the
legacy-history fix.

---

## Turnover caps — SHIPPED, default OFF (2026-07-27)

The last unbuilt control from Tranche 2, and the complement to everything above.

**What no other limit does.** Every existing gate is per-ORDER: position size,
leverage, daily loss, open-order count, approver notional. None bounds
cumulative activity, so this passes every check indefinitely:

```
open 100 shares   (within size limit, gated, approved)
close             (exit-class, ungated, unrefusable)
open 100 shares   (gated again, approved again)
...
```

No single order is wrong. The damage is commissions, slippage and market impact
bleeding out over hours, plus a wash-trade pattern that looks bad to a broker.
`max_signals_per_hour` is the nearest existing control and counts ORDERS, not
value: 20/hour is trivial at $500 each and $1M at $50k each.

**Note, 2026-12-20.** `max_signals_per_hour` counts the submissions of ONE
owner, so orders that each carry a label of their own are never limited by
it. Since December 2026 there is an account-wide count as well,
`max_opening_orders_per_hour` (off by default; the note under tranche 1's
rate limit). It too counts orders, not value: the turnover caps below are
still the only limit on cumulative notional.

**Why it can exist at all.** The obvious objection is that a turnover cap could
refuse an exit, which breaks the rule the whole system rests on. It resolves
cleanly: **you cannot churn without opening.** Cap the OPENING side and the loop
halts at the cap while every close stays untouchable. That also means the check
drops into `risk_gate.evaluate()` and inherits exits-exempt, tri-state
recording, and fail-closed behaviour with no new exemption path — which matters,
since three of the four bugs found on 2026-07-27 were exemption paths
disagreeing with each other.

**A prerequisite that nearly made it useless.** `ORDER_SUBMITTED` recorded
`price=order.lmtPrice`, and ib_async leaves an unused numeric field at
`UNSET_DOUBLE` = `sys.float_info.max`. Verified in the live event store: market
submissions sit at `1.7976931348623157e+308`. Nothing looked broken, because the
only consumer was the order-rate limit, which counts rows and never reads value.

The sentinel is the dangerous part, and not for the predicted reason. It is
FINITE and POSITIVE, so it passes the natural `isfinite(price) and price > 0`
guard — including the first version of the new valuation. At a quantity of 1.0
the product stays finite, so that version reported a $1.8e308 notional as VALID.
One of those in a cumulative total exceeds every conceivable cap forever: not a
fail-open, a system-bricking fail-closed. Now rejected in the pure kernel AND
stripped at the boundary, and pinned in `tests/invariants/test_order_notional.py`.

**Design.**

| decision | choice |
|---|---|
| Unit | Notional USD (shares are not comparable across instruments) |
| Scope | Per-strategy AND account — per-strategy catches a runaway, the account cap catches ten strategies each just under their own |
| Window | Per trading day: predictable reset, and a refusal an operator can explain |
| Source | Event store, so it survives restarts. In-memory counters would reset on every crash, and `supervise()` restarts automatically — a crash loop would hand back a fresh budget each time |
| Default | `0.0` = OFF, so deploying is byte-identical until an operator opts in |

**Calibration decides whether it works.** A cap that trips in normal operation
gets raised or switched off, and then protects nothing. Measured from 7 live
paper days: peak day $5,856 (mostly manual probe traffic that day), peak genuine
strategy-day $1,241. Recommended values are in `config_defaults/trader.yaml`
with that rationale attached, and the instruction to re-measure rather than
copy them.

**A footgun, found by enabling it live, then removed.** The first cut refused
opens while ANY of the day's opening submissions could not be valued, on the
principle that a lower bound is not a bound. Enabling it on the deploy day
therefore refused a 1-share proposal with "14 of today's opening submissions
cannot be valued, so today's turnover (>= $1,859) is only a lower bound". Every
open would have been refused for the rest of that day.

Technically fail-closed, and practically a trap: it turns "switch on a safety
control" into "stop trading", which is exactly how a control gets switched off
again and left off. The cause was that two very different situations were
collapsed into one:

* **Legacy** — the row predates notional recording, so the key is simply
  absent. Nothing is wrong; there is history from before the feature existed.
  Now counted, logged as a lower bound, and allowed to proceed. It clears at
  the day boundary by itself.
* **Live** — this build placed an order and could not value it. That is a real
  degradation of the input the cap runs on, and still refuses, with a message
  pointing at market data rather than at history.

A second fallback shrinks the live case further: a submission that could not be
valued at placement is valued from its FILL, which carries a real
`avgFillPrice`. Re-measured on the same day's data, that took the unvaluable
count from 14 to 2, with 0 live failures — and the 2 remaining were correctly
handled as legacy. Re-verified live: the identical proposal that had been
refused was approved and executed.

The live config is left with the cap OFF (the shipped default). It is now safe
to enable mid-session.

**What it does not cover.**

* Forex (`sec_type` CASH) is exempt, for the same reason concentration exempts
  it — a currency conversion is not a position and its notional is not
  comparable. Turnover in a CASH pair is real, so this is a gap, not a
  judgement that it does not matter.
* A single oversized order: that is sizing, the approver tier, the risk gate.
* A bad position held too long: that is the protective stop.
* Cancel/replace storms on the EXIT side: bounded in notional (you can only
  close to flat) but not in order count, and the count limit skips exits.

**Verification.** 27 behavioural tests, and the mutation gate did the real work.
The first measurement dropped both touched modules well below baseline (87.7% /
85.6% against 95.9% / 90.9%) with 51 survivors, nearly all genuine test gaps
rather than equivalents. Two findings came out of the code rather than the
tests: a fail-closed branch that was UNREACHABLE (concentration already refuses
that input upstream), i.e. protection-shaped dead code, now removed with a note
so it is not re-added; and a zero-notional order that was refused and now
correctly contributes nothing. Final: 97.3% / 91.9%, both above baseline, 8
documented equivalents. The full survivor triage is in
`scripts/run_mutation.sh`.

---

## Flip residual CLOSED — order-splitting (2026-07-27)

The last documented hole in the exit-class rule. Exit-class is direction-aware
and not size-clamped, so with 3 shares held a `SELL 5` was labelled an exit and
all five shares skipped every gate: three closed a position, two opened a short
that nothing checked.

**Confirmed live before fixing.** `mmr sell QBTS --limit 19.40 --quantity 5`
against 3 held was accepted and submitted with no refusal from the trading
filter, the leverage check, the risk gate, the approval requirement or the
approver tier. It failed to execute only because IB held it for the next
session, which was a separate bug (the missing `outsideRth`, fixed in the same
session). The resting order was cancelled before it could fire unattended.

**Why "clamp the classifier" is the wrong fix.** Clamping makes an oversized
close *refusable*, and a refusal blocks the whole order including the
legitimate reduction. Someone fat-fingering a close in a falling market would
have their exit rejected for being too big. Refusing a reduction is worse than
any limit the refusal would enforce, which is the rule that created the
residual in the first place.

**The fix.** The order was always two economically different things wearing one
label. `trader/trading/order_split.py` decomposes it:

```
held +3, SELL 5  ->  reduce 3  (exit-class, ungated, never refusable)
                   + open   2  (new short exposure, fully gated)
```

- The reduction is placed **first**. A refused remainder therefore leaves the
  caller flat rather than stuck in the position they asked to leave.
- The remainder carries `force_open=True` so it cannot be re-classified as an
  exit by a position read that still shows the pre-reduction size.
- Both order paths split: `place_expressive_order` and the direct
  `place_order_simple` (the path a human uses, and the likeliest place for an
  oversized close to be typed by accident).
- Any exit spec (bracket, trailing stop) rides with the **remainder**, since
  the new position is what needs protection; the reduction is a plain close.

**It did not work the first time.** Splitting was correct and still left the
hole open on the direct path, because a gate UPSTREAM of the splitter had
already exempted the order. The RPC layer asked
`order_reduces_exposure(contract, action, FULL quantity)` — direction-aware and
not size-clamped, so `SELL 3` against 1 held answered "exit" and the whole
order skipped `require_proposal_approval`, opening half included. The splitter
downstream then placed both halves past a gate that had decided not to look.

Found live within minutes of deploying the split, by running the control
alongside the probe:

| probe | held | result |
|---|---|---|
| `mmr sell GOOGL --limit 900 --quantity 3` | 1 | **placed both halves** |
| `mmr sell AAPL --limit 900 --quantity 2` | 0 | correctly refused |

Same path, same session, same config. Without the control the first result
looks like the split working.

The fix makes `Trader.split_for_order()` the ONE place that answers "how much
of this opens exposure" — the proposal gate, the approver notional tier and
both order paths now call it, and the gate passes `allow_open=False` down
rather than computing a quantity upstream and trusting it. The tier's
`_opening_exposure_quantity` had been a second implementation of the same
question, resolving the position slightly differently; it is now a thin
accessor.

**The transferable lesson.** A decomposition is only as strong as the agreement
between everyone who classifies the thing being decomposed. Two components each
asking a locally reasonable question, in the wrong order, restored the exact
hole the decomposition removed. Look for the OTHER askers before declaring a
classification bug fixed.

**Applying that lesson immediately found a third.** An audit of every caller of
`order_reduces_exposure` turned up `enforce_approver_tier` doing the same
thing: it exempts anything the classifier calls a reduction, and a split flip's
opening half still reads as one, because the reduction it follows may not have
filled. So the notional tier — the control meant to stand between a compromised
proposer context and a large position — handed the remainder the very exemption
the split exists to remove. Measured: a $50,000 opening short with no approver
key was EXEMPTED as a flip remainder while the identical order from flat was
refused.

Latent rather than live, since the tier is off by default
(`approver_required_above_usd = 0`). Fixed by passing `force_open` through, not
by recomputing the opening remainder there: a second position read that came
back unreadable would gate a GENUINE exit, which is the failure this tier's
design deliberately avoids. Pure exits keep their exemption; the three cases
are pinned together so a later "simplification" cannot trade one for the other.

Worth noting how the two were found. The RPC gate needed a live probe WITH A
CONTROL — the flip alone looked like the split working, and only the plain open
short beside it showed the difference. The tier needed no probe at all, just
the grep the first bug earned.

**Verification.** Pure, `deal`-contracted (conservation, non-negativity, and
"the reduction never exceeds the position"), CrossHair-clean, 95.4% mutation
with three proven equivalents. The `deal` postcondition then rejected exact
float conservation as unachievable (`held=-1.2890519581908961`,
`BUY 513.7350762451457`): one half is pinned to `|held|` and the other is a
subtraction, so they can miss by an ULP. The spec was revised to be asymmetric
and STRICTER where it counts — summing to MORE than the request is refused
exactly, summing to less is tolerated to one ULP — and `split_order` steps the
opening half down to guarantee the exact half. Mutation testing then showed
that step-down was never exercised: it only runs when `qty > 2*|held|`, which
at ordinary sizes forces a remainder far above 1.0, so its sub-1.0 path is
reachable only at denormal magnitudes. Pinned. `tests/invariants/test_order_split.py` pins both
directions, because each alone is satisfiable by a broken splitter: one that
puts everything in `open_qty` closes the hole and makes exits refusable, and
one that puts everything in `reduce_qty` preserves exits and leaves the hole
untouched. Conservation (the halves sum to the request) is the property that
catches both, plus any arithmetic slip.

**The complementary control, turnover caps, is now BUILT** (2026-07-27) — see
the section below. Splitting bounds *classification*; a turnover cap bounds
*volume* regardless of classification, which limits the damage from any ungated
path rather than this one specifically.

---

## Verification hardening, second pass — SHIPPED (2026-07-26)

Two gaps, both found by asking the same question the first pass asked ("does the
tool actually see this?") of the code rather than the tooling.

- **The sizer could not tell "offline" from "worthless".** `PortfolioState`
  carried a bare `net_liquidation: float = 0.0`, and `sdk._get_portfolio_state()`
  returns a default instance when the RPC fails — the documented offline
  `propose` path. So a real account reading zero and an unreachable
  trader_service were the same input, and the zero case bypassed the percentage
  cap and returned the flat default size against a cap of $0. Fixed with the
  `*_evaluable` flag pattern `RiskInputs` already uses: `evaluable=False`
  (the default) keeps the offline fallback byte-identical, `evaluable=True` with
  a non-positive value refuses to size. Zero test breakage, versus 45 for the
  naive fix that refused on the value alone.

  The spec's Hypothesis strategies could not reach the degenerate region at all
  — widening the range barely helped (a uniform draw over [0, 5M] lands in (0,1]
  about once in five million), so the generators became a MIXTURE sampling the
  bands explicitly. A property was also missing from the other side: a measured
  POSITIVE account must never be refused as worthless. Cap properties
  structurally cannot catch an over-eager refusal, because refusing always
  satisfies an upper bound. Mid-change the mutation gate FAILED on a regression
  this introduced — the first time it caught something rather than merely
  recording a number.

- **The structural check guarded the wrong path.** `OrderValidator` rejects
  malformed orders (bad action, non-positive/NaN quantity, a priced order type
  with no price) and has done so correctly for years. It ran only under
  `ExecutorCondition.SANITY_CHECK`, whose sole caller is `place_order_simple` —
  `mmr buy` / `mmr sell`, the path with a human watching. Every automated order
  (approve, the AutoExecutor's opens and closes, every bracket leg, the
  protective stop) reaches IB through `place_expressive_order` →
  `subscribe_place_order_direct` and was never structurally checked. Meanwhile
  `place_expressive_order` takes `quantity: float` from the client without
  checking it is positive or finite, and `ExecutionSpec.validate()` rejects a
  missing limit price but not a zero one — the same "the server must not trust
  client numbers" argument that motivates the approver notional tier.

  The decision is now `trader/trading/order_structure.py`: pure, `deal`-
  contracted, CrossHair-clean, mutation-tested (84.3% → **96.6%**, three
  documented equivalents), and enforced at the CHOKEPOINT so every path is
  covered by construction. It applies to exits too, which is not a breach of
  "an exit is never refused": a malformed order is not a working exit — a SELL
  of NaN shares reduces nothing, IB rejects it from the far side of the wire,
  and refusing it here at least names the reason. `tests/invariants/
  test_order_structure.py` pins both directions, because "nothing malformed
  reaches the broker" is trivially satisfied by a validator that refuses
  everything — and that failure mode (a close that cannot be placed) is the one
  this codebase treats as worse than any limit breach.

  Every survivor of the first measurement was a `getattr` DEFAULT mutant, i.e.
  the behaviour when an order object is MISSING a field — untested, and six of
  the fourteen changed real behaviour (three turned a refusal into an
  `AttributeError` inside the placement path; three made the default permissive,
  so an order with no quantity places one share and one with no limit price
  places a limit nobody chose). One property killed eleven of them.

- **The disaster stop could be placed AT the entry price.** The broker-side GTC
  STP SELL on every attributed open is the only protection that survives a dead
  feed or a dead strategy_service while holding — the stale-bar gate guards
  opens, nothing else guards a position already on the book. Its arithmetic lived
  inline in `AutoExecutor._ensure_protective` between two SDK calls, and every
  test of it used a $100 entry and a healthy position.

  Extracted to `trader/trading/protective_stop.py` (pure, contracted,
  CrossHair-clean, 81.8% → **92.3%** mutation) and measuring it immediately
  found a real bug: `round(avg_cost * (1 - pct/100), 2)` returns the entry price
  itself for any entry under about $0.0625 at the default 8% —
  `round(0.05 * 0.92, 2) == 0.05` — so the disaster stop sold at market the
  moment IB accepted it. Now FLOORS (rounding may only ever step away from
  entry) and refuses outright when no two-decimal price sits strictly below
  entry; the caller retries next bar. The Hypothesis property then found a
  second: flooring alone does not guarantee "never nearer than requested",
  because `target * 100` can round up onto an exact integer (at
  99999.99999999999 and 1.00001% it lands on 9899999.0). Fixed with the same
  step-down loop `order_math._floor_shares_for_notional` uses, and pinned.

  The contracts state the two things it must never do: **oversell** (an
  oversized protective SELL is exit-class, hence exempt from every gate, and
  would open a SHORT out of the mechanism whose job is to close one) and **sit
  at or above entry**. The spec states the converse too — a normal position
  always gets a stop — since both safety properties are satisfied by a function
  that plans nothing, and a naked position is what the mechanism exists to
  prevent.

- **The never-oversell clamp was not a clamp.** Both the executor's close path
  and the protective stop wrote `min(attributed_qty, broker_qty)` and then
  guarded with `if qty <= 0`. Neither survives a NaN: `min(140.0, nan)` returns
  `140.0` (the comparison is False, so `min` keeps its first argument) and
  `nan <= 0` is `False`. An unreadable broker quantity therefore passed the
  clamp AND the guard and would have sold the full attributed size against a
  position of unknown size — as an exit-class order, so the filter, the
  leverage check, the risk gate and the approver tier would all have waved it
  through. Now one contracted definition (`order_math.reducible_quantity`,
  CrossHair-checked) used by both call sites: every non-number, NaN, inf, zero
  or negative input yields 0.0.

- **Reconciliation could disarm every protective stop it owns.** The first-work
  reconcile marks attributed positions absent at the broker as
  `CLOSED_EXTERNALLY` and cancels their stops. It read absence from an empty
  dict — and `Trader.get_positions` falls back to MMR's own portfolio cache
  when `ib.positions()` is empty, with both empty for the first moments after
  trader_service connects. That is exactly when strategy_service starts pushing
  bars and the executor reconciles. The failure is silent and permanent: real
  positions lose their attribution (so no strategy will ever close them) and
  lose their disaster stop (so nothing protects them), and nothing
  re-attributes. An all-empty read is now inconclusive until it has persisted
  for `MMR_EMPTY_BROKER_GRACE_S` (default 120s); a readable book resets the
  clock. Bounded rather than unlimited, because a stale attribution blocks new
  opens — refusing forever would trade one silent failure for another.

  Tooling note: CrossHair crashed on this target (`ValueError: Exceeds the limit
  (4300 digits)`) because realizing a symbolic float can make z3 return an exact
  rational with thousands of digits, which CPython refuses to stringify. The
  gate fails closed, so a tooling limit read as a contract violation.
  `scripts/crosshair_check.py` now raises `PYTHONINTMAXSTRDIGITS` in the checker
  subprocess.

---

## Execution verification and remediation - December 2026

Between 2026-12-10 and 2026-12-19 the code between a signal or an operator
command and a broker order was assessed decision by decision, covered by
tests, and its defects were numbered and repaired in part. This section says
what that work means for this roadmap. It is not the account of the work:
that is [`VERIFICATION_2026-12.md`](VERIFICATION_2026-12.md) (the question,
the method, the counts, the limits),
[`REMEDIATION_2026-12.md`](REMEDIATION_2026-12.md) (the record: one entry per
merged repair, then what is not built and the open questions) and
[`EXECUTION_MODEL.md`](EXECUTION_MODEL.md) (the end-to-end model's manual).
The figures below were counted on the tree at `32b84941` on 2026-12-20 unless
a line names another commit; no test was run to produce them.

**What it is and is not.** Bounded evidence. A large part of the numbered
defects is still open, many of them waiting for the owner's answer rather
than for code (the summary has the counts, under "The defect register").
Everything measured against a broker was measured on the paper gateway and
the paper account; nothing was measured on a live account. The limits are
listed in the summary under "Limits of this verification" and are repeated
at the end of this section where they touch this roadmap.

### The rule that governed every repair

**A repair may refuse or report more for an OPENING order. It must not
refuse, shrink or delay an exit that goes out today.** This is principle 2
turned on the repairs themselves: a fix that makes an opening safer and
costs one exit its placement is not a fix.

It was held by a **differential of exits**. Before a repair of the order path
is merged, a table of exits and protective orders (closes, partial sells,
covers, stops, the emergency close, a strategy's close) is sent through the
tree with the change, and every order and every cancel written to the
broker's socket is compared with a column recorded on the tree before it. A
cell that differs must be listed with the owner's sentence that accepts it.
`tests/test_close_reduce_only_exit_differential.py` is the pattern. 156 test
files are named for exits (`*exits*`, `*_exit_differential`); 25 of them are
differentials by name and hold 2,019 collected tests. Repairs that could not
show it were taken out again, or are pinned against themselves (the manual,
section 10, "Made worse by a merged unit"). Where a merged repair does change
an exit, the owner accepted the change case by case and the record states
its cost. The largest is the wait for the position picture (unit W1): an
order asked while the picture is behind is delayed by up to 3 s, and an
order that waited can be served after an order of another instrument that
was asked during its wait.

Two more rules came with it and are now standing practice (the summary,
"Rules for a change"):

- **A defect that is found is pinned before it is fixed**, and the pin is
  removed only by the fix (the note under principle 3).
- **Fixtures are not unit.** A second instrument and account, an exchange
  rate other than 1, a multiplier of 100, a short position, more than one
  working order: the examples before December almost never had them.

### What it built that this roadmap planned, or that changes it

Each line names where the behaviour is described: the record's entry by its
unit id, and CLAUDE.md's section "Behaviours changed 2026-12-13 to
2026-12-16" for the operator's view.

| Roadmap item | What December built or changed | Record |
|---|---|---|
| Principle 2: what an exit can meet | An order this client did not place (typed into TWS, sent by another API client) holds its shares and is never cancelled by MMR: an exit beside it is cut to the free shares or DEFERRED, naming the order | D37, D38, D39 |
| | An exit that meets shares held for want of their release record waits whole and cancels nothing | D03b |
| | An order waits up to 3 s, before the account order lock, where the trader knows its position picture is incomplete or behind (a fill of its own order the broker's size does not reflect yet, a position row with no size, positions unread on a new connection), and is then judged afresh | W1, W1b |
| | `mmr close` only reduces, in every configuration | D34 |
| | A reduction waits for no quote; an opening is sized or valued only on a usable quote | D41, D58, D60, D61 |
| | What a placement cancelled is named by that placement on every path; after an IB rejection the displaced exits are put back, no larger than the position, and the reply says when a restored stop's cancellation had been asked for | U19, D35, D36, D57, W2 |
| Tranche 1, item 1: gates | Under `require_proposal_approval` no direct order carries the authority to open | U01 |
| | A `trader.yaml` that is not understood: the service starts, says so, refuses every opening and serves every exit | D27 |
| | No opening until a connection's set-up has completed, and none on a login that does not manage the configured account; an exit refused while a set-up is owed can be asked again | D07, D07b, D29 |
| | The order rate is counted under the owner a row is stamped with; an account-wide ceiling on opening orders per hour exists, off by default | U26, D86, D87 |
| Tranche 1, item 4: gauntlet | Any value of `MMR_GAUNTLET_ENFORCE` but unset, empty or `0` enforces; a PASS recorded after a disarmed load arms only on the operator's `enable` or `reload` | D28, D32 |
| Phase 2: proposer/approver | The note at the end of Phase 2, above | U05, U06, D80, D83, D95 |
| Tranche 2, item 3: contracts | 42 contracted functions in 15 modules became 159 in 54; 39 CrossHair targets became 152. A contract on a path an exit can pass may be asked guarded and counted, so that its failure is reported and does not stop the order: six functions are asked that way. Every other contract on the order path still refuses the placement that meets its failure, an exit included | C98, W3 |
| Tranche 3: kernel extraction | Pure decisions were extracted, most of them unchanged, from the runtime code into modules of their own under `trader/trading/` (`gate_evidence`, `reduction_capacity`, `resize_plan`, `gate_valuation`, `proposal_authorization`, `position_picture` and others), each with contracts and a CrossHair target. There is still no closed-world `trader/kernel/` | the summary, "The question, and the answer" |
| "Verification hardening" | Modules in the mutation scope: 24 became 72. Test files under `tests/invariants/`: 25 became 98. Functions under `@given`: 124 became 1,059. Test files holding a Hypothesis state machine: 1 became 23 | the summary, "The method" |

### The execution model: the standing end-to-end check

Every layer above checks one decision or one component. The execution model
checks the order path as a whole. `tests/execution_model/` boots production's
own SDK, RPC handlers, `Trader`, executioner, risk gate, journals and
`ib_async` around a simulated IB gateway (only the socket, the broker, the
clock and the ZMQ sockets are the harness's) and drives every sequence of a
stated alphabet of caller actions and broker events to a stated depth. Each
step is judged at the broker's socket by an executable specification of what
may reach the broker and what the caller may be told,
`tests/invariants/execution_spec.py` (19 rules in 52 clauses), which imports
nothing of the code it judges and is part of the owner's specification.

- **The gate is tier 2**: 15,940 sequences in 121 scenarios, three steps
  deep where opening is allowed. `scripts/run_execution_model.sh` runs it and
  says GREEN only when the run is evidence (the tier was collected whole,
  nothing was skipped) and every test passed or failed exactly as it is
  pinned. Its last runs on record are of 2026-12-19, on the tree with the
  position-picture bound at 3 s (`46e531cc` and `5735031b`): GREEN, 668
  tests, 611 passed and 57 failed as pinned.
- **A kill matrix** of 81 rows (71 seeded defects that a rule must name, 6
  declared gaps of the harness, 4 controls) checks the checker. The whole
  matrix was last run at once on an earlier tree of the fix units; on their
  final tree and on every tree since, its rows were run in parts.
- **A reach ledger** says which branches of the ten placement functions the
  exploration takes: 583 of 1,104, with a signed line for each of the other
  521. No signature has been reviewed by the owner yet.
- **When**: tier 2 before a change to the order path is pushed; the kill
  matrix on any change to the harness or the specification. Nothing runs
  either on a schedule and the repository has no CI.
- **What it cannot say**: it is three steps, two instruments, one request at
  a time and a modelled broker. The AutoExecutor, the strategy service, the
  CLI, FX, options and futures are outside it. Its pinned findings (the
  manual, section 10) are places where the order path is known to leave the
  specification; none is signed off.

### What is still open here

- **Phase 2b**, all of it (the note at its end). Until the proposer cannot
  read the approver key or the database, the tier is not a hard boundary
  against a proposer on the same host.
- **Tranche 2**: load-time enforcement of the import allowlist and no-network
  strategy workers (item 2); a reviewed grow path for resize (item 4).
  **Tranche 3** as designed. The **explicit wire codec** that replaces the
  dill fallback (tranche 1, item 3).
- **The two known limits of the order path**, both narrowed by unit W1 and
  neither closed: for a moment after a fill the next order can be classified
  on the position as it was before, where the broker's report does not come
  inside the 3 s or the fill was not this trader's own; and a close asked in
  the first moments of a connection can be refused once on a halted or stale
  quote. CLAUDE.md has both under "KNOWN LIMIT"; the model pins the first as
  FN-A, FN-AB and FN-B. On the paper gateway the wait has been seen after an
  opening fill (2026-12-19, at the earlier bound of 2 s) and, on 2026-12-20
  with every venue closed, for positions unread on a new connection (once,
  0.53 s). Nothing has filled there with the bound at 3 s, and a report that
  does not come inside the bound, two own fills inside it and a position row
  without a size have not been seen on a gateway.
- **The gates that are not re-recorded.** No mutation pass was made after the
  remediation: `scripts/mutation_baseline.json` holds floors for 23 of the 72
  modules in scope, recorded on 2026-11-15, and a pass through the runner
  cannot complete on the current tree until one test of the mutation oracle
  is put right. `scripts/coverage_baseline.json` does not exist, so the
  coverage gate fails by design; coverage was 74% of the lines and 67% of the
  branches of `trader/` when first measured on 2026-12-10 and has not been
  measured since. CrossHair has not been run over all 152 targets (147 on
  the last full run). The serial run of the whole suite was made once at
  this size and was not clean.
- **Everything the record lists**: "Not built" (each planned unit that was
  never started, with what it waits for), "Test and spec revisions the owner
  has not signed", "Checks on the paper account" (what was measured and what
  is still owed on a gateway) and "Open questions for the owner".
- **Found in the paper session of 2026-12-20 and not repaired**: five items,
  none about what reaches the broker
  ([`AUDIT_ROADMAP.md`](AUDIT_ROADMAP.md), Cluster K).

---

## Tranche 2 — designed, not built

**Note, 2026-12-20 - the heading and the text below are of 2026-07-23.** Of
the five items, 1, 3 and 5 are built, 2 in part, 4 not. Each item now ends
with its status; the item's own text is left as it was written.

Priority order is roughly as listed; items are independent unless noted.

**Verification-deepening pass (2026-07-23, in progress):** items **3** (deal
contracts + CrossHair), **5** (strategy manifest), plus **mutation testing** of
the kernel + invariants and **widened `ty` coverage** are being built this
session. Items **1** (leverage check on the direct path) and **2** (strategy
runtime isolation ladder) are **explicitly deferred to a future session** — the
two next-up items after this pass.

1. **Leverage check on the direct order path.** `place_order_simple` /
   `executioner.place_order` currently run filter + risk gate but not the
   whatIf margin/leverage check that `place_expressive_order` has; unify so
   every exposure-increasing path is leverage-checked. **(Deferred — next up.)**
   **Status, 2026-12-20: BUILT (2026-09-14).** Both paths ask one method,
   `Trader.margin_checks` (the executioner's `place_order` and
   `_place_expressive_order`), and it fails closed on an unreadable margin
   input.
2. **Strategy runtime isolation ladder.** Step 1: the gauntlet's import
   allowlist becomes *enforced at load time* (today it's a deploy-time scan —
   a passing file could still `__import__` dynamically). Step 2:
   per-strategy **no-network subprocess workers**, so a strategy cannot
   reach the SDK, the message bus, or the internet even in principle.
   **(Deferred — next up. Arguably a bigger real-world risk than any missing
   proof tool: the gauntlet is deploy-time, but at runtime a passing strategy
   is still arbitrary in-process Python.)**
   **Status, 2026-12-20: BUILT IN PART.** Since 2026-09-14 a strategy's
   callbacks run in a spawned child process per strategy
   (`trader/strategy/callback_worker.py`, `strategy_isolate_callbacks: true`
   by default): the child is handed no runtime, broker, RPC client or order
   token, a callback has a time budget, and the parent validates the returned
   signal against the current deployment generation. By its own description
   that is a liveness boundary and NOT a security sandbox: strategy code runs
   with the service user's OS permissions. Step 1 (the import allowlist
   enforced at load time) and the no-network half of step 2 are not built;
   the allowlist is still the gauntlet's deploy-time scan.
3. **Deal contracts + CrossHair** on the pure kernels (`order_math`, sizing
   clamps, gate arithmetic): machine-checked pre/postconditions. CrossHair is
   *symbolic* — strictly stronger than Hypothesis's sampling on the pure cores;
   the contracts serve as both the CrossHair oracle and a Hypothesis oracle.
   `deal` is a new **runtime** dependency (contracts live on runtime functions)
   → deploying it needs a container image rebuild, like `pydantic`.
   **Status, 2026-12-20: BUILT, and far past the kernels named here.** At
   `32b84941`, 159 functions in 54 modules under `trader/` carry a `deal`
   contract and 152 of them, in 53 modules, are CrossHair targets (`TARGETS`
   in `scripts/crosshair_check.py`; the other seven are excluded by name with
   a reason in `tests/test_verification_wiring.py`). None carries `deal.has()`
   or `deal.pure` any more: those patch the whole process around a call, so
   since 2026-12-10 the rule is `deal.pre` / `deal.ensure` under `deal.safe`,
   with purity read in the source by `tests/test_kernel_purity.py`. CrossHair
   was last run over all targets when there were 147 (none with a
   counterexample, within its time budget); the five added since were run
   alone.
4. **Grow-resize reviewed path.** A deliberate, review-carrying flow for
   `resize-positions --min-bound` BUY deltas (today refused under
   `require_proposal_approval` — see tranche 1 known consequence).
   **Status, 2026-12-20: NOT BUILT.** A grow is deferred by the server in
   every configuration (the note under tranche 1's "Known consequence"); the
   way to grow a position is an ordinary reviewed proposal.
5. **Strategy YAML manifest.** Each strategy declares its universe,
   direction, and expected turnover in `strategy_runtime.yaml`; the runtime
   enforces `min(declared, global)` — a strategy that declared "long-only,
   ≤ 3 orders/day, these 2 conids" physically cannot short, churn, or trade
   anything else, whatever its code does. This is the *strategy* verifiability
   lever — strategy profitability is not provable (markets aren't a closed
   world; statistical confidence is the honest ceiling), but strategy
   *behavior* can be made a checked invariant.
   **Status, 2026-12-20: BUILT (2026-07-25).** An optional `manifest:` block
   per strategy (`allowed_conids`, `direction`, `max_opening_orders_per_day`,
   `max_opening_orders_per_hour`) is validated at load
   (`strategy_runtime._validate_manifest`: a malformed or unhonourable
   envelope loads the strategy DISARMED) and enforced by the executor on
   OPENS only; a close is never refused for it.

## Tranche 3 — kernel extraction

1. **Extract `trader/kernel/`**: the risk gate, sizing clamp, proposal state
   machine, and order construction as **pure, closed-world** functions — no
   I/O, no clock, no globals; inputs in, decision out. Everything effectful
   (IB, DuckDB, ZMQ) stays outside and feeds the kernel explicit snapshots
   (the `RiskInputs` shape is the seed of this). Pure + closed-world is what
   makes exhaustive property testing and contract checking tractable.
2. **Optional Rust port** of the kernel behind the same signatures, verified
   with **Kani** (model checking the no-overflow / postcondition properties),
   callable from Python. Only worth it once the kernel boundary has been
   stable for a while; the Python kernel remains the reference
   implementation.

---

## Rollout sequencing — gauntlet enforcement flag

`MMR_GAUNTLET_ENFORCE` stays **unset** (warn-only; unset, empty and `0` are the
only warn-only values, anything else enforces) until every step below is
done, in order:

1. **Deploy tranche 1** to the container (sync + restart both services,
   outside market hours; `mmr verify` after — full checklist in
   `OPERATIONAL_STATE.md` 2026-07-23).
   **Note, 2026-12-20: done.** The paper stack runs the tree published on
   2026-12-19, which contains tranche 1 and everything after it. How far a
   given stack is through steps 2 to 4 is not recorded in this document:
   read `MMR_GAUNTLET_ENFORCE` in the running strategy_service's environment
   (compose does not forward it; it can arrive through `secrets.env`).
2. **Run the gauntlet in-container for the armed roster** (`mmr strategies
   gauntlet <module> --class <Class>` per armed strategy). PASS records live
   in the DuckDB the strategy_service reads — the container's `mmr_db_data`
   volume — so host-side runs do **not** satisfy the in-container arm gate.
3. **Observe one full session warn-only.** Every `auto_execute` load logs
   either nothing (PASS on file) or a warning naming the missing hash;
   confirm zero warnings for the intended roster and that the warnings for
   anything else are expected.
4. **Set `MMR_GAUNTLET_ENFORCE=1`** and restart. Verify the roster arms
   (strategies RUNNING with auto_execute on) and that unverified strategies
   load DISARMED, not dead — they must still be able to close.
5. **From then on, every source edit changes the hash**: re-run the gauntlet
   after any strategy change or the next reconcile/restart disarms it. Once it
   has been disarmed, the new PASS arms it only through `mmr strategies enable
   NAME` or `mmr strategies reload`. Make
   gauntlet-then-deploy the only path (it already is in the CLI — deploy and
   enable refuse without the PASS).
