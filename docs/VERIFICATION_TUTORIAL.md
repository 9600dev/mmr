# Hardening the LLM programming loop

### A tutorial on verification tooling, using a live trading system as the worked example

**Audience:** you know Python and OO programming, and you have written unit
tests. You now write a lot of your code by directing an LLM. You have not used
design-by-contract, property-based testing, symbolic execution, or mutation
testing. This tutorial shows you what each one does.

Everything below is real code from this repository and real output from these
tools. Every bug shown here was a real bug. Several were caught in the sessions
that produced this document.

### What MMR is

**MMR ("Make Me Rich")** is the open-source algorithmic trading platform this
tutorial lives in: [github.com/9600dev/mmr](https://github.com/9600dev/mmr),
[README](../README.md). It is a Python system that connects to
[Interactive Brokers](https://www.interactivebrokers.com/), streams market
data, runs trading strategies, and places real orders with real money. No
human confirms each order.

Three properties make it a useful worked example:

1. **Mistakes are expensive and immediate.** A bad change places an order that
   should not exist, at a size that should not be used. A filled trade has no
   undo.
2. **An LLM wrote most of it.** A human directs a model, and the model writes
   the code. That is the loop this tutorial is about.
3. **The dangerous core is small.** A few hundred lines decide how many shares
   to buy and whether an order is allowed at all. Those lines got the full
   toolchain first, and they are what sections 2 to 8 teach on. (In December
   2026 the code between those lines and the broker was held to the same
   question and did not meet it.
   [Appendix B](#appendix-b-beyond-the-kernel---the-december-2026-execution-verification)
   is what was done about that, and what was not.)

You do not need to know trading to follow along. The tutorial explains each
domain term where it first appears, and section 1 contains a
[finance primer](#a-five-minute-finance-primer).

---

## The loop this is really about

The old loop was:

```
human intent  →  human writes code  →  human reviews diff  →  ship
```

Review worked because the reviewer had written similar code, at human speed,
and could hold the change in their head. The new loop is:

```
human intent  →  LLM writes code  →  ??? →  ship
```

Be honest about what fills the `???`. It is not line-by-line review. Nobody
reads 5,000 lines of generated diff with the attention they give 50 lines of
their own. You skim, you spot-check, and you ship on the strength of "the
tests pass".

**The LLM also wrote the tests.** That is the problem.

An LLM is very good at producing plausible code and a green test suite. Those
two facts correlate with correctness, but they are not correctness, and they
fail together: the model tests what it just built, using the inputs it had in
mind while it built it. Green tests over a wrong assumption look exactly like
green tests over a right one.

So the loop has to become:

```
human intent
   ↓  stated in a form a machine can check   ← contracts, properties, types
LLM writes code
   ↓  adversarial search for where code ≠ intent   ← CrossHair, Hypothesis
   ↓  check the TESTS actually test something      ← mutation testing
   ↓  gates that cannot report success falsely     ← fail-closed baselines
ship
```

Each tool in this tutorial fills one of those arrows.

This framing also explains why a technical document stops to define finance
terms. The method depends on the human stating intent precisely in domain
language ("an order that reduces a position must never be refused") and then
encoding that sentence as something executable. If you cannot say it, you
cannot check it, and you are back to trusting the diff.

> **The uncomfortable version:** every technique here is a way of not trusting
> code you did not read. That includes code you wrote six months ago. It is
> acute when a model wrote the code ten seconds ago and is confident about it.

---

## Table of contents

1. [The problem with tests](#1-the-problem-with-tests)
   1.1. [A five-minute finance primer](#a-five-minute-finance-primer)
2. [Layer 0: types that encode permission (`ty`)](#2-layer-0-types-that-encode-permission-ty)
3. [Layer 1: property-based testing (Hypothesis)](#3-layer-1-property-based-testing-hypothesis)
4. [Layer 2: contracts (`deal`)](#4-layer-2-contracts-deal)
5. [Layer 3: symbolic execution (CrossHair)](#5-layer-3-symbolic-execution-crosshair)
6. [Layer 4: mutation testing (`mutmut`)](#6-layer-4-mutation-testing-mutmut)
7. [Layer 5: gates that cannot lie](#7-layer-5-gates-that-cannot-lie)
8. [Putting it together: how a change flows through](#8-putting-it-together)
9. [Layer 6: live testing under LLM monitoring](#9-layer-6-live-testing-under-llm-monitoring)
10. [Running everything](#10-running-everything)
11. [When *not* to reach for these](#11-when-not-to-reach-for-these)
12. [Adopting this on a real project](#12-adopting-this-on-a-real-project)
13. [Layer 7: controls that must fail](#13-layer-7-controls-that-must-fail)
14. [The loop, restated](#14-the-loop-restated)

Appendix A. [What live testing finds, and what the toolchain finds](#appendix-a-what-live-testing-finds-and-what-the-toolchain-finds)

Appendix B. [Beyond the kernel - the December 2026 execution verification](#appendix-b-beyond-the-kernel---the-december-2026-execution-verification)

---

## 1. The problem with tests

Here is an ordinary, sensible unit test:

```python
def test_shares_for_amount():
    assert whole_shares_for_notional(1000.0, 100.0) == 10
```

(*Notional* is the cash value of an order: `quantity × price`. This function
answers the question "I want to spend $1,000 and the price is $100, so how many
whole shares?" A short [finance primer](#a-five-minute-finance-primer) below
defines terms like this.)

It passes. It will keep passing. It also tells you almost nothing, because it
checks one point in a two-dimensional input space, and you chose that point
while you already believed the code was correct.

The stakes are high here. MMR converts a dollar amount into a share count on
every automated trade, and a wrong answer spends real money. The bug that
motivated `order_math.py` had exactly this shape: an ad-hoc
`round(amount / price)` plus a "bump to at least 1 share" turned a ~$340 sized
order on a >$510 stock into a full share. That is an overspend, produced by
code that passed its tests.

The tools below each attack a different blind spot:

| Blind spot | Tool | What it is |
|---|---|---|
| "I only tested the inputs I thought of" | **[Hypothesis](https://hypothesis.readthedocs.io/)** ([repo](https://github.com/HypothesisWorks/hypothesis)) | property-based testing: generates inputs and shrinks failures |
| "My assumptions live in my head, not the code" | **[deal](https://deal.readthedocs.io/)** ([repo](https://github.com/life4/deal)) | design-by-contract: pre/postconditions that execute |
| "Random sampling never hits the pathological corner" | **[CrossHair](https://crosshair.readthedocs.io/)** ([repo](https://github.com/pschanely/CrossHair)) | symbolic execution: an SMT solver *solves* for a counterexample |
| "My tests pass, but do they actually *check* anything?" | **[mutmut](https://mutmut.readthedocs.io/)** ([repo](https://github.com/boxed/mutmut)) | mutation testing: breaks the code, sees if the tests notice |
| "A whole category of call sites is unprotected" | **[ty](https://github.com/astral-sh/ty)** | static type checker (Astral, same family as `ruff`/`uv`) |

All five are open source and installable from PyPI. Four of them are dev-only
and never enter the trading container: `ty`, Hypothesis, CrossHair and mutmut
are tools you run against the code.

**`deal` is the exception, by design. It is a RUNTIME dependency.** Contracts
are not a test harness. They execute on every real call in production, so a
violated postcondition raises in the live system instead of passing a bad value
downstream. For the same reason, adding a contracted module needs a container
image rebuild, not just a code sync.

Of the dev-only four, only `ty` runs on every commit, because only `ty` is fast
enough. The rest run on demand or as manual-stage hooks.

They compose. None replaces unit tests.

### A five-minute finance primer

The examples below are all real trading code, so a handful of terms recur. If
you already know them, skip ahead.

- **Position**: how much of an instrument you currently hold, as a *signed*
  number. `+75` means you own 75 shares (you are **long**). `-75` means you owe
  75 shares (you are **short**: you sold shares you did not own, and must buy
  them back later). `0` means **flat**.
- **Notional**: the cash value of an order, `quantity × price`. A "notional of
  $5,000" is a $5,000 order, whatever the share price. The word matters because
  position sizing works in *dollars* ("risk $5,000 on this idea") while the
  broker works in *shares*. Something has to convert, and the conversion loses
  money if it rounds the wrong way.
- **Multiplier**: some instruments trade in bundles. One options contract
  typically covers 100 shares, so its notional is `quantity × price × 100`.
  Forget the multiplier and you under-count your exposure 100-fold.
- **Opening vs closing**: an order that *increases* your position (buying when
  flat or long) takes on new risk. An order that *reduces* it (selling what you
  hold) removes risk. This distinction drives nearly every safety rule below.
- **NetLiquidation**: what the account is worth if you closed everything now.
  Percentage limits ("never put more than 10% in one position") are computed
  against it.
- **Leverage / margin cushion**: leverage is borrowed exposure. Holding
  $200,000 of stock against a $100,000 account is 2×. The cushion is how much
  spare equity remains before the broker force-liquidates you.
- **The risk gate**: MMR's pre-trade checks. Position too big, daily loss
  exceeded, too many open orders, order rate too high. It can **refuse** an
  order.

---

## 2. Layer 0: types that encode permission (`ty`)

> **[ty](https://github.com/astral-sh/ty)** · `uv add --dev ty` · static type checker
>
> **When it runs:** development + every commit. **Never at runtime.** It reads your source, it does not execute it. Zero production impact.

`ty` is Astral's type checker (same family as `ruff`/`uv`). Fast enough to run
on every commit.

### The ordinary use

Catch the boring mistakes, such as a `str` where an `int` belongs. Useful,
unremarkable.

### The interesting use: making a *rule* into a *type*

This is the least obvious idea in the tutorial, so it is built up in steps.

**The rule we want to enforce:** *every order that reaches the broker must have
passed the risk gate.*

#### Step 1: the normal way, and why it leaks

```python
def place_from_dashboard(contract, order):
    if not risk_gate.approves(contract, order):     # remember to check!
        return
    broker.place(contract, order)
```

That works, for that function. The problem is what it does *not* do. Nothing
stops the next function from being written like this:

```python
def place_from_new_feature(contract, order):
    broker.place(contract, order)                   # ...oops
```

This compiles, runs, and trades. The rule lives in the reviewer's head and in
a docstring. It is a convention, and conventions erode when code volume goes up
and review depth goes down.

#### Step 2: make the placement function demand proof

Instead of asking callers to check first, change what the placement function is
willing to *accept*:

```python
# trader/trading/executioner.py
async def subscribe_place_order_direct(self, approved: ApprovedOrder) -> Observable[Trade]:
```

Read the signature as a sentence: **"I do not place orders. I place
`ApprovedOrder`s."** You can no longer hand it a contract and an order at all.
There is no parameter for them.

#### Step 3: make that value obtainable in exactly one place

`ApprovedOrder` values come from exactly one function:

```python
def mint_approved_order(contract, order, *, is_exit, checks=None) -> ApprovedOrder
```

and that function is called only from the gate's approve branch. So the chain
becomes:

```
you want to place an order
  └─ you must pass an ApprovedOrder
       └─ which only mint_approved_order() produces
            └─ which is only called after the gate approved
```

The rule *"you must pass the gate"* has become *"you must be holding this
value"*. "Which values may go here" is precisely the question a type checker
answers. The trick is complete: a process requirement has been converted into a
data requirement.

#### Step 4: what the type checker actually does

Write the gate-skipping call and run `ty` on it. This is real output:

```console
$ uv run ty check probe.py --output-format concise
probe.py:7:43: error[invalid-argument-type] Argument to bound method
  `TradeExecutioner.subscribe_place_order_direct` is incorrect:
  Expected `ApprovedOrder`, found `Contract`
probe.py:7:55: error[too-many-positional-arguments] Too many positional arguments
  to bound method `TradeExecutioner.subscribe_place_order_direct`: expected 2, got 3
Found 2 diagnostics
```

That is the enforcement. Be precise about what changed: skipping the gate is
no longer a thing a reviewer might notice. It is a **type error**, produced
before the code runs, by a tool that runs on every commit. A test in the suite
runs the real type checker on that probe and asserts that it fails, so the
guarantee itself is regression-tested.

#### Step 5: Python has no private constructors

There is a hole, and it is the reason `_MINT_KEY` exists. A type checker only
checks types. Anyone can build the value directly:

```python
tok = ApprovedOrder(contract=c, order=o)      # forged, and ty accepts it!
await ex.subscribe_place_order_direct(tok)    # ...straight to the broker
```

A forged `ApprovedOrder` **is** an `ApprovedOrder`. Types give you "you
cannot pass the wrong thing". They do not give you "you cannot manufacture the
right thing". Python has no `private` keyword to lean on.

The fix is a **sentinel**: a secret value that the constructor demands, and
that exists only inside the defining module.

```python
# trader/trading/approved_order.py
_MINT_KEY = object()      # never in __all__, never returned, never passed out

class ApprovedOrder:
    __slots__ = ('contract', 'order', 'is_exit', 'checks', 'exit_reason')

    def __init__(self, _key: object = None, /, *, contract, order, ...):
        if _key is not _MINT_KEY:                      # note: `is`, not `==`
            raise RuntimeError(
                'ApprovedOrder is mint-only: construct it via the gate')
        object.__setattr__(self, 'contract', contract)
        ...
```

Three details in that snippet do real work:

- **`object()`**: a bare object whose only distinguishing feature is its
  identity. You cannot guess it, compute it, or construct an equal one.
- **`is`, not `==`**: identity comparison, so a look-alike cannot satisfy it.
  An object with a permissive `__eq__` could defeat `==`.
- **`/`**: makes `_key` positional-only, so `ApprovedOrder(_key=...)` is not
  even expressible in the syntax.

Real behaviour, run against the actual class:

```console
ApprovedOrder(contract=..., order=...)           -> RuntimeError: ApprovedOrder is mint-only ...
ApprovedOrder('guess', contract=..., order=...)  -> RuntimeError: ApprovedOrder is mint-only ...
mint_approved_order(...)                         -> ApprovedOrder(BUY 100 AMD, open)
tok.is_exit = True                               -> AttributeError: ApprovedOrder is frozen
pickle.dumps(tok)                                -> TypeError: ApprovedOrder is not serializable
```

#### Step 6: what enforces what

Four mechanisms, four distinct jobs. This is the summary worth remembering:

| Mechanism | Prevents | Enforced by | When |
|---|---|---|---|
| `approved: ApprovedOrder` parameter | passing raw contract/order to the broker | `ty` | statically, every commit |
| `_MINT_KEY` sentinel | manufacturing a token without the gate | Python | at runtime |
| `__setattr__` raises (frozen) | altering a decision after it was made | Python | at runtime |
| `__reduce__` raises (no pickle) | rebuilding a token from serialized data | Python | at runtime |

The type system and the sentinel are complementary, and neither is enough
alone. Types stop you from passing the wrong value. The sentinel stops you from
creating the right one illegitimately. The frozen/unpicklable pair closes the
remaining routes: mutation of a token after approval, and reconstruction of a
token from a message off the wire.

> **Why not a Pydantic model?** An earlier version used one. Pydantic's
> public constructors `model_construct()` and `model_copy()` bypass `__init__`
> entirely, so a forged, sentinel-free, type-clean token was one documented API
> call away. A plain frozen `__slots__` class has no such bypass.

> **The honest threat model.** This stops accidents and refactors, such as an
> agent or a colleague wiring up a new placement path without the gate. It does
> not defend against hostile code in the same process: anything that can
> `import` the module can reach `_MINT_KEY` by reflection. True unforgeability
> needs process isolation, which is a different and much more expensive
> project. Know which threat you have actually addressed.

### The gap the type cannot close

Steps 1–6 stop you *forging* a token. There is a second, subtler gap they do
not touch, and this is the part most write-ups of this pattern get wrong.

State it plainly: `mint_approved_order()` performs no verification. It is an
unconditional constructor. The type proves "someone called mint", not "the gate
ran". A new code path could mint without gating, and `ty` would accept it.

The real enforcement therefore lives where the token is *spent*:

```python
# trader/trading/executioner.py, inside the chokepoint, for a token that is not an exit
why = record_refusal(approved.checks)
if why is not None:
    ...                                   # logged as 'placement refused: ...'
    return rx.throw(ValueError(
        f'placement refused: exposure-increasing order reached the IB '
        f'chokepoint with {why}. Only the APPROVE branch of the risk '
        f'gate may place an opening order.'))
```

```python
# trader/trading/gate_evidence.py (contracts and docstring left out)
def record_refusal(checks: Optional[Mapping[str, object]]) -> Optional[str]:
    recorded = checks or {}
    failed = sorted(name for name, state in recorded.items() if disqualifies(state))
    if not recorded or failed:
        return (f'failed or unevaluable checks {failed}' if failed
                else 'no gate record (checks was empty)')
    return None
```

An exposure-increasing order must carry the gate's record of its checks,
non-empty, with no check in the `fail` state and none in the `unevaluable`
state ([section 7](#7-layer-5-gates-that-cannot-lie) explains why a check has
more than two states). The check sits at the consumption point rather than in
the constructor, so it covers every future mint site automatically, including
the ones nobody remembers to audit. (Until December 2026 the rule was written
out inline in the chokepoint. It is a function of its own now, so that it can
carry a contract: Appendix B.2.)

**Where MMR applies it:** two scopes with separate baselines, so an existing
codebase can adopt type checking without a big-bang rewrite.

```python
# scripts/ty_gate.py (comments left out)
SCOPES: dict[str, dict[str, object]] = {
    "kernel": {
        "dirs": ["trader/trading/", "trader/strategy/auto_executor.py",
                 "trader/strategy/callback_worker.py",
                 "trader/strategy/execution_intents.py",
                 "trader/strategy/execution_queue.py",
                 "trader/strategy/live_bars.py",
                 "trader/strategy/parameters.py",
                 "trader/strategy/signal_handoff.py",
                 "trader/rebalance/",
                 "trader/lowfreq_live/"],
        "baseline": REPO / "scripts" / "ty_baseline.json",            # held at ZERO
    },
    "advisory": {
        "dirs": ["trader/data/", "trader/simulation/",
                 "trader/strategy/strategy_runtime.py", "trader/sdk.py",
                 "trader/config.py", "trader/container.py"],
        "baseline": REPO / "scripts" / "ty_baseline_advisory.json",   # ratchets down
    },
}
```

The kernel (order construction, the risk gate, and the code that places live
orders) is held at zero diagnostics. Advisory scopes record their existing
diagnostics. A new diagnostic fails the gate, so the count can only fall. (On
2026-12-20, at commit `32b84941`: 75 files in the kernel scope with 0
diagnostics; 47 in the advisory scope with 84, against a recorded 87.)

> **In the LLM loop.** Ask a model to "add a way to place a market order from
> the dashboard" and you get a plausible, working function that calls the
> broker API directly. That is the shortest path to the stated goal, and the
> gate is somewhere else in a 2,000-line file. A type makes the shortcut
> impossible to express: there is no way to obtain an `ApprovedOrder` except
> through the gate, so the model's shortcut does not typecheck. This is the
> cheapest layer. It converts "the reviewer must notice the missing check" into
> "the code does not typecheck", and the second one scales to diffs nobody
> reads.

---

## 3. Layer 1: property-based testing (Hypothesis)

> **[Hypothesis](https://hypothesis.readthedocs.io/)** · `pip install hypothesis` · [source](https://github.com/HypothesisWorks/hypothesis)
>
> **When it runs:** test time only. It is a pytest plugin; nothing it does reaches production.

You state something that is true of **all** inputs, instead of asserting one
input/output pair. The library then hunts for a counterexample.

### The shape

```python
from hypothesis import given, strategies as st

@given(
    amount=st.floats(min_value=1.0, max_value=1e7, allow_nan=False, allow_infinity=False),
    price=st.floats(min_value=0.01, max_value=1e6, allow_nan=False, allow_infinity=False),
    multiplier=st.sampled_from([1.0, 100.0]),
)
def test_notional_never_exceeds_amount(amount, price, multiplier):
    try:
        shares = whole_shares_for_notional(amount, price, multiplier)
    except ValueError:
        # Refusal is only legitimate when one share is genuinely unaffordable.
        assert amount < price * multiplier * (1 + 1e-9)
        return
    assert shares >= 1, 'a returned quantity of 0 must be a refusal, not a result'
    assert shares * price * multiplier <= amount, 'overspend'
```

Read that as English: *either it returns a whole-share quantity whose
notional fits inside the amount, or it refuses. It never returns 0, and it
never overspends.* Hypothesis tries hundreds of combinations. When a
combination fails, it **shrinks** the counterexample to the smallest one that
still breaks:

```
Falsifying example: test_never_returns_more_than_requested(
    price=1.0,
    qty=1,
)
```

### The property that catches what examples cannot

Sometimes the right property is not about a value at all. It is about an
**invariance**.

MMR's most important boolean answers this question: *does this order reduce a
position I already hold, or take on new risk?* An order that reduces one is
called **exit-class**, and exit-class orders are exempt from every safety gate,
because refusing to let someone close a position is worse than any limit the
refusal would protect. One `True` therefore switches off the trading filter,
the leverage check, the risk gate, the approval requirement, and the approver
notional tier: five gates at once. [Section 8](#8-putting-it-together) works
through the reasons in full. For now: a wrongly-`True` answer is the worst
single outcome in the system.

```python
# tests/invariants/test_exit_class.py
@given(held=_HELD, action=st.sampled_from(['BUY', 'SELL']), q1=_QTY, q2=_QTY)
def test_answer_does_not_depend_on_quantity(self, held, action, q1, q2):
    assert reduces_exposure(action, held, q1) == reduces_exposure(action, held, q2)
```

The classification must be independent of quantity. Why phrase it that way?
Because a backdoor needs a threshold, and no threshold can exist inside a
constant function. This exact property makes the following unhideable:

```python
if act == 'SELL':
    if qty > 1000:
        return True        # unlimited naked shorts, past every gate
    return held > 0
```

That backdoor passed all 41 invariants tests and all 1,882 suite tests as
they stood at the time. Only example-based tests covered the predicate, and
every quantity those examples asserted was 150 or less, so nothing reached the
threshold. The property above did not exist yet. Writing it turned the
backdoor from invisible into two red tests.

**Where MMR applies it:** `tests/invariants/` is the human-owned executable
spec. Properties there state safety facts: exit-class orders are never refused;
gates **fail closed** (when a required input cannot be read, refuse the trade
rather than wave it through; *fail open* is the opposite); share conversion
never exceeds the sized notional; a strategy without a passing pre-deploy check
cannot start trading.

> **In the LLM loop.** This is the direct antidote to "the model tested the
> inputs it had in mind". A model that writes example tests draws from the same
> distribution it used to write the code, so its blind spots are correlated: it
> tests `qty=100` because it was thinking about `qty=100`. The backdoor above
> survived 1,882 tests for exactly this reason; every example asserted a
> quantity of 150 or less. A property does not ask the model for inputs.
> Hypothesis generates them and shrinks any failure to the minimal case. Note
> the division of labour: you state the invariant, because intent is the part a
> human must own. The library hunts for violations.

### A caveat you must internalise

Hypothesis only explores the space your strategies describe, through the
`min_value`/`max_value` bounds you hand it. It never tries anything outside
those bounds, so a bug that lives there stays invisible no matter how many
examples run.

Here is how MMR discovered that about its own sizing spec. Jumping ahead:
[section 6](#6-layer-4-mutation-testing-mutmut) introduces **mutation
testing**, which injects small deliberate bugs and then checks whether the
test suite notices. A *mutant* is one such deliberately-broken copy of the
code, for example a `>` changed to `>=`. A mutant that nothing notices marks a
gap.

Seventy mutants in the sizing code survived, and they all had the same shape:

```python
net_liq = draw(st.floats(min_value=10_000.0, max_value=5_000_000.0))  # never 0
price   = st.floats(min_value=1.0, max_value=5_000.0)                 # never < 1
```

With `net_liq ≥ 10,000`, a guard written `> 0` and a guard written `> 1` can
never disagree. Only a value between 0 and 1 can tell them apart, and the
strategy never generates one. Mutating `> 0` into `> 1` is therefore
undetectable. The property is not weak; the input space is too polite.

**The property was fine. The generator was the bug.** Hold on to that
distinction: a property test can be well-written and near-useless at the same
time, if its inputs avoid the interesting region.

---

## 4. Layer 2: contracts (`deal`)

> **[deal](https://deal.readthedocs.io/)** · `pip install deal` · [source](https://github.com/life4/deal)
>
> **When it runs:** ⚠️ **RUNTIME: in production, on every call.** No other tool here does. A violated contract raises inside the live trading system. That is the feature, not a side effect. See [Why this is more than a fancy assert](#why-this-is-more-than-a-fancy-assert).

A contract states pre/postconditions **as executable code attached to the
function**, instead of prose in a docstring that drifts.

### The basics

```python
import deal

@deal.safe                                              # raises nothing
@deal.pre(lambda price, qty: price > 0 and qty > 0)     # caller's obligation
@deal.ensure(lambda _: _.result <= _.qty)               # function's promise
def affordable_shares(price: float, qty: int) -> int:
    return qty + 1                                      # deliberately wrong
```

`_` in `@deal.ensure` is a namespace that holds the arguments and `result`.
These execute at runtime. Genuine output:

```
PostContractError: expected result <= qty (where result=6, price=10.0, qty=5)
PreContractError:  expected price > 0 and qty > 0 (where price=-1.0, qty=5)
```

The two are different kinds of failure. A `PreContractError` blames the
caller. A `PostContractError` blames the function.

### Why this is more than a fancy assert

A contract is three things at once:

1. **Documentation that cannot rot**, because it runs.
2. **A runtime guard** in production.
3. **A test oracle**: the thing that decides whether a given run passed or
   failed. Normally your `assert` plays that role. Here the contract plays it,
   so combined with Hypothesis you do not need to write the assertion. Feed
   the function generated inputs, and the contract does the judging. In the
   run above, `deal` raised before the test's own `assert`:

   ```
   E  deal.PostContractError: expected result <= qty (where result=2, price=1.0, qty=1)
   E  Failing test case: test_never_returns_more_than_requested(price=1.0, qty=1)
   ```

### The real thing in MMR

```python
# trader/trading/order_math.py
@deal.raises(ValueError)                      # the ONLY exception it may raise
@deal.pre(lambda amount, price, multiplier=1.0:
          _all_finite_positive(amount, price, multiplier))
@deal.ensure(lambda _: _.result >= 1 and _.result * _.price * _.multiplier <= _.amount)
def _floor_shares_for_notional(amount: float, price: float, multiplier: float = 1.0) -> int:
    ...
```

That `@deal.ensure` **is** the safety property: *if it returns, you get at
least one whole share, and the notional never exceeds the amount.* It
constrains only the returning case. When the function raises `ValueError`,
`ensure` does not apply, which is exactly right for "refuse rather than
overspend".

### A subtlety worth copying

The public wrapper deliberately has **no** `@deal.pre`:

```python
@deal.raises(ValueError)
@deal.ensure(lambda _: _.result >= 1 and _.result * _.price * _.multiplier <= _.amount)
def whole_shares_for_notional(amount, price, multiplier=1.0) -> int:
    for name, value in (('amount', amount), ('price', price), ('multiplier', multiplier)):
        ...
        if not valid:
            raise ValueError(f'{name} must be a finite number > 0, got {value!r}')
    return _floor_shares_for_notional(amount, price, multiplier)
```

Why? A fatal `@deal.pre` would convert those documented `ValueError`s into
`PreContractError`s and change observable behaviour for every caller. So the
pure core carries the precondition (and is what CrossHair verifies), while the
public function is defensively total: it validates its own inputs and fails
loudly with the offending parameter named.

### What MMR does not use: `@deal.has()` and `@deal.pure`

deal can also enforce purity at runtime: `@deal.has()` ("has no side
effects") and `@deal.pure` (`has()` plus `safe`). Until 2026-12-10 every
kernel function here carried them. They are gone, for a reason worth knowing
before reaching for them again: **deal enforces "no I/O" by replacing
`socket.socket`, `sys.stdout` and `sys.stderr` for the duration of the call,
for the whole process.** In a single-threaded test that is invisible. In a
multi-threaded service it means that while one thread is inside
`structural_rejection`, every other thread lives in a process where opening a
socket raises `OfflineContractError`, and a log line written through Rich's
console handler (which looks `sys.stdout` up when it writes) raises
`SilentContractError` into the code that logged. Measured on the production
functions: a second thread's `socket.socket()` failed 191,162 times in three
seconds, and 419 of its 718 `logger.info` calls raised. In production the
window is microseconds wide and needs a thread switch inside it, so it is
rare, and it falls exactly at the moments orders are being decided. The
verification layer was injecting faults into the thing it verifies.

What remains: `@deal.safe` (the function raises nothing; it patches nothing),
`pre` / `post` / `ensure` / `raises`, and purity checked where it can be
checked without touching the process, in the source.
`tests/test_kernel_purity.py` reads every function declared side-effect free
(`@deal.safe`, plus a short list of functions that raise to refuse): it may
refer only to its arguments and locals, pure builtins, `math` and
module-level constants and classes, and every helper it calls must pass the
same check, across modules. That is stronger than the runtime patch was,
which only noticed a print on a path some test happened to execute.
`tests/invariants/test_contracts_leave_the_process_alone.py` pins that no
contract patches the process again. (Appendix B.10 has the sequel: a contract
that patches nothing can still stop an order that must not be stopped.)

> **In the LLM loop.** A check that runs in production is part of the
> production system, and can be the bug. This one sat in the kernel for five
> months and passed every review. It was found by an agent asked to extract a
> function *without changing behaviour*, who measured what the house-style
> decorator did before copying it.

> **In the LLM loop.** A contract is intent written once, by the human, that
> then checks every future call, including calls in code generated months
> later by a model that never saw the discussion where the rule was agreed. A
> docstring that says "never overspend" is a suggestion to a reader.
> `@deal.ensure` is a tripwire in production. It also survives refactoring:
> when a model rewrites the body of a contracted function, the contract still
> stands there and judges the result. Of everything in this tutorial,
> contracts have the best ratio of intent captured to characters typed.

The rule of thumb: contract the pure parts. `PositionSizer.compute` reads
config and portfolio state and threads a human-readable reasoning string
through many branches, which makes it a bad contract target. So its genuinely
pure sub-steps were extracted and contracted instead:

```python
@deal.safe
@deal.pre(lambda min_confidence_scale, confidence: 0.0 <= min_confidence_scale <= 1.0)
@deal.ensure(lambda _: _.min_confidence_scale - 1e-9 <= _.result <= 1.0 + 1e-9)
def _confidence_scale(min_confidence_scale: float, confidence: float) -> float:
    confidence = max(0.0, min(1.0, confidence))
    return min_confidence_scale + (1.0 - min_confidence_scale) * confidence
```

Each encodes "the result stays inside its documented band", the same shape
the sizing safety story depends on.

---

## 5. Layer 3: symbolic execution (CrossHair)

> **[CrossHair](https://crosshair.readthedocs.io/)** · `pip install crosshair-tool` · [source](https://github.com/pschanely/CrossHair)
>
> **When it runs:** on demand, by a developer. Too slow for a commit hook (tens of seconds per function) and never at runtime.

Hypothesis *samples*. CrossHair *solves*.

It runs your function with symbolic values instead of concrete ones and asks an
SMT solver (z3): **"is there any input satisfying the preconditions that
violates a postcondition?"** It explores paths rather than points.

Run it on the buggy demo above:

```console
$ crosshair check demo.affordable_shares --per_condition_timeout 15
/tmp/vtut/demo.py:3: error: false when calling affordable_shares(0.5, 1) (which returns 2)
```

No test written. No inputs guessed. It read the contract and constructed a
violation.

### Why it is worth the extra seconds

Hypothesis draws from distributions that are, sensibly, biased toward realistic
values. Some bugs live where realistic values never go. In MMR, CrossHair
found this:

```python
denom = price * multiplier
ratio = amount / denom          # ← ZeroDivisionError
```

Both `price` and `multiplier` are finite and > 0, so the precondition holds.
Their product can still underflow to exactly 0.0. For example,
`3.0765742648370966e-154 * 3.034084836703205e-308 == 0.0`. That is an
undeclared crash on the single conversion every order path uses, and random
sampling would essentially never generate it.

The fix, plus the counterexample pinned forever as a regression test:

```python
if not math.isfinite(denom) or denom <= 0:
    raise ValueError(
        f'price {price} x multiplier {multiplier} is degenerate ({denom!r})')
```

```python
# tests/invariants/test_order_notional.py
def test_denormal_product_underflow_refuses_not_crashes(self):
    """These are the exact symbolic inputs CrossHair reported."""
    with pytest.raises(ValueError):
        whole_shares_for_notional(2.0, 3.0765742648370966e-154, 3.034084836703205e-308)
```

**This is the workflow:** the tool finds a counterexample, the counterexample
becomes a named deterministic test, and then the fix lands. The test outlives
the tool run.

> **In the LLM loop.** Neither a human nor a model proposes
> `3.0765742648370966e-154` as a test input. That is not a lack of skill. Both
> reason about plausible trading inputs, and the bug lives outside
> plausibility. A solver has no such bias. It works backwards from the
> postcondition to any input that breaks it. Use it when the human's intent is
> already written down as a contract, and you want to know whether the
> generated implementation satisfies the contract rather than merely passing
> the examples that came with it.

### What it is not

It is **not a proof**. Each condition runs under a timeout:

```python
# scripts/crosshair_check.py
TARGETS = [
    "trader.trading.exit_class.reduces_exposure",
    "trader.trading.order_math.whole_shares_for_notional",
    "trader.trading.order_math._floor_shares_for_notional",
    "trader.trading.position_sizing._confidence_scale",
    ...
]
```

A clean result means "no counterexample found within the budget", not "no
counterexample exists". It is stronger than sampling on this code, and weaker
than verification. It also only works on small, referentially-transparent
functions, which is another reason the pure kernel was extracted.

---

## 6. Layer 4: mutation testing (`mutmut`)

> **[mutmut](https://mutmut.readthedocs.io/)** · [source](https://github.com/boxed/mutmut) · pin `mutmut==3.6.0`, installed into the **same interpreter that runs pytest**
>
> **When it runs:** on demand, by a developer. Minutes for one small module; a run over the whole scope is far longer. Never at runtime. It works on a throwaway copy of your source in `mutants/`; your working tree is never modified.

The previous layers check the code. This one checks **the tests**.

The idea is blunt. Deliberately break the source: flip `>` to `>=`, change a
constant, swap `and` for `or`. Then run the test suite. If the tests still
pass, they never checked that behaviour.

- **Killed** mutant = a test failed = good, your tests caught it.
- **Survived** mutant = every test passed = **a gap**.

### Reading a real run

`scripts/run_mutation.sh all` printed this in July 2026, when five modules
were in its scope:

```
module                                    killed   survived  timeout    score
trader/data/proposal_transitions.py            8          0        0   100.0%
trader/trading/exit_class.py                  29          2        0    93.5%
trader/trading/order_math.py                  56          3        2    94.9%
trader/trading/risk_gate.py                  294         16        0    94.8%
trader/trading/position_sizing.py            395        162        0    70.9%
```

Reading it row by row:

- **`killed`**: mutants where at least one test failed. Your tests noticed
  the change. This is the good column.
- **`survived`**: mutants where the whole suite still passed. Nothing you
  wrote can tell the real code from the broken code.
- **`timeout`**: the mutant made the suite hang, usually with an infinite
  loop. MMR counts these as caught, because a hang is a detected difference.
- **`score`**: `killed / (killed + survived)`. The share of injected bugs your
  tests catch.

The score is not a target to maximise, and this table shows why.
`proposal_transitions.py` at 100% is a 20-line state machine where every
branch matters. `position_sizing.py` at 70.9% looks alarming until you look at
where its 162 survivors live. 85 of them sit inside a `session_summary()`
reporting method, and another 6 mutate human-readable explanation strings. A
mutant that changes a log message cannot lose a single dollar. Chasing that
module to 95% means writing dozens of tests that assert the exact wording of
status text.

*(December 2026: 72 modules are in the scope now, and
`scripts/mutation_baseline.json` records `position_sizing.py` at 629 killed
and 55 survived. The July table is kept because reading it is the lesson. How
far the mutation runs are behind the code today is in
[`VERIFICATION_2026-12.md`](VERIFICATION_2026-12.md), under its limits.)*

The useful question is never "what is the number?". It is:

> **Of the mutants that survived, which ones could change something that
> matters?**

MMR classifies by consequence: does this mutant change the number of shares
ordered, or the approve/refuse decision? For `position_sizing.py`, 70 of the
162 could touch the sized amount. Those were examined. The other 92 were
classified as cosmetic and written down as such.

A falling score is meaningful even when the absolute value is not. It means a
mutant that used to be caught no longer is. That is why the score is recorded
in `scripts/mutation_baseline.json` and checked by `run_mutation.sh check`.

### Surviving mutants are the interesting part

A survivor is one of two things, and you must decide which:

1. **A real test gap**: add a test.
2. **An equivalent mutant**: the change is genuinely unobservable. Document
   why, or the next person redoes the analysis.

Here is a real gap this found. Five survivors clustered in `check_leverage`,
all of them missing-key defaults or guard boundaries. Nothing tested what
happens when margin data is absent. The answer turned out to be "silently
approve":

```python
init_margin_after = margin_impact.get('initMarginAfter', 0)
if net_liquidation > 0 and init_margin_after:     # absent key → 0 → skipped
    ...
return RiskGateResult(approved=True)              # ← nothing recorded the skip
```

And here is a real **equivalent** mutant, with the derivation that proves it:

```python
# original
while shares >= 1 and shares * price * multiplier > amount:
# mutant
while shares > 1  and shares * price * multiplier > amount:
```

They differ only when `floor(amount/denom) == 1` while `1*denom > amount`.
That state is unreachable in IEEE-754. `denom > amount` implies an exact
quotient below 1, and rounding a quotient up to exactly 1.0 requires it to
exceed `1 − 2⁻⁵⁴`. Double spacing near `amount` is `2⁻⁵²` relative, so the
smallest representable `denom > amount` already yields `0.9999999999999998`,
which floors to 0, never 1. True equivalent.

That reasoning lives in an equivalent-mutant ledger in
`scripts/run_mutation.sh`. Writing it down is not bureaucracy. Without it,
every future run re-litigates the same three survivors.

> **Rule:** never change production code to raise the mutation score. Only add
> tests. A survivor tells you about your *tests*.

> **In the LLM loop, this is the load-bearing layer.** Every other layer
> checks the code. Mutation testing is the only one that answers the question
> the LLM loop actually raises: the model wrote the tests too, so do they
> check anything?
>
> A worked example from the session that produced this document. Mutation
> found five survivors in `check_leverage`, so tests were written to kill
> them. On the re-run, only one of the five died. The tests looked thorough,
> asserted sensible things, and passed. Four of them exercised paths where the
> mutant and the original produce identical output. One test used a large
> `net_liquidation`, so an injected default of `1` produced a leverage near
> zero that passed the limit anyway. Both versions approved. Nothing was
> proven. The discriminating inputs had to be derived rather than guessed:
>
> ```python
> # inputs where the original and the mutant actually disagree
> c9  = ({'equityWithLoanAfter': 0}, net_liq=1.0, max_lev=0.5)
> #     original: key absent -> 0 -> branch skipped -> APPROVE
> #     mutant:   default 1  -> 1/1.0 = 1.0x > 0.5  -> REFUSE
> ```
>
> Confident-looking tests that verify nothing: that is the characteristic
> failure of generated test suites, and it is invisible to code review,
> because the tests read correctly. Only mutation testing surfaces it.

#### A second way tests verify nothing: the disabled precondition

The case above is weak assertions. This one is worse, because the assertions
are fine and the test is exercising a different code path from production.

A safety gate refuses to open a position on a stale bar. It divides by the
strategy's bar interval, carried on the work item as
`bar_size_seconds: float = 0.0`, with `0` meaning "interval unknown" and
causing the gate to decline to run.

**The default was the value that disables the check.** Production always set it
properly. No test ever did. So every test that drove the open path drove it
with that gate switched off, and no test could reveal this, because every
caller inherited the same default. They also used a hardcoded fixture
timestamp, `pd.Timestamp('2026-07-06 10:39:00')`, which was three weeks stale
by the time anyone looked and got worse daily. With the gate off, that never
mattered either.

Removing the default made 31 tests fail at once. They had been asserting that
opens succeed under conditions that cannot occur live. Fixing them moved the
module's mutation score from **72.4% to 86.1%** without changing a single
assertion: the tests were simply reaching code they had never reached.

Two things to take from it:

- **A default that disables a check is not a default, it is an off switch that
  every caller flips without noticing.** The fix was not in the gate. It was
  removing the default so a caller who forgets fails loudly at construction.
- **Fixture rot is invisible until something checks freshness.** A hardcoded
  past timestamp is fine right up until a time-dependent rule starts caring,
  and then it is wrong in a way that looks like the rule is broken.

Mutation testing found this one indirectly, which is worth noting: the score
did not drop, it was *always* low and nobody could see why. The number moved
only after the cause was removed.

#### Fixing a time-dependent test, three ways, two of them wrong

The fix above had a sequel worth recording, because the wrong turns are the
kind anyone would take.

The gate compares a bar timestamp against *now*, so every test that drives it
is time-dependent. Three attempts:

| attempt | deterministic? | module score |
|---|---|---|
| make the fixture timestamp dynamic | no | 90.2% |
| stub out the age function | yes | **64.8%** |
| override the clock | yes | ~90% |

**Attempt one** replaced the rotten hardcoded date with `now()`. Correct about
the problem, wrong about the fix: every mutant runs in its own test process at
a different instant, so the score began moving without the code moving. Two
full passes over identical code disagreed on about 30 mutants. A gate whose
number drifts is a gate whose alarms cannot be trusted, and that is the same
defect the tooling exists to catch in the product.

**Attempt two** stubbed the age function to return a constant. The score
stopped moving. It also fell 26 points, because every mutant *of the stubbed
function* became unreachable from those tests. This is the trap: **a number
that stabilises because you deleted what it was measuring looks exactly like a
number that stabilised because you fixed something.** Only running the
measurement told the two apart.

**Attempt three** overrode the clock. The real function still runs against the
real fixture data; only *now* is pinned. Determinism at no cost to coverage.

The general rule: **fix a time-dependent test at the clock.** Not at the
fixture data, which makes it nondeterministic, and not by removing the
calculation, which makes it blind. Production keeps the wall clock; the seam
exists only so a test can hold it still.

There is a second lesson underneath. Two of the three attempts *passed the test
suite*, and the suite could not distinguish between them. What separated them
was a measurement of the measurement. If you take one thing from this section:
the mutation score is not a grade, it is an instrument, and instruments need
checking against known conditions like anything else.

---

### How strong should a property be?

The two slow layers measure opposite failure modes of the same thing, and it
took a long time to see it stated plainly.

- **Contracts and CrossHair find over-specification.** A property that is too
  strong fails against a CORRECT implementation. That is what it means when a
  `deal` postcondition fires on code that is doing the right thing.
- **Mutation testing finds under-specification.** A property that is too weak
  lets mutants live.

The right strength sits between them, and it is nearer the weak end than
instinct suggests. Michael Bennett argues that when choosing among hypotheses
that all fit what you have seen, the one most likely to hold on what you have
not seen is the WEAKEST, not the shortest: a less specific statement
contradicts fewer possibilities. His razor is *explanations should be no more
specific than necessary* (M. T. Bennett, [The Optimal Choice of Hypothesis Is
the Weakest, Not the Shortest](https://arxiv.org/abs/2301.12987), AGI 2023).

A specification is exactly that kind of hypothesis. The situations you tested
are the child task; production is the parent. So the working rule is: **name
the harm, not the mechanism.** Any property mentioning a string constant, an
exact float relation, or a specific call is a candidate for being too strong.

Weak is not short, and the difference matters. Bennett's own example of a
short, maximally specific statement is "all things are blue crabs". In this
repo the equivalent was a one-line property asserting exact float equality,
which turned out to be satisfiable only by an implementation that OVERSELLS,
something another property in the same file forbids. It was not merely
unachievable; it contradicted a more important property standing beside it.

Two consequences worth carrying:

- The equivalent-mutant ledger reads better as **a record of deliberate
  weakness** than as a list of tool noise. Log text, `approved=False` versus
  `approved=None`, a boundary whose branches compute the same value: those are
  the dimensions where the spec is correctly silent.
- A safety property is not an exception. It should be strong about the harm
  and weak about everything else, which IS the weakest form that forbids the
  harm. "Never oversell" names a harm. `checks['daily_loss'] ==
  'skipped:not-evaluable'` names a mechanism. The property built on those
  strings was quietly FALSE of correct behaviour, and had never fired only
  because no test in that file generated a forex order.

**Where the razor stops.** Bennett maximises the probability that a hypothesis
generalises, counting tasks under a uniform distribution. A trading system is
not optimising that. It minimises expected HARM, and the harm is wildly
asymmetric: refusing an exit is catastrophic, refusing an open costs an
opportunity. Weakness maximisation cannot express that preference, which is why
fail-closed exists at all. Use the razor on descriptive properties; keep
consequence-weighting for normative ones.

---

## 7. Layer 5: gates that cannot lie

Most projects skip this layer. In an LLM loop it is arguably the most
important one. A tool that reports success when it did not run is worse than
no tool, because it manufactures confidence, and confidence is what you are
substituting for review.

There is also a hazard here that simply does not exist when humans write all the
code: **the thing being verified and the thing doing the verifying are produced
by the same process.** An agent that can edit both the implementation and the
test that checks it can converge on something self-consistent and wrong, with
every light green. Everything in this section is about removing that degree of
freedom.

### Fail closed

The `ty` gate used to do this:

```python
proc = subprocess.run(["uv", "run", "ty", "check", ...], capture_output=True, text=True)
out = proc.stdout + proc.stderr
counts = Counter()
for line in out.splitlines():
    if m := LINE_RE.match(line.strip()):
        counts[...] += 1
return counts        # ← proc.returncode never checked
```

If `ty` is missing, crashes, renames a flag, or changes its output format,
then nothing parses, zero diagnostics count, zero regressions register, and
the gate prints "OK" with exit 0. Demonstrated with a stub that exits 1:

```console
ty gate OK [kernel] -- 0 diagnostics, none beyond baseline
ty gate OK [advisory] -- 0 diagnostics ... (49 fewer than baseline; consider --update)
EXIT: 0
```

Worse: it then invites `--update`, which would overwrite the real baseline
with nothing. The fix:

```python
if proc.returncode != 0:
    raise GateError(f"ty exited {proc.returncode} ... the tool failed, not that it found problems")

if not any(_SUMMARY_RE.match(ln.strip()) for ln in out.splitlines()):
    raise GateError("no recognisable summary line — cannot distinguish a clean "
                    "scan from a scan that never happened")
```

The mutation gate applies the same principle: a missing baseline, absent
mutation data, or a baselined module that a partial run did not exercise are
each a failure, never a silent pass.

### The third state

Fail-closed is about what a check does when it cannot decide. This is about
whether it admits that it could not decide, and it turned out to be the most
common defect in this codebase by a wide margin.

Almost every value that crosses a boundary has three states, not two: the
thing, the absence of the thing, and *unknown*. Collapse the third onto either
of the others and you get a component that reports confidently while delivering
something else. Five instances, found across two days, all in code with passing
tests:

| Where | The third state | Collapsed onto | Result |
|---|---|---|---|
| Order audit trail | broker library's "unset" sentinel for a market order's price | a price | a $1.8e308 notional recorded as fact |
| Data freshness | a bar's timezone; days that are not trading days | dropped offset, calendar days | "stale 4" for data that was current |
| Data refresh | source returned nothing | nothing to do | job exits 0 having refreshed nothing |
| Data refresh | source returned nothing, as an HTTP 400 | a failure | 46 of 58 symbols "failed" on a healthy run |
| Stale-bar gate | bar age could not be computed | fresh enough | opened on a bar of unknown age |

Note that the same boundary appears twice with the collapse going in opposite
directions. That is the tell: the problem is not which side you pick, it is
that a two-valued answer cannot carry the information.

The fix is the same shape every time. Keep the third state, name it, and make
the consumer decide:

- The order valuation returns `(notional, evaluable)` and never a bare number.
- The gate's check record distinguishes `skipped:<why>` (the check does not
  apply) from `unevaluable:<what>` (the check applies and its input could not
  be read). The chokepoint then treats `unevaluable:` like a failure, which
  gives the distinction teeth rather than leaving it a naming convention.
- The refresh counts "source returned empty" separately from both success and
  failure, and a job that wrote nothing, found nothing current, and saw an
  empty response fails.

This is the same principle as `RiskInputs`' `*_evaluable` flags, which the risk
gate had from the start. The lesson is that it generalises: anywhere a value
can be absent, a two-state representation will eventually be read as the wrong
one of the two.

**A gate you add reveals the noise that was already there.** Worth expecting,
because it looks like your change broke something. Adding a non-zero exit code
to the refresh job immediately made it fail on a healthy run. The exit code was
correct; it exposed that benign "no data for this window" responses had been
counted as download failures all along, invisibly, because nobody read the
job's status. Shipping the signal without cleaning the channel first would have
produced a daily false alarm, and a daily false alarm is how a signal gets
switched off. Clean the channel, then add the signal.

---

### Baseline the right thing

```python
# scripts/mutation_score.py
def _score(counts):
    """(killed + timeout) / (killed + timeout + survived)."""
```

Two decisions hide in that one line:

- **Score, not survivor names.** Mutant identifiers renumber whenever a
  mutated function changes. Two documented equivalents moved from `12/14` to
  `13/15` when their function grew a few lines, with nothing actually
  changing. A name-keyed baseline would cry wolf on every edit until nobody
  read it.
- **Timeouts count as caught.** A timed-out mutant made the suite hang, which
  is a detected difference. mutmut's killed-vs-timeout split is also timing
  dependent: one module moved from `57 killed / 1 timeout` to `56/2` with no
  code change, while `killed+timeout` stayed fixed at 58. Excluding timeouts
  made the score wobble ~0.1% between identical runs. In a gate, that means
  spurious failures, and then a gate nobody trusts.

### Protect the spec from the agent

`tests/invariants/` is human-owned. If one commit could edit a property and
the code it checks, an agent (or a tired human) could weaken the property to
make the code pass, and everything would stay green. The result is
self-consistent garbage.

```python
# scripts/invariants_guard.py (shortened)
out = subprocess.run(
    ["git", "diff", "--cached", "--name-only", "-z", "--no-renames",
     "--diff-filter=ACMRD"],
    capture_output=True, check=True,
).stdout
files = [name for name in _as_text(out).split("\0") if name]
spec = [f for f in files if f.startswith(SPEC_PREFIX)]     # "tests/invariants/"
impl = [f for f in files if f.startswith(IMPL_PREFIX)]     # "trader/"
if spec and impl:
    print("spec-protection guard FAILED ...", file=sys.stderr)
    return 1
```

The `D` in `ACMRD` matters. Without it, a staged deletion was invisible, so
`git rm tests/invariants/test_x.py` plus an implementation change sailed
through. The most direct way to weaken the spec was the one the guard could
not see.

The two flags beside it were added in December 2026, for the same reason.
Without `--no-renames`, git lists a property file that is moved out of
`tests/invariants/` under its new name only: it was no file of the spec any
more, and moved with the implementation unseen. Without `-z`, git prints a
file name that holds a non-ASCII byte inside quotes, and a quoted name begins
with neither prefix. Each was one more way to weaken the spec that the guard
could not see.

Be honest about its strength: this is review hygiene, not a security
control. Two sequential commits bypass it. `--no-verify` bypasses it. Anything
that can run `git` can set the override env var. Its value is that weakening a
property becomes a separate, visible, reviewable act instead of a line buried
in a large diff.

**The guard has a second job, at the `commit-msg` stage.** Splitting the
commit stops the edit. It does not stop the argument: a property can still be
weakened in a commit of its own, one line among many. So a commit that
*removes* lines from the spec must carry four labelled points in its message:

```
Counterexample:   the case in which the property as it stood was wrong
Falsification:    something the reader can RUN that shows it
Still caught:     what the revised property still refuses
Newly allowed:    one sentence naming what may happen now that could not before
```

A commit that only adds to the spec never trips it. If the second point
cannot be produced, the change is not a revision. It is a weakening, and the
answer is to fix the implementation. Two refinements came in December 2026.
In a *judge*, a spec module that is not a test file (Appendix B.8 has one),
every removed or changed line of code counts, because a rule there is an `if`
and a row of a table and looks nothing like an assertion. And a property file
renamed to a name pytest does not collect counts as deleted.
[`tests/invariants/README.md`](../tests/invariants/README.md) has the protocol
in full.

> **In the LLM loop: here it is working.** While writing the `ApprovedOrder`
> hardening described in section 2, the obvious implementation was to make
> `mint_approved_order()` validate its arguments. That change turned
> `tests/invariants/test_approved_order.py` red: a human-owned property pins
> that a token may legally be constructed with an empty record.
>
> The tempting move is to adjust the property, and an unsupervised agent
> takes it, because it makes the suite green. The policy forbids it: a red
> invariant means the implementation is wrong, unless a human revises the
> spec. So the validation moved to where the token is spent instead, which
> turned out to be the better design anyway. It covers every future mint site
> rather than the ones someone remembered to audit.
>
> The guard did not prevent a security breach. It prevented a worse outcome:
> a plausible change, a green suite, and a silently weakened guarantee that
> nobody would ever have gone looking for.

### Make coverage rot impossible

Every layer above is configured by a hand-maintained list with a "keep in
sync" comment and nothing that enforces it. When such a list drifts, the
failure is silent and flattering: the tool still runs, still passes, and
quietly stops looking.

```python
# tests/test_verification_wiring.py
def test_every_contracted_function_is_symbolically_checked(self):
    """A @deal contract that CrossHair never runs is decoration."""
    missing = _deal_contracted_functions() - _crosshair_targets()
    assert not missing

def test_every_invariants_file_is_in_the_oracle_or_documented_as_excluded(self):
    """A spec file absent from the oracle does not constrain any mutant."""
    ...
```

The second test is not hypothetical. Adding a new property file left the
module's mutation score unchanged at 61.3%, because mutmut only runs the
hand-listed oracle. Adding the file to `pytest_add_cli_args_test_selection`
took the score to 93.5%. The file existed, passed, and measured nothing.

> **In the LLM loop.** Ask a model to "add the new test file to the
> verification setup" and it adds the file. Whether it also updates four
> hand-maintained registries (the CrossHair target list, the mutation scope,
> the mutation oracle, the type-check scope) depends on whether it happened to
> know they exist. Nobody notices the omission, because the failure mode is
> silent and flattering. These wiring tests convert "the agent must remember"
> into "the suite fails until it is wired". Only the second version survives a
> hundred sessions.

---

## 8. Putting it together

### First: what "exit-class" means, and why it is the scariest boolean here

Every order either **increases** your exposure or **reduces** it.

- You hold **+75 shares** of WDS. Selling 75 takes the position to 0. That
  is an **exit**: risk removed.
- You hold **0** shares. Selling 75 takes the position to **−75**, a short.
  You now owe 75 shares you never had. That is an **open**: risk added, and
  the loss on a short has no bound, because a price can rise forever.

Both are `SELL` orders. The action word tells you nothing. Only the action
combined with the position you already hold does.

The system must treat these completely differently. MMR refuses orders for
good reasons: the position would be too large, the daily loss limit is hit,
the instrument is denylisted, the account value cannot be read. Every one of
those reasons is an argument against taking on more risk. Applied to an exit,
they become perverse: you would refuse to let someone close a losing position
because they are losing money. A blocked exit can turn a bad day into a
catastrophic one, and a stop-loss you refuse to place is not a stop-loss.

So the rule is: **exit-class orders are never refusable.** They skip the trading
filter, the leverage check, the risk gate, the approval requirement, and the
approver notional tier.

This one boolean therefore decides whether five safety gates apply at all:

```
reduces_exposure(...) == True   →  all five gates SKIPPED (correct for a genuine exit)
reduces_exposure(...) == False  →  all five gates APPLY   (correct for an open)
```

A wrong `False` is an annoyance: a legitimate exit gets gated, and might be
refused. A wrong `True` is the whole system's failure mode in one value: an
opening order that faces no checks at all. That is why every layer in the
toolchain points at it, and why the property in section 3 states
quantity-independence. A backdoor needs a threshold to hide behind.

### The function

```python
# trader/trading/exit_class.py
@deal.safe
def reduces_exposure(action: str, held: float, quantity: float) -> bool:
    try:
        qty = float(quantity)
        position = float(held)
    except (TypeError, ValueError):
        return False
    if not math.isfinite(qty) or qty <= 0:
        return False
    if not math.isfinite(position) or position == 0.0:
        return False
    act = str(action).strip().upper()
    if act == 'SELL':
        return position > 0
    if act == 'BUY':
        return position < 0
    return False
```

Every layer touches it:

| Layer | What it contributes |
|---|---|
| **Extraction** | The decision is pure (no `self`, no I/O), so tools can reach it. The position lookup stays in the runtime. |
| **`deal`** | `@deal.safe`: total (raises nothing). That it is side-effect free is checked in its source by `tests/test_kernel_purity.py`. |
| **CrossHair** | In `TARGETS`; symbolically checked, clean. |
| **Hypothesis** | Quantity-independence + the direction rule + fail-closed on every degenerate input. |
| **mutmut** | Injects bugs to check that the tests notice. It first scored 61.3%: nearly 4 in 10 injected bugs went undetected, including three that flipped a fail-safe `return False` into `return True`, which is a fail-open version of the guards. After the property above joined the mutation oracle: 93.5%. The 2 remaining survivors are proven equivalent. They differ only at `position == 0.0`, which the guard above already excludes, so no input can tell them apart. |
| **`ty`** | The module is in the kernel scope, held at zero. |
| **Wiring tests** | Fail if it ever drops out of TARGETS or the mutation scope. |

Before this treatment, the predicate lived inline in a 2,000-line module.
The spec mocked it. No contract covered it. The mutation scope excluded it.
The `qty > 1000` backdoor shown earlier survived the entire suite. Now it
turns two properties red.

---

## 9. Layer 6: live testing under LLM monitoring

Every layer so far runs against the code. This layer runs the code against
reality, with the LLM watching.

The static layers share one limit: they verify properties you stated, about
components you scoped, under a model of the environment you assumed. Three
kinds of bug pass through untouched:

1. **Unstated specs.** A rule that exists as prose (in CLAUDE.md, or a
   docstring) but never became an assertion. The toolchain cannot check a
   sentence nobody encoded.
2. **Seams.** Two components that each pass their own tests, and interact
   through shared broker state that neither test suite models.
3. **Wrong environment models.** The broker's real behaviour. No analysis of
   your code can reveal facts about theirs.

Live testing closes all three, and the LLM in the monitoring seat makes it
affordable. The procedure, as MMR runs it in paper trading:

1. **Pick a path that has never executed in production.** A protective stop
   that has been placed but never triggered. A refusal gate that has never
   refused. A resize that has never run against live protective orders.
2. **Induce it, deliberately.** Buy a small position and place a stop two
   cents under the bid. Propose an order sized to breach a limit, and expect
   the refusal. Deploy a synthetic strategy that signals every bar, to force
   a pyramiding add.
3. **The LLM watches the logs, the order book, and the event store** while
   the path executes, and compares each against the documented intent.
4. **Every discrepancy becomes a fix plus a pinned regression the same day**,
   wired into the mutation scope and oracle, then deployed and confirmed
   against the live system.

One session of this executed 18 first-time paths and surfaced nine real bugs.
All nine were in code with passing tests, a clean type gate, and a recorded
mutation baseline. A follow-on session, probing code written that same day,
produced nine more findings, of which five needed the live system.
Section 14 summarises both;
[Appendix A](#appendix-a-what-live-testing-finds-and-what-the-toolchain-finds)
scores each finding against the question "could the other half have caught
this?"

Read the second scoreboard before adopting the layer. Live testing is the
expensive half, and it is worth knowing which faults it is the only way to
reach.

### Three practices that decide whether a probe tells you anything

The follow-on session added these. Each came from a probe that would have
reported the wrong answer without it.

**Run a control beside the probe.** A probe alone shows you what happened. It
does not show you whether that was the new behaviour or the old one. We fixed
the flip residual, deployed, and probed it: `sell GOOGL --quantity 3` against 1
share held. Two orders appeared. That looks like the split working. The control
told the truth: the same command shape on a flat symbol, `sell AAPL --quantity
2`, was refused. So the flip's opening half had been allowed where an identical
plain open was refused. The split was working and a gate above it was not.
Without the control we would have recorded a pass.

**One live find earns a systematic search.** A live probe is expensive. The
grep it justifies is free. After the gate above the splitter turned out to ask a
different question, we listed every caller of the same classifier. One of them,
the approver notional tier, had the same hole: it exempted a split flip's
opening half from the notional threshold. A 50,000 dollar opening short with no
approver key was exempted as a "flip remainder" while the identical order from
flat was refused. That one needed no broker contact at all. The live find paid
for the audit, and the audit found the instance the probe could not reach
because the feature is off by default.

**Check the fix the way you checked the bug.** Twice in one session, the fix
carried the same shape of hole as the bug it closed. Order-splitting was
correct and did not close the residual, because a gate upstream had already
exempted the order. The service-restart fix detected a restart correctly and
still left the feed dead, because the first status read can land after the
restart it was meant to notice. Both were caught by re-running the original
probe against the fix. A fix is a new piece of code, and it deserves the
procedure that found the fault.

Two design points make the layer safe enough to run:

- **Paper trading plus broker-side stops.** The account is simulated, and
  every held position carries a GTC stop order at the broker, which executes
  even if the whole software stack dies mid-test.
- **The counterexample-first rule applies here too.** A live find is not
  fixed until the failing behaviour is reproduced as a test. The live event
  gives you the property; the toolchain keeps it.

> **In the LLM loop.** The reason this layer works at all is the same agent
> occupies every seat: it watches the pulse lines, reads the event store,
> writes the fix, writes the regression, wires the toolchain, deploys, and
> verifies the deployed behaviour. The find-fix-pin-deploy-verify cycle ran
> nine times in one market day. A human team doing the same work serially
> measures that cycle in days per bug, and the live context (which log line,
> which order id, which position) has gone cold by the time the fix lands.

---

## 10. Running everything

Fastest → slowest. All dev-only; none of it ships in the container.

```bash
# type gate: seconds. Runs on every commit that touches trader/ (pre-commit).
uv run python scripts/ty_gate.py
uv run python scripts/ty_gate.py --update      # re-record baselines (human-reviewed)

# the gates' own wiring (section 7, "Make coverage rot impossible"): seconds
uv run python -m pytest tests/test_verification_wiring.py tests/test_mutation_gate.py tests/test_kernel_purity.py -q

# the test suite, including the human-owned spec
uv run python -m pytest tests/ --timeout=60 -q --ignore=tests/test_ibrx_async.py
uv run python -m pytest tests/invariants/ -q --timeout=120     # the specification alone

# symbolic execution over the contracted functions: tens of seconds per function
uv run python scripts/crosshair_check.py
uv run python scripts/crosshair_check.py order_math --timeout 30

# mutation testing: minutes for one small module
scripts/run_mutation.sh cores        # the fast pure cores
scripts/run_mutation.sh all          # everything
scripts/run_mutation.sh survivors    # list what survived: the interesting part
scripts/run_mutation.sh check        # compare to the recorded baseline
scripts/run_mutation.sh baseline     # re-record (human-reviewed, full pass)

# the execution model of the order path (Appendix B.8; docs/EXECUTION_MODEL.md)
scripts/run_execution_model.sh       # its gate, with the tally of the run
scripts/run_execution_model.sh kill  # its kill matrix
```

What these cost has changed since this section was first written. The suite
was under 2,000 tests then. A collection at commit `32b84941` (2026-12-20)
finds 91,547, the one serial run on record took 5 hours 13 minutes on a busy
machine, and in practice the suite is run as whole files in several
processes. CrossHair has 152 targets. Mutation testing has 72 modules in its
scope, and no run over that scope has been made since the December 2026
repairs. Sizes, times, the command for running in several processes, and
which gate was last run on which tree are kept in one place:
[`VERIFICATION_2026-12.md`](VERIFICATION_2026-12.md), "Running the gates" and
"Limits of this verification". Read the second before trusting the first.

Enforcement is `pre-commit` (this repo has no CI, and nothing runs a gate on
a schedule):

```yaml
# .pre-commit-config.yaml: its eight hooks, by id and stage
- id: env-credentials-guard          # pre-commit: no .env credentials in the index
- id: private-values-guard           # pre-commit: none of the operator's private values in what a commit adds
- id: private-values-message         # commit-msg: nor in its message
- id: invariants-guard               # pre-commit: spec and implementation may not move together
- id: invariants-revision-evidence   # commit-msg: a commit that removes spec lines carries its four points
- id: ty-gate                        # pre-commit: no new diagnostics beyond baseline
- id: crosshair-check                # manual: too slow for every commit; run deliberately
- id: execution-model-tier2          # manual: the model's gate, before pushing a change to the order path
```

The two manual hooks are run by hand, and `--all-files` is part of each
command. Without it the tool sets every unstaged change aside for the length
of the run, and the check is of the last staged state, not of the file you
were editing:

```bash
uv run pre-commit run crosshair-check --hook-stage manual --all-files
uv run pre-commit run execution-model-tier2 --hook-stage manual --all-files --verbose
```

---

## 11. When *not* to reach for these

Proportion matters. The whole toolchain aims at a small, pure, dangerous
core: a few hundred lines where being wrong costs money.

- **Contracts** need pure functions. Do not contract something that reads
  config, hits a database, and builds a human-readable string. Extract the
  pure part and contract that.
- **CrossHair** needs small, referentially-transparent functions. It times out
  on anything wide, and a timeout tells you nothing.
- **Mutation testing** on a UI or a reporting method mostly produces string
  mutants. In MMR's own numbers, 85 of `position_sizing`'s 161 survivors live
  in a `session_summary()` reporting method and cannot affect a single traded
  dollar. Classify by consequence, not by count.
- **Property tests** are wasted on functions with no interesting invariant.
  "Returns a dict with these keys" is not a property worth the machinery.

The proportionality rule follows from the loop framing: apply this where you
would not accept "the tests pass" as an answer. In MMR that started as order
construction, the risk gate, position sizing, and the exit-class decision, a
few hundred lines in total. If a mistake means a bad table on a terminal,
review-by-skimming is a rational trade. If it means an unbounded short
position, it is not.

*(December 2026: the rule stands, and MMR had applied it too narrowly. The
code that carries a kernel's answer to the broker, the command line's order
commands included, can also produce the unbounded short, and it had been left
on the skimming side. Appendix B.1 tells how that was measured.)*

---

## 12. Adopting this on a real project

Everything above is what the tools do. This section is how to get there, on
a new project or on one that already exists, plus what it actually cost
here.

### First, the load-bearing decision

**Pick the dangerous core, and be ruthless about how small it is.**

Every one of these techniques has a cost that scales with surface area, and
a benefit that scales with consequence. So the first question is not "which
tool". It is "which few hundred lines would I be unable to sleep after
shipping wrong?"

In MMR that is roughly:

| In the core | Not in the core |
|---|---|
| amount → share-count conversion | most of the CLI: its tables, listings and help |
| the risk gate's decisions | reporting and summary output |
| exit-class classification | data downloads, scanners |
| position sizing caps | backtest plumbing |

That is a few hundred lines out of tens of thousands. If your answer is
"all of it", you have not answered yet. Applying this everywhere is how the
method dies of exhaustion in week three.

*(December 2026: start this small anyway, and then check the line. MMR's
first answer left out the code that turns a typed command or a strategy's
signal into an order's side and size, and that code belonged in the left
column. Appendix B.1 has the measurement that showed it.)*

A useful heuristic: where would you refuse to accept "the tests pass" as an
answer? That is the core.

### Path A: starting a new project

The order matters, because each layer makes the next cheaper.

1. **Type checker plus a fail-closed gate, on day one.** The cheapest win.
   No test-writing required. Adopting it later means burning down a backlog
   of diagnostics instead of never creating one.
2. **Write the invariants before the implementation.** This is not TDD
   exactly. You are not writing example tests. You are writing down the two
   or three sentences that must never stop being true. *"An order that
   reduces a position is never refused."* *"A returned share count never
   costs more than the budget."* Give those to the LLM as the specification.
3. **Make the dangerous decisions pure.** The single highest-leverage
   structural habit, and the one an LLM does not do unprompted: separate
   deciding from doing. A decision that takes plain values and returns a
   plain value can be contracted, property-tested, symbolically checked, and
   mutation-tested. The same logic buried inside a method that also reads a
   database can only be tested through mocks.
4. **Contracts on those pure functions** as you write them.
5. **Mutation testing once the suite exists.** Treat the first run as a
   review of your tests, not your code.
6. **CrossHair last**, on the handful of numeric functions where a
   pathological float is plausible.

### Path B: retrofitting an existing codebase

The trap is trying to reach a clean state before getting any value. Do not.

1. **Baseline, don't fix.** Run the type checker, record every existing
   diagnostic as accepted, and gate only on *new* ones. MMR's advisory scope
   started at 49 diagnostics and is still not zero. Zero was never the point.
   The ratchet is the point.
2. **Find the dead code first.** Retrofitting is a good excuse to delete.
   This session removed three packages (19 files, 5,673 lines) that could not
   even be imported (`ModuleNotFoundError: No module named 'arctic'`), and
   had sat next to the live code looking plausible. Verification applied to
   dead code is pure waste. Worse, dead code is a trap for an LLM grepping
   for "the CLI".
3. **Extract one decision.** Pick the single scariest boolean or number in the
   system and pull the *decision* out into a pure function, leaving the I/O
   where it is. In MMR that was one afternoon's work and it changed the
   predicate from untestable to 93.5% mutation-covered.
4. **Write one property for it.** Just one, stating the thing that must never
   happen.
5. **Run mutation testing on that one module.** This is the moment the method
   sells itself: you will discover your brand-new property does less than you
   thought.
6. **Only then widen.**

> Steps 3–5 are a half-day and produce a complete worked example inside your
> codebase. That is worth more than any tutorial for convincing colleagues,
> or for giving an LLM a pattern to imitate.

### Prompts that actually change what you get back

Models default to example-based tests, and to putting logic wherever the
data already is. These instructions reliably move them, phrased as you would
type them.

**Making decisions extractable:**

```
Before implementing: separate the DECISION from the I/O.
Put the decision in a module-level pure function that takes plain
values (no self, no config lookups, no network) and returns a plain
value. The caller can do the lookups and pass the results in.
```

**Getting properties instead of examples:**

```
Do not write example tests for this. Write a Hypothesis property.
State the invariant that must hold for ALL valid inputs, and let
Hypothesis generate them. A specific number in an assertion is a
sign you are still writing examples.
```

**The one that catches the backdoor class:**

```
Is there an input dimension this function's answer must NOT depend on?
If so, write that independence as the property.
```

That single question produced the strongest test in this repo. The
exit-class answer must not depend on order quantity, so a size-triggered
backdoor has nowhere to hide. No threshold can exist inside a function whose
answer is constant in that variable.

**Widening a generator (the failure mode from section 3):**

```
Review the Hypothesis strategies in this test. For each bound, ask
whether excluding that region hides a bug: zero, negative, sub-1,
non-finite, empty. Widen them, then tell me which assertions break.
Do NOT adjust the assertions to keep them passing.
```

**Turning a mutation run into work:**

```
Here are the surviving mutants. For each one, decide: real test gap,
or equivalent mutant. If it is a gap, add a test that KILLS it and
show me the mutation score afterwards. If you claim equivalence, prove
it: show me why no input can distinguish the original from the mutant.
Do not modify the source to raise the score.
```

That last sentence matters. Without it, you get production code
"simplified" until the mutant no longer exists, which raises the number and
destroys the signal.

**The standing rule, worth putting in your `CLAUDE.md` / `AGENTS.md`:**

```
tests/invariants/ is the specification and is human-owned. If a change
makes an invariant fail, the implementation is wrong: fix the code, or
stop and tell me the property needs revising. Never edit an invariant to
make an implementation pass.
```

### What it cost, and what it caught (one session, n=1)

Be straight about the evidence: this is one weekend on one codebase, with no
control group. Nobody ran the counterfactual. What follows is what happened,
not a measured effect size.

**Caught, in a suite that was fully green beforehand:**

| Layer | Finding |
|---|---|
| CrossHair | `ZeroDivisionError` from denormal float underflow, on the conversion every order path uses |
| Property | A `qty > 1000` backdoor in the exit-class predicate that passed every one of the 41 invariants and 1,882 suite tests then in place |
| Mutation | An untested silently-approving path in the leverage check |
| Mutation | A brand-new set of tests that killed 1 of 5 mutants: confident tests that verified nearly nothing |
| Fail-closed gate | The type gate reporting `OK`/exit 0 on every run where the checker had not run at all |
| Spec guard | An implementation change that would have required weakening a human-owned property |
| Wiring test | A new spec file that measured zero mutants until it joined the oracle |

**Rough costs, measured:**

- Type gate: **seconds**, every commit.
- Property tests: minutes to write, **~10s** for the invariants suite.
- CrossHair: **tens of seconds per function**; run deliberately, not on commit.
- Mutation, one module: 2–5 minutes. Full kernel: ~15 minutes.
- Retrofit of the scariest predicate (extract, contract, property, mutation,
  wire into the gates): one session. It went from 61.3% to 93.5% mutation
  coverage, with the two remaining survivors proven equivalent.

**The honest counter-evidence.** The method is not free, and this session
showed its costs too:

- I proposed a "fix" to the sizer that broke 45 tests, because I had
  misunderstood which of two callers relied on the existing behaviour. The
  tests caught it. My reasoning did not. That is the system working, and it
  is also an hour spent on a change that got reverted.
- My first attempt at killing five mutants killed one. The discriminating
  inputs had to be derived numerically rather than reasoned out.
- I misread which argument a type diagnostic referred to and wrote a wrong
  explanation into a commit message. The next commit corrected it.
- I hypothesised that mutation scores were nondeterministic and used that to
  explain an anomaly. Three controlled runs proved me wrong.

A later session added two more of the same kind, both worth reading as the
argument rather than as an aside:

- I stated that market orders were recorded at a price of zero, and designed a
  fix around it. The live database said the value was the broker library's
  unset sentinel, 1.797e308. The wrong model would have produced a worse bug
  than the one being fixed, because that sentinel is finite and positive and so
  survives the obvious guard.
- I wrote a fail-closed rule that was correct and would have stopped all
  trading for a day the first time anyone switched the feature on. It took
  enabling it on the live paper system to see that.

Every one of these was an LLM being confidently wrong inside a loop designed
to catch that. This is the argument. The tooling is not there because models
are bad. It is there because plausible-and-wrong is the characteristic
failure, and it is invisible to review precisely because it reads well.

A later session added two more, and they share a mechanism worth naming:

- I reported that a CLI command returned stale data. It does not. It resolves
  the symbol correctly, and I had inferred the behaviour from the storage layer
  instead of running the command.
- I reported that a safety gate was disabled for every strategy in the live
  roster, which would have been a serious outage. It was not. My probe passed a
  configuration string where the runtime passes a parsed enum, and the function
  raises on one and works on the other. The gate was fine.

Both were **reconstructions of production rather than production**. A probe
that is meant to tell you what the live system does has to use the live
system's own types and call path, or it is measuring a plausible-looking
neighbour. In each case the correction came from re-running against the real
code path, and in the second the alarm was loud enough that publishing it
without checking would have been costly.

Note what caught each one. The suite caught the sizer change. Controlled reruns
caught the nondeterminism claim. Reading the live database caught the
zero-price claim. Switching the control on caught the fail-closed trap.
Re-running against the real call path caught the last two. Five different
layers, and no layer would have caught more than its own.

### Failure modes of the method itself

- **Applying it everywhere.** The fastest way to abandon it. Core only.
- **Chasing the mutation score.** `position_sizing` sat at 70.9% when this
  was written (July 2026), and that was correct: 85 of its survivors sat in a
  reporting method. A rising number is not the goal. A specific survivor with
  an explanation is.
- **Letting the agent re-baseline.** `--update` on any of these gates is a
  human-reviewed act. An agent that can re-record the baseline can make any
  regression disappear.
- **Property theatre.** `assert result is not None` is a property in the same
  way a smoke alarm with no battery is a smoke alarm.
- **Forgetting the generators.** The single most likely way your property suite
  is weaker than you think. Re-read section 3's caveat.

### The smallest useful version

If you do nothing else on an existing project:

1. Turn on a type checker with a **baseline** and a **fail-closed** gate.
2. Pick the scariest function. Make its decision **pure**.
3. Write **one** property that says what must never happen.
4. Run **mutation testing on that one module** and read the survivors.

That is an afternoon, and step 4 will tell you something surprising about tests
you already trusted.

---

## 13. Layer 7: controls that must fail

Every layer so far checks code against a spec. There is a failure mode none of
them can catch, and it only appears when the code being verified is a
**measurement instrument** - a backtester, a statistic, an evaluator.

An instrument can be correctly implemented and still measure the wrong thing.
Contracts, properties and mutation testing all verify that the code does what
you said. None of them can tell you that what you said was the wrong question.

The fix is old and comes from the lab, not from software: run the instrument
on a sample whose true answer you already know, and check it reports that
answer.

### The null control

```python
# trader/simulation/synthetic_markets.py
def driftless_session_bars(days=250, seed=0, annual_drift=0.0, ...):
    """A year of 1-minute bars containing, by construction, NOTHING to find."""
    sigma = annual_vol / np.sqrt(252.0 * per_session)
    mu = annual_drift / (252.0 * per_session)
    steps = rng.normal(mu, sigma, n)      # i.i.d. - no bar predicts the next
    close = start_price * np.exp(np.cumsum(steps))
```

Run the real pipeline over it - same strategy class, same grid, same
Backtester, same execution semantics - and read off what it reports. On this
repo, the best of 180 searched configurations scored **Sharpe 2.26, profit
factor 2.40, +22.0% return** on data with nothing in it.

That is not a bug. It is the **zero of the scale**. Every result the pipeline
produces has to be read against it, and until you have measured it, "profit
factor 1.8" is a number without a unit.

Two details that decide whether the control is honest:

**Match the beta.** A long-biased strategy on real equities earns the market's
rise for free. A zero-drift null hands the real result the entire equity risk
premium and calls it edge. `annual_drift` adds a constant to the *mean* of the
same i.i.d. process, so the series trends without becoming predictable - no
rule computable from bars `0..t` forecasts `t+1` better than the constant does.

**Assert that the null is null.** The whole argument rests on the claim that
the data contains nothing. If the generator accidentally carried drift or
autocorrelation, the "manufactured" result would be partly real, the zero
would sit too high, and genuine strategies would be rejected against a rigged
benchmark - silently. So `tests/invariants/test_null_market.py` states each
way a strategy could make money there and asserts all of them fail:

```python
def test_no_serial_correlation(self, seed):
    """Momentum and mean reversion both show up here. A breakout strategy
    needs positive lag-1 correlation to work; a fade needs negative."""
    r = _log_returns(driftless_session_bars(days=120, seed=seed))
    rho = float(np.corrcoef(r[:-1], r[1:])[0, 1])
    assert abs(rho) < 0.02, f'lag-1 autocorrelation {rho:+.4f} is exploitable'
```

### The null control catching a live bug

The null market calibrates. A null *column* inside a real analysis does
something stronger - it catches the instrument being wrong.

`scripts/signal_scan.py` scores cross-sectional signals against forward
returns. Among the real signals it carries one deliberate fake:

```python
# A deliberate control: pure noise. Its IC must be indistinguishable from
# zero, and if it is not, the harness is broken rather than the market
# being predictable.
'random_control': pd.DataFrame(
    np.random.default_rng(0).normal(size=px.shape),
    index=px.index, columns=px.columns),
```

First run:

```
signal                h   mean IC   t-stat   ...
momentum_12_1        21    0.0176     4.06        <- looks like the best row
random_control       21    0.0021     2.07        <- pure noise, "significant"
```

The control was significant. Since noise cannot predict returns, the
**statistic** was wrong, not the market.

The cause: at horizon 21 sampled daily, consecutive observations share 20 of
21 days of the same forward return. They are nowhere near independent, and the
naive standard error is too small by roughly `sqrt(h)` - inflating *every*
t-statistic at `h > 1` by the same factor. Newey-West with Bartlett weights
corrects it:

```
signal                h   mean IC   t(NW)  t(raw)
momentum_12_1        21    0.0176    1.19    4.06   <- not significant at all
random_control       21    0.0021    1.97    2.07   <- correctly unremarkable
```

Without the control, three false discoveries would have been reported as
findings, and the strongest-looking row in the table was noise.

### The oracle control

The null catches an instrument that sees signal where there is none. Its
mirror catches one that is *blind* to signal that is definitely there - and
you need both, because an instrument can be broken in either direction.

```python
# tests/invariants/test_signal_eval.py
def test_a_perfect_oracle_scores_one(self):
    """A signal that IS the next period's return must score IC = 1.0. If
    this fails low, the signal is being compared against the wrong bar."""
    prices = _panel()
    oracle = prices.shift(-1) / prices - 1.0
    ic = information_coefficient(oracle, prices, horizon=1)
    assert ic.mean() == pytest.approx(1.0, abs=1e-9)

def test_yesterdays_return_is_not_predictive_of_tomorrow(self):
    """The same construction shifted the other way. On a random walk this
    must be ~0; if it comes back near 1.0 the frame is being correlated
    with itself."""
    past = prices / prices.shift(1) - 1.0
    assert abs(information_coefficient(past, prices, horizon=1).mean()) < 0.2
```

Those two are a pair. If the forward-return alignment were off by one, their
results would **swap** - and nothing else in the output would look different.
That is the whole reason they exist: the bug is invisible in every other
symptom.

### Why the other layers cannot do this

A property test asks *"does `f` satisfy `P` for all inputs?"* A control asks
*"on this specific input, is the answer the one the physics demands?"*

Hypothesis will never generate "a column that is literally tomorrow's return".
It is not an edge case to be discovered - it is a **designed** case whose
answer is known analytically. Mutation testing has the same blind spot: it
confirms your tests notice when the code changes, not that the code was
measuring the right quantity to begin with.

So: **whenever the code under test produces a number a human will act on, add
a case whose right answer you know, in both directions.**

### Contracts fire far from the bug

One more thing this session demonstrated, which is an argument for contracting
pure kernels even when the bugs live in the orchestration around them.

`run_panel` had a marking bug: positions whose bar was missing on a given day
were skipped when valuing the book, so a holding's value vanished from equity
and reappeared the next day. The visible symptom was a reported **-96%
drawdown** - implausible, but drawdowns happen, and nothing else looked wrong.

What actually stopped it was this, three call-frames away:

```python
# trader/simulation/panel.py
@deal.pre(lambda weights, equity, prices, allow_fractional=False: equity >= 0.0)
def target_positions(weights, equity, prices, allow_fractional=False):
```

With shorts in the book the same erasure drove marked equity *negative*, and
`target_positions` - a small pure function that knows nothing about marking -
refused to size against it. The contract on the **consumer** caught a bug in
the **producer**.

The lesson generalises: state invariants on the small pure functions even when
you expect the bugs to be elsewhere. They are cheap to state there, and a
violated precondition is a tripwire for anything upstream that corrupts their
inputs.

### What caught the agent's mistakes, and what did not

This tutorial's premise is that a human is directing an LLM rather than
reading every line. So the honest question is: over one working session, what
actually caught the LLM's errors?

| mistake | caught by |
|---|---|
| `BacktestTrade` constructed without required fields | **ty gate**, statically, before any result was reported |
| holdings erased from equity when a bar was missing | **`deal` precondition**, three frames away |
| a wrong expectation about position sizing | **the invariant itself** - writing it forced the real semantic to be learned |
| staging spec and implementation in one commit | **pre-commit spec guard** |
| every t-statistic inflated by overlapping returns | **the noise control** |
| denormal underflow in `ic_t_statistic` | **CrossHair** |
| **calling conId 756733 "GOOGL" when it is SPY - twice** | **nothing. Only checking by hand.** |
| **inventing a deadlock diagnosis from a bad `ps` grep** | **nothing. Only checking by hand.** |

The first six are the toolchain working exactly as designed, including one
case where a test failure taught the agent something it had wrong rather than
revealing a code defect.

The last two are the gap, and they are worth naming precisely. Both were
**narrative** errors, not code errors. In the first, a number was attributed
to the wrong entity - every figure computed correctly, about the wrong stock,
and reported with confidence through an entire analysis. In the second, an
observation ("2 processes, 0% CPU") was explained by a cause that had never
been checked (DuckDB lock contention), and the explanation was then *written
into a code comment* as established fact. The processes were fine; the `grep`
was wrong, because `ProcessPoolExecutor` spawns children under a different
command line.

No type system, contract, property or mutation score has anything to say about
either. The code was correct in both cases. The **claim about** the code was
wrong, and claims are not in the scope of any static gate.

The mitigations are procedural rather than technical, and they are worth
adopting explicitly when an agent is doing the work:

- **Resolve identifiers at the point of use, every time.** Never carry a
  remembered symbol-to-id mapping across steps. `mmr resolve <conid>` costs a
  second; the alternative cost a full analysis and its write-up.
- **Separate the observation from the inference, and say which is which.**
  "0% CPU" was an observation about a `grep`, not about a process. Writing
  those as one sentence is what turned a measurement error into a fabricated
  failure mode.
- **Before writing a cause into a comment or a commit message, ask what would
  falsify it.** A diagnosis that cannot be falsified in the next thirty
  seconds has not been made yet.
- **Prefer a second measurement to a better explanation.** Checking
  `docker stats` would have shown 931% CPU immediately.

That is the honest boundary of this toolchain. It hardens the code
extremely well. It does not check what you *say* about the code, and an LLM
generates far more prose than code.

## 14. The loop, restated

The premise: `human intent → LLM → code → ??? → ship` needs something better
than "the tests pass" in the `???`. That something is six practices:

**1. State intent where a machine can check it, and where the LLM cannot
quietly edit it.**
Not a docstring, not a comment, not a ticket. A contract, a property, or a
type. In this repo those live in `tests/invariants/` and in `@deal`
decorators. A pre-commit guard stops implementation and spec from moving in
the same commit.

**2. Let the machine attack the code, not just exercise it.**
Hypothesis generates the inputs nobody thought of. CrossHair solves for the
inputs outside plausibility. Both search for places where code differs from
intent. That is a different activity from confirming that code does what its
author expected.

**3. Verify the verifier.**
The model wrote the tests. Mutation testing is the only cheap way to find out
whether those tests check anything. In one session it caught a set of freshly
written, sensible-looking tests that killed one mutant out of five.

**4. Make the gates incapable of lying.**
A gate that passes when it did not run manufactures false confidence. Fail
closed on a missing tool, a missing baseline, or a partial run.

**5. Make coverage rot mechanical, not remembered.**
Hand-maintained registries drift silently. Write a test that fails when a
module, contract, or spec file is left unwired. That test is worth more than
any instruction to "remember to update the list".

**6. When the code produces a number a human will act on, test it against a
sample whose answer you already know - in both directions.**
Contracts and properties verify the code does what you said. They cannot tell
you that what you said was the wrong question. A null control (feed it noise,
demand it report nothing) catches an instrument that sees signal where there
is none; an oracle control (feed it the answer, demand it report certainty)
catches one that is blind to signal that is definitely there. In this repo the
null caught every t-statistic being inflated by overlapping observations, and
the pair together pin an alignment bug that is invisible in every other
symptom.

### What the static toolchain bought

Each of these was invisible to a green test suite:

| Found by | What it was |
|---|---|
| CrossHair | `ZeroDivisionError` from a denormal float underflow, on the single conversion every order path uses |
| Property test | A size-triggered backdoor in the exit-class predicate. It passed all 1,882 tests. |
| Mutation | An untested, silently-approving path in the leverage check. Also a set of new tests that verified almost nothing. |
| Fail-closed gate | The type gate reported "OK" with exit 0 on every run where the type checker never ran. |
| Spec guard | An implementation change that would have quietly weakened a human-owned safety property. |
| Mutation | 51 gaps in tests written the same hour. One example: every test for a valuation used a multiplier of 1.0, where multiplying and dividing by it agree, so nothing could tell the two apart. |
| Mutation | Two mutants of a float step-down that survived because the code only does work at denormal magnitudes, which no test had ever reached. |
| Contract | Exact float conservation, asserted in a hand-written property, turned out to be unsatisfiable by any implementation. The `deal` postcondition found the counterexample. |
| Null control | Every t-statistic at horizon > 1 inflated by ~sqrt(h) from overlapping forward returns. The pure-noise column scored "significant"; three findings would have been reported. |
| Contract | Holdings erased from equity whenever a bar was missing, reported as a -96% drawdown. Caught by a precondition three call-frames away, on a function that knows nothing about marking. |
| Type gate | A dataclass constructed without its required fields, in code written minutes earlier. Flagged statically, before the first run reported anything. |
| CrossHair | Denormal underflow again, in a new module: `std > 0` passes, then `std/sqrt(n)` underflows to exactly zero and the division raises. The same class as the order-math bug, two years of code apart. |
| Wiring test | A newly contracted function that was not in the symbolic-execution target list. The toolchain refused to let its own coverage rot. |

### What the full loop bought: the 2026-07-27 case

The static toolchain is half of the method. The other half is live testing
with the LLM watching the run. One day of it, in paper trading, produced the
strongest safety result in this repo's history:

- **18 execution paths ran against the real broker for the first time.**
  A protective stop fired. A pyramid stack built, hit its cap, and closed. A
  real resize cancelled and re-created live protective orders. Every refusal
  gate (risk limits, proposal-approval, approver tier, kill switch,
  gauntlet-enforce, role matrix) refused a real request.
- **Nine real bugs surfaced. All nine were in code with passing tests, a
  clean type gate, and a recorded mutation baseline.** One example: the
  resize path cancelled the auto-executor's stop orders and re-created them
  without attribution. The executor then tracked dead order ids. The worst
  case was a live stop order left behind after a close, able to fire into a
  short position with no gate check.
- **The LLM monitored the run and closed the loop the same day.** For each
  bug: reproduce, fix, write the regression test, wire the test into the
  toolchain, deploy, and confirm on the live system. By the next session, all
  nine bugs had pinned regressions, the modules two of them lived in had
  joined the mutation scope, and the seams two of them crossed had composed
  integration tests.

A follow-on session then built two controls (order splitting, and daily
turnover caps) and produced nine more findings. Five needed the live system.
Four did not, and those four are the useful correction to the first session's
scoreboard: mutation testing found 51 gaps in tests written that same hour, a
contract found a property that no implementation could satisfy, and a grep
justified by one live find turned up the same fault in a second control with no
broker contact at all.

The safety win came from the combination, not from either half:

- Live testing **discovers** the properties that matter. It samples reality,
  including facts about the broker's behaviour that no analysis of our own
  code can reach.
- The toolchain **retains** them. Every discovered failure becomes a
  permanent, machine-checked regression. Live testing without the toolchain
  finds a bug once. With the toolchain, each find is permanent.
- The LLM makes the cycle fast enough to run in one day. Reproduce, fix,
  pin, measure, deploy, verify: nine times, between market open and close,
  while the book stayed protected by broker-side stops the whole time.

A follow-on session ran the queued disciplines and built two more controls.
Nine further findings came out of it, and the split of who found what was very
different: three came from live contact, one from a grep the live finds
justified, one from reading live data before writing any code, and four from
the toolchain. Appendix A analyses both sessions, including which bugs each
half could have caught alone.

That second split matters more than the first. It is evidence that the two
halves find different classes, rather than evidence that one wins.

### The honest limits

None of this makes generated code correct. It makes a specific, narrow class
of wrongness loud, in a core small enough to be worth the effort. Where the
core ends is itself a claim that needs checking. When this section was first
written the tools aimed at a few hundred lines and at nothing else, as a
deliberate proportionality call. In December 2026 the code between those
lines and the broker was held to the same question and did not meet it.
[Appendix B](#appendix-b-beyond-the-kernel---the-december-2026-execution-verification)
is that work, and its last part is this section again at a larger radius: what
was not run, not reached and not measured.

The human stays in the loop, at a different altitude. You no longer review
statements. You review intent: the properties, the contracts, the scopes, and
the decisions about what may fail open. Read those carefully. The
implementation, increasingly, is the part the machine checks for you.

---

## Appendix A: What live testing finds, and what the toolchain finds

*Written the evening after the first session, while the evidence was fresh,
then extended after a follow-on session that built two more controls. It began
as a case study in the toolchain's blind spots. The second half is a case study
in live testing's blind spots, which turn out to be just as sharp.*

### What happened

Every safety layer was green. We then spent one day driving the system's
surface against the real (paper) broker: we fired a protective stop on
purpose, ran a real portfolio resize, forced a pyramiding add with a
synthetic strategy, armed and tripped every refusal flag, and round-tripped a
forex order. Eighteen paths executed in production for the first time.
**Nine real bugs fell out.** No verification session in this repo has matched
that rate.

That result demands an uncomfortable question, answered honestly below:
could a harder push on the toolchain have found these bugs instead?

### The scoreboard

Each bug is scored. "Findable" means: a discipline this tutorial already
teaches, applied more thoroughly, catches the bug with no broker contact.

| # | Bug (commit) | Findable? | What it would have taken |
|---|---|---|---|
| 1 | CLI resize plan crashed rendering float deltas (`5d0b887`) | **Yes, trivially** | Any test that executed the render path. The CLI's render paths were in no test and no mutation scope. |
| 2 | The *approver* role could propose (`08a1a3f`) | **Yes** | The spec existed in the code's own capability table: "approver: approve, reject, reads". A test that enumerates every role × command pair against that table finds the missing branch at once. The example tests checked the denials that existed. Nothing could notice a denial that was absent. |
| 3 | Forex contracts routed to SMART, IB error 200 (`d9637ca`) | **Yes** | CLAUDE.md states the rule: "forex pairs are constructed on IDEALPRO." That sentence was never turned into an assertion. One unit test on `_resolve_contract('EUR', sec_type='CASH')` catches it. |
| 4 | Resize re-created stops without `orderRef` (`1f12fdf`) | **Yes** | A round-trip property: a re-created protective equals the old order except quantity. `execute_resize_plan` had zero tests. Only its pure sibling `compute_resize_deltas` was verified. |
| 5 | Executor tracking pointed at dead stop ids after resize (`1f12fdf`) | **Yes, with composition** | Each side passed its own tests in isolation. The resize tests contained no executor. The executor tests contained no resize. Composing the two fake harnesses reproduces the bug exactly. The bug lived in the seam. |
| 6 | A `Cancelled → Filled` status sequence dropped the fill from the ledger (`55a902f`) | **Plausibly** | A Hypothesis property over arbitrary status sequences ("any sequence that ends in Filled records a fill") finds it at once. Writing that property requires suspecting that IB's stream is non-monotonic. Sequence-fuzzing the environment model is a discipline, not a tool. |
| 7 | 10197 recovery re-requested **0** subscriptions (`87c67fe`) | **Borderline** | Both ends are our code: the registry and the subscription path. An end-to-end wiring test could catch it. The unit test injected the registry state, so it tested the mock. |
| 8 | `whatIfOrderAsync` returns a *list* for CASH (`6c0502d`) | **No** | ib_async's own types say `OrderState`. No property, contract, or stub could know that the real API hands back a list. This is an environment fact. |
| 9 | IB returns *no* whatIf state at all for CASH (`6c0502d`) | **No** | Same. Only the real IB can tell you this. |

Tally: six findable, one borderline, two that require the live environment.

### The three doors

Every escape used one of three doors:

**Door 1: unstated specs.** Bugs 1 through 4 violated rules that already
existed as prose: a CLAUDE.md sentence, a docstring capability table, an
"obviously" symmetric matrix. The toolchain verifies properties you state.
These were never stated where a machine could see them. The forex rule sat in
the documentation for the life of the repo while the code violated it on one
of two paths.

**Door 2: seams.** Bugs 5 and 7 lived between verified components. Mutation
scores, contracts, and properties are all per-component. Nothing asked "what
happens when the resize path mutates state the executor tracks?" The
components passed in isolation and composed into a hazard: a stale tracking
id whose worst case was a GTC stop firing into a flat book, which is an
unattended short position.

**Door 3: wrong environment models.** Bugs 6, 8, and 9. The code's model of
IB was wrong: it assumed statuses are monotonic, whatIf returns one state,
and every instrument has margin data. No analysis of our code can reveal
facts about theirs. Note also: the fail-closed flip from earlier the same day
is what made two of these visible at all. Fail-open had swallowed the whatIf
crash silently, forever. A fail-closed gate is, among other things, an
environment-mismatch detector.

### What "pushing harder" means, and what happened when we did

Each door implies a discipline. The follow-up work ran the first two to
completion; the results are themselves evidence.

1. **Cover the found bugs first** (done, `20cea83`). Auditing the nine bugs
   against the toolchain found three coverage gaps. Closing one of them
   repeated the day's lesson at small scale: `order_lifecycle.py`, the module
   that writes the ledger rows, entered the mutation scope and scored 61.7%.
   About 90 survivors sat inside `_record_event`. Every field of the ledger
   row could be corrupted without a test noticing, because the tests asserted
   event types and never content. The row is now pinned field by field
   (78.1%).
2. **Seam tests** (done, `0c18cbd`). One shared fake broker that both
   components mutate for real: `execute_resize_plan` acts on it through a
   stubbed RPC, and the executor reads it through its SDK. The harness
   reproduces the live resize sequence end to end, including the
   counterfactual (strip the attribution the way the old code did, and the
   orphaned stop provably survives the close). On its first run the harness
   also surfaced a three-way interaction nobody planned to test: the
   trim-to-zero seam collided with the empty-broker grace period, which
   correctly refused to believe an all-empty book.
3. **Docs-as-spec extraction** (queued). Mine CLAUDE.md and the docstrings
   for must / never / always / only sentences. Verify each against actual
   behaviour first, because a wrong doc pinned as a test enshrines the error.
   Each claim lands in one of three buckets: pinned (true, becomes a test),
   doc-bug (false, doc corrected), or flagged (cannot verify cheaply).
4. **Exhaustive matrices for capability tables** (queued). Any
   role/permission table gets an enumeration test over its full
   cross-product, derived from the documented table.
5. **Sequence-fuzz the environment** (queued). Hypothesis over IB status
   streams and error sequences into the lifecycle tracker and the recovery
   loop. This cannot conjure unknown facts. It removes the monotonicity
   assumptions we did not know we were making.
6. **Record reality into fixtures** (ongoing). When live contact reveals an
   environment shape (a list-valued whatIf, an empty CASH response, a
   `Cancelled → Filled` stream), that shape goes into a fixture. The test
   suite accumulates a museum of true IB behaviour.

*(Added 2026-12-20. Items 3, 4 and 5 were queued when this was written. Each
has since been done in part: tests that read the documents (Appendix B.11);
the role table held to the command parser in both directions
(`tests/test_cli_role_surface.py`); and state machines, real-stack harnesses
and a simulated gateway that drive sequences of broker events into the real
components (Appendix B.6 to B.8).)*

### The follow-on session: what happened when the toolchain was pushed

Doors 1 and 2 were then worked, and two more controls were built: order
splitting, and daily turnover caps. Nine further findings came out. The
interesting result is not the count. It is who found what.

| # | Finding | Found by | Broker contact needed |
|---|---|---|---|
| 1 | An oversized close carried an ungated opening remainder (the "flip residual") | Design review, then confirmed live before fixing | To confirm, not to find |
| 2 | Splitting did not close it. A gate above the splitter asked a different question and had already exempted the order. | Live probe **with a control** | Yes |
| 3 | The approver notional tier exempted split remainders too | A grep the previous find justified | No |
| 4 | Restarting one service silently blinded every strategy for 30 minutes, with both services reporting healthy | Live, caused by a routine deploy | Yes |
| 5 | The fix for 4 left the feed dead in one ordering of events | Re-running the original probe against the fix | Yes |
| 6 | Order submissions recorded the broker library's unset sentinel, not a price | Reading live data before writing the fix | Data, not orders |
| 7 | The sentinel is finite and positive, so it passes the obvious guard. A first valuation reported 1.8e308 as a valid notional. | Live data plus a contract | Data, not orders |
| 8 | 51 gaps in tests written the same hour | Mutation | No |
| 9 | A fail-closed rule that would have stopped all trading for a day | Live, by switching the control on | Yes |

Counting precisely: four needed live orders (2, 4, 5, 9), two needed live data
but no orders (6, 7), and three needed neither (1 was found by design review
and only confirmed live; 3 and 8 needed nothing outside the repo).

That is a different shape from the first session, where only two of nine
strictly required live contact. The reason is not that one session probed
better code. It is what the two sessions were doing. The first hunted for
faults in a mature surface, and most of what it found was checkable at rest.
The second built new controls, and the faults it found live were about
INTERACTIONS: which gate runs before which, what one process assumes about
another, what happens to an operator on the day a control is switched on. Those
are the classes no analysis of a single component reaches, however hard it is
pushed.

### Four lessons that were not in this tutorial before

**A probe without a control can report a pass.** Finding 2 looked like a
success. Two orders appeared where one order used to, which is what splitting
is supposed to do. Only the control, the same command shape on a flat symbol,
showed that the opening half had skipped a gate that an identical plain open
did not skip. Design the control before the probe, and expect the probe alone
to be ambiguous.

**A fix deserves the procedure that found the fault.** Findings 2 and 5 are the
same story twice. Splitting was correct and did not close the hole, because
something upstream had already decided. The restart detector was correct and
did not repair the feed, because the first successful status read can arrive
after the restart it exists to detect. Both fixes had passing tests. Both were
caught by re-running the original probe.

**Fail-closed is a direction, not a virtue.** Finding 9 is the sharpest lesson
of the session. The turnover cap refused to act on a total it could not fully
verify, which is the rule the rest of this system follows. Switching it on
produced a refusal of every open for the rest of that day, because the day
already held submissions from before the feature existed. That is fail-closed
and it is a trap. A control that costs a trading day to enable is a control
that gets switched off and left off, and a control nobody dares enable protects
nothing. The fix separated the two situations that had been collapsed into one:
history from before the feature (proceed on the lower bound, and log it) and a
live failure to value an order this build placed (refuse, and point at market
data). Ask what a fail-closed rule costs the operator, not only what it
prevents.

**Check the claim against the data before encoding it.** Finding 6 began as a
confident statement that market orders were recorded at zero. The live event
store said otherwise: they were recorded at the broker library's unset
sentinel, 1.797e308. A fix built on the first model would have been worse than
the bug, because the sentinel is finite and positive and therefore passes
`isfinite(x) and x > 0`. At a quantity of 1.0 the product stays finite, so the
first version of the valuation reported 1.8e308 as a valid notional. One such
number in a cumulative total exceeds every possible cap forever. The predicted
failure was fail-open. The real one was a fail-closed that would have refused
every open permanently.

### What the toolchain caught that live testing could not

The first session invited the reading "live testing 9, toolchain 0". The
follow-on session is the correction.

Mutation testing found 51 gaps in tests written that same hour, and the gaps
were not exotic:

- Every test for the valuation used a multiplier of 1.0. Multiplying and
  dividing by 1.0 give the same answer, so no test could tell the two apart.
- The event-type filter was mutated to "query everything" and survived, because
  every test wrote only the one event type it cared about.
- A `continue` was mutated to `break` and survived a test written for that exact
  mutant, because the store returns newest-first and the test appended the
  events in the other order.
- An assertion that the message contained "2 of" passed when the count was -2,
  because "-2 of" contains "2 of".

None of these are reachable by live testing. A live probe exercises one path
with one set of values. It cannot tell you that your test would still pass if
the code were wrong.

Two more findings came from the code rather than from any test. A fail-closed
branch was unreachable, because an earlier check already refused that input, so
it read as protection while doing nothing. And an order valued at zero was
refused where it should contribute nothing. Both surfaced while writing tests
that tried to reach them.

### The synthesis

The tempting reading of the first session is "live testing 9, toolchain 0".
Taken alone it invites the wrong conclusion. Both sessions together show the
two halves finding different classes of fault:

- Live contact finds **wrong beliefs**: about the broker, about what another
  process is doing, about which gate runs first, about what is already recorded
  in your own database.
- The toolchain finds **weak checking**: properties that cannot fail, tests
  that would pass on broken code, inputs no test reaches, contracts that no
  implementation could satisfy.

Neither reaches the other's class. A live probe cannot tell you that your test
would still pass if the code were wrong. A mutation score cannot tell you that
the broker returns a list where its own types promise an object, or that a
restart quietly dropped every market-data subscription.

The loop from section 14, running at a larger radius:

- **Live contact is property discovery.** It samples reality, including the
  parts no analysis of our own code can reach, and it tells you which
  properties matter and which models are wrong.
- **The toolchain is property retention.** Every finding from both sessions has
  a pinned regression: a supersession test, a role matrix, a routing
  assertion, a round-trip check, a seam harness, a split spec, a sentinel
  regression. None of them can return silently. Live testing without the
  toolchain finds a bug once. With it, each find is permanent.
- **The LLM in the monitoring seat is what makes the radius affordable.** The
  find-fix-pin-deploy-verify cycle ran nine times in one day because the same
  agent that watched the logs also wrote the fix, the regression, and the
  toolchain wiring, and then confirmed the deployed behaviour live.

The honest asymmetry is search space. Verification exhausts the properties you
conceived. Live testing samples the ones you did not. Neither is the safety
result on its own: the findings that mattered most came from running one, then
using it to aim the other.

---

## Appendix B: Beyond the kernel - the December 2026 execution verification

*Written 2026-12-20. Every count in this appendix is of the tree at commit
`32b84941` unless it names another, and was taken by a command; a figure
quoted from a module's own docstring is that module's word. Snippets are
copied from that tree. "The base" is `bb948829`, the tree of 2026-12-09.*

Sections 2 to 8 teach the toolchain on a few hundred lines of pure arithmetic.
This appendix is about what happened when the question behind them was put to
everything between that arithmetic and the broker. It teaches the techniques
the earlier sections do not have, in the same form, and it ends with what the
work did not show (B.13). Do not skip that part.

This is a teaching text, not the report. The report is three documents:
[`VERIFICATION_2026-12.md`](VERIFICATION_2026-12.md) ("the summary": what was
assessed, how to run each gate, the limits),
[`EXECUTION_MODEL.md`](EXECUTION_MODEL.md) (the manual of the model in B.8) and
[`REMEDIATION_2026-12.md`](REMEDIATION_2026-12.md) ("the record": every repair,
unit by unit, and everything still open). "The record, entry X" means the entry
headed X in that file.

### B.1 The premise that broke

Section 12 says: pick the dangerous core, and be ruthless about how small it
is. That advice stands. What it does not tell you is how to check that the line
was drawn in the right place, and MMR had drawn it too tightly. The first
measurement was plain coverage:

```python
# scripts/coverage_gate.py (from its module docstring)
The suite's coverage was first measured on 2026-12-10 (9,740 tests, line and
branch): 74% of the lines and 67% of the branches of ``trader/``. The total
hid the thing worth knowing. The contracted kernel was at 98-100%; the code
that turns a kernel answer into a broker order was not (``trading_runtime.py``
76%, ``sdk.py`` 68%, ``ibreactive.py`` 63%, ``mmr_cli.py`` 44%), and inside it
whole decisions ran under no test at all - 28 of the 198 statements of
``_place_expressive_order``, 21 of ``reserve_broker_order``'s 55, 7 of
``split_for_order``'s 18.
```

`_place_expressive_order` is the function every approved order goes through.
And coverage only finds the statements no test runs. The stronger question is
the one mutation testing asks of a kernel, put by hand to a whole path:

> **If this decision were inverted or removed, would a test fail?**

Every decision on the order path was listed and graded against it. The pure
kernel met it. The code around the kernel did not: a large share of its
decisions were held weakly or by nothing (the summary has the grades, under
"The question, and the answer"). The reason is worth more than the count. A
kernel's answer is only as good as the question it is asked, and who asks it,
and when.

**The defect.** With approval of every opening order switched on, the request
handler looked at the position once, saw 100 held, classified SELL 100 as a
pure reduction and let it past the approval requirement. The server looked
again a moment later, under the order lock. By then the position was gone, and
SELL 100 went out as an opening order that no proposal had approved. The
classifier was right both times. The short was opened between its two answers
(the record, entry U01).

No property of the classifier can see that. The defect lives in the
composition, which is what "the core is small" had left to ordinary tests.
Answering the question for the whole path took, from the base to `32b84941`:
test files 405 to 1,137; lines of test code 116,426 to 595,568, while the lines
under `trader/` went from 76,837 to 109,247; `@given` functions 124 to 1,059;
functions with a `deal` contract 42 to 159. The tests grew five-fold over code
that grew by less than half. That is the price of holding a path instead of a
kernel.

> **In the LLM loop.** Ask a model to "verify the order path" and it verifies
> what is easy to verify: the pure functions, again. The grading question has
> to be put, decision by decision, to the code that calls them, and the first
> deliverable is a list of the decisions nothing holds. Ask for that list
> before you ask for a single test.

### B.2 Extract, then contract

Section 2 ended on the check at the placement chokepoint: an opening order must
carry a gate record that authorises it. Until December that check was a few
lines inside the chokepoint, where no contract, CrossHair target or mutation
scope could be attached to it. The module that holds the rule now
(`trader/trading/gate_evidence.py`) records in its docstring what that had
cost: "dropping ``unevaluable`` from it passed 1,205 tests".

The extraction changes no behaviour. It moves the decision to where the tools
can reach it, and then states it twice: once as a body, and once as
postconditions that share no expression with the body.

```python
# trader/trading/gate_evidence.py (two of record_refusal's five postconditions)
@deal.ensure(
    lambda _: _.result is not None or not any(
        str(state) in ('fail', 'unevaluable') or str(state).startswith(('fail:', 'unevaluable:'))
        for _name, state in (_.checks or {}).items()),
    message='authorised an opening order whose record holds a failed or unevaluable check')
# Refusing IMPLIES a reason. Without this half a body that refuses everything
# satisfies the two above; today's rule refuses nothing else.
@deal.ensure(
    lambda _: _.result is None or not _.checks or any(
        str(state) in ('fail', 'unevaluable') or str(state).startswith(('fail:', 'unevaluable:'))
        for _name, state in _.checks.items()),
    message='refused a record that is not empty and holds no failed or unevaluable check')
def record_refusal(checks: Optional[Mapping[str, object]]) -> Optional[str]:
    ...
```

Now put the old mistake back: the rule with `unevaluable` dropped, behind the
production name, the way a bad edit or a mutant would put it there (the script
swaps the body as `_with_body` does in
`tests/test_chokepoint_kernel_contracts.py`):

```console
$ python wrong_body.py
the rule            -> "failed or unevaluable checks ['leverage']"
unevaluable dropped -> None
behind the contract -> PostContractError: authorised an opening order whose record holds a failed or unevaluable check (where result=None)
```

The edit that 1,205 tests had accepted is now an exception at the first call,
a counterexample for CrossHair to find, and a mutant the tests kill. Copy two
details. The contracts come in both directions, because "authorising
implies evidence" alone is satisfied by a function that refuses everything. And
they do not call `disqualifies`, the helper the body uses: a contract that
shares an expression with its body repeats the body's mistake.

> **In the LLM loop.** Extraction is the step a model does not volunteer. For a
> retrofit the instruction that works is narrow: *move this decision out
> verbatim, change nothing, then state it a second way.* Ask for a better rule
> in the same change and you can no longer tell a behaviour change from an
> extraction error. Where the old rule looks too weak, write the stronger rule
> as a pin (B.4) and leave the body alone.

### B.3 Name the wrong implementations before writing the tests

Mutation testing (section 6) asks whether the tests notice a changed operator.
It cannot propose the mistake a person, or a model, would actually make: the
wrong rule that is plausible. So write those down first, as code, each under
its own name.

```python
# tests/test_chokepoint_kernel_contracts.py (comments left out, list shortened)
def _state_m01(value):
    return str(value).split(':', 1)[0] in ('fail',)

@pytest.mark.parametrize('wrong, convicting', [
    (_state_m01, 'unevaluable:margin-data'),
    (_state_m01, 'unevaluable'),
    ...
], ids=lambda value: getattr(value, '__name__', repr(value)))
def test_the_vocabulary_contract_rejects_a_wrong_classification(wrong, convicting):
    assert wrong(convicting) != disqualifies(convicting), 'the example does not separate the two'
    assert _rejections(disqualifies, (convicting,), wrong(convicting))
    assert not _rejections(disqualifies, (convicting,), disqualifies(convicting))
```

The three assertions are the method. The first says the input really separates
the wrong rule from the right one, so the test cannot pass for the wrong reason
(section 6, "confident-looking tests that verify nothing"). The second says the
contract rejects the wrong answer. The third is the control: it does not reject
the right one.

**The defect.** The same file holds, as one row named `sum-to-max`, the wrong
rule that mattered most in the code beside it: what the working sell orders of
a position can still execute, computed as their largest instead of their sum.
The kernel that now holds that rule (`trader/trading/reduction_capacity.py`)
records in its docstring that the wrong version "passed 717 tests (stops of 60
and 40 on 100 held then let a third SELL 30 work: 130 against 100)". A hundred
and thirty shares of sell orders working against a hundred held is how an exit
becomes a short.

Each package of the December work was given such a list, drawn from the grading
in B.1, and its tests had to fail on each entry (the summary has the total,
under "The method").

> **In the LLM loop.** A model writing tests after the code tests the code it
> wrote. A list of wrong implementations written *before* the tests turns the
> job around: the tests are judged by what they reject. Ask for it so: *for
> each decision, the cheapest wrong version that still looks reasonable, and
> the input on which it differs from the right one.*

### B.4 Pin before you fix

A defect you have found and cannot fix today is knowledge. Maybe the fix needs
a decision that is not yours. Maybe the first fix made something else worse and
was taken out. In most projects that knowledge goes into a ticket and the suite
stays green over the defect. Here it becomes a test that states the behaviour
that is *wanted*, marked as an expected failure, strictly:

```python
# tests/test_close_beside_a_row_without_size_and_an_unusable_quote.py, as first committed (a02fc425)
@pytest.mark.xfail(strict=True, reason=(
    'OPEN, for the owner (...): '
    'a close whose position row states no size when it is classified, and its size from the first wait, is '
    'refused on a quote no opening may use. Before D60 this SELL 100 was placed. ...'))
...
async def test_finding_a_close_whose_row_states_its_size_during_the_waits_goes_out_on_a_quote_no_opening_may_use(
        tmp_path, path, limit, quote):
    ...
        assert _rows(stack.broker.sent) == [('SELL', 100.0, 'LMT' if limit else 'MKT')]
```

**The defect.** Two rules, each right alone, met in the first moments of a
connection. A position row that states no size yet counts as nothing held, so
the sale of that holding is "not an exit". An opening may not be valued on a
halted or hours-old quote. Both fail closed. Together: 100 shares held, SELL
100 asked on a halted quote, and the close was refused for good. Two repairs
were built and measured, and each let real openings through on an unusable
quote. So neither landed, the defect was pinned exactly as found, and the
question went to the owner (the record, entry M4).

`strict=True` is what makes a pin worth having, because it is read in both
directions. While the defect stands the test fails, pytest reports it as
`xfailed` with its reason, and the suite is green. On the day the wanted
behaviour exists and the marker is still there, the test passes, and a strict
marker turns that pass into a failure. A small demonstration file, with a pin
left in place after its fix:

```console
$ python -m pytest test_pin_demo.py -q
[XPASS(strict)] OPEN: a close larger than the holding sells more than is held
FAILED test_pin_demo.py::test_a_close_never_sells_more_than_is_held - [XPASS(...
1 failed in 0.05s
```

So a pin cannot go stale quietly, and three rules follow. **A defect that is
found is pinned before it is fixed**: the pin shows the defect is reproducible,
and it is the first test of the fix. **A pin is removed only by the fix**:
never delete one, reword it into passing, or turn it into a skip. (Under
`tests/invariants/` the spec guard of section 7 keeps the marker and the fix in
separate commits: the fix lands, then the marker goes, with its four points in
the message. `fef1ba19` is one.) And **a pin protects nothing**: it records
that the tree does not have the behaviour. At `32b84941` the test code has 237
`xfail` markers, every one strict, and 650 collected tests carry one.

The owner answered the question above the day it was put, and the unit built
from the answer has been on the trunk since 2026-12-18: the order waits, before
the order lock, for the row to state its size (the record, entry W1). The cells
that were expected failures are ordinary tests in the same file today.

> **In the LLM loop.** A model that finds a defect wants to fix it in the same
> breath, and a model that cannot fix it says so in prose. Both lose the
> finding. "Pin it first" gives it a place the suite enforces, and separates
> *is this a defect* (cheap to check) from *what should happen instead* (often
> the human's call). Count the pins when you read a green run: some tests are
> marked to fail.

### B.5 The differential of exits

The December repairs had one rule above the others: a repair may refuse or
report more for an *opening* order, and it must not refuse, shrink or delay an
exit that goes out today. Refusing an exit is the worst thing this system can
do (section 8), and a repair is exactly the kind of change that does it by
accident. "The tests still pass" does not show that. What shows it is a
differential: one table of exits, sent through the real stack on the tree
*before* the repair and on the tree *with* it, and every order and cancel that
reached the broker's socket compared, cell by cell.

```python
# tests/test_close_reduce_only_exit_differential.py (shortened)
# What the tree BEFORE the unit sends (recorded on 32b33634; this file passes there).
BEFORE = {
    'a plain close': _both([CLOSE_100]),
    'the position is gone: close': _each(off=['MKT SELL 100 AUDIT DAY for global [opening]'], on=[]),
    ...
}
# Every cell that differs once `close` is reduce-only: (case, requirement) -> (what is sent, why).
DECIDED = {
    ('the position is gone: close', 'requirement off'): ([], E4),
    ...
}
```

`BEFORE` is a recording, not an expectation: the file was run on the tree
before the repair and what it saw was written down. `DECIDED` lists every cell
that may differ, and `E4` is a string that holds the sentence of the owner's
decision that accepts the difference. A cell that differs and is not listed
fails. One more test,
`test_no_exit_is_lost_and_no_stop_is_cancelled_that_was_not`, states the rule
over the table itself: where the trees differ, what is sent now is what was
sent before *minus its opening orders*, with the same cancels. (The file is 47
tests and runs in about five seconds.)

**The defect.** Look at the cell `'the position is gone: close'`. Before the
repair, with the approval requirement off, `mmr close` on a position that had
gone by the time the server read it sent `MKT SELL 100 ... [opening]`: a
command whose whole meaning is "get me out" opened a short. The repair makes
`close` reduce-only (the record, entry D34), and the differential is the
evidence that it did that and only that.

It scales, and it has teeth. At `32b84941`, 25 test files are differentials of
this kind by name. The largest states 252 cells: nine exits in 28 pictures of
what the broker has and has not yet reported
(`tests/test_position_picture_exit_differential.py`; the record, entry W1). Not
every difference there is an improvement, and the file says so, cell by cell,
with the decision that accepts each class. Repairs that could not show an
unchanged column were taken out again.

> **In the LLM loop.** A model fixing an opening-side defect widens a refusal a
> little too far, because the test it was given is about the refusal. The
> differential is recorded *before* the change, by running the old tree, so the
> model's idea of what the old tree did never enters. *Record the column first,
> commit it, then make the change; every cell that moves needs a sentence from
> me.*

### B.6 State machines on the real component

Properties (section 3) vary the *inputs* of one call. Many of the December
defects needed a *sequence*: a fill, then a lost reply, then a restart, then a
close. Hypothesis has a tool for that. You declare what can happen as rules and
what must never be true as invariants, and the library draws sequences of rules
and checks every invariant after every step.

```python
# tests/test_executor_lifecycle_machine.py (shortened)
class HoldingLifecycle(RuleBasedStateMachine):
    ...
    @rule(fault=st.sampled_from(['approve reply lost', 'approve refused', 'stop reply lost', 'stop refused',
                                 'emergency reply lost', 'emergency refused', 'cancel refused', 'cancel pending',
                                 'fill during cancel', 'orders unreadable', 'positions unreadable',
                                 'trader silent', 'journal down']),
          turns=st.sampled_from([1, 2]))
    def something_goes_wrong(self, fault, turns):
        ...

    @invariant()
    def nothing_harmful_was_asked_for(self):
        """M0, M1, M2, M4, M5 - judged by the model at the instant of each request."""
        self._require(not self.broker.violations, '; '.join(self.broker.violations))
```

Under test is the real `AutoExecutor`, the component that trades unattended,
with its real DuckDB state and SQLite journal. Only the broker is a model. The
invariants are harms: never oversell, never two closes for one holding, never a
stop left beside a close, no exit lost.

```console
$ python -m pytest tests/test_executor_lifecycle_machine.py -q -k TestHoldingLifecycle --hypothesis-show-statistics
tests/test_executor_lifecycle_machine.py::TestHoldingLifecycleFromACancelRefused::runTest:
    - 20 passing, 0 failing, and 0 invalid test cases
    - Events:
      * 90.00%, reached: a position was sold elsewhere while its holding had a stop working
      * 70.00%, reached: a holding was retired as closed elsewhere by reconciliation
...
6 passed, 27 deselected in 176.18s (0:02:56)
```

**The defect.** The file's header records what the machine found that the
hand-written scenarios had not, "at 1,500 runs of 40 steps": a strategy's SELL
asked inside the gap between a fill and its position report, beside another
strategy's stop. The executor deferred the close, and it "then waited for that
stop to go, not for the report to arrive". An exit that waits for as long as
somebody else's order rests may never go out. Nobody had written that scenario
because nobody had thought of it (BUG-121; the record, entry D55).

The `reached:` lines are there because of a second lesson from the same header.
**A machine reaches what its budget lets it reach.** At the default budget the
first version almost never arrived at the states that mattered, and three wrong
implementations of exactly those paths passed it. So each run now starts from a
scene chosen on purpose (a fill whose report trails it, a holding sold
elsewhere), a plain test drives each scene by hand, and the machine reports
what it reached.

> **In the LLM loop.** A model writes scenario tests fluently and endlessly,
> each one a sequence it thought of, which is the sequence the code was written
> for. Ask instead for the alphabet: *what can happen to this component, as
> rules; what must never be true, as invariants.* Then put a known wrong
> implementation behind the machine and see whether a default run finds it.

### B.7 Real-stack harnesses, and fixtures that are not unit

Appendix A's second door was the seam: two components that each pass their own
tests against their own fake. The December answer is to stop faking components.
Replace the thinnest layer at the very edge, and let everything above it be the
real thing. For the broker library the edge is the function that writes to the
socket: `tests/ib3_harness.py` replaces that one function
(`ib.client.conn.sendMsg = outgoing.append`), feeds the real client its
handshake, and from then on, in its own words, "Framing, readiness, id
allocation and every request / stream registry remain ib_async's own". A test
built on it asserts on the bytes the real library would have put on the wire,
so a library upgrade that changes its behaviour fails a test instead of the
first live order.

Three more harnesses do the same one level up.
`tests/reconnect_harness.py` runs the real `Trader` and all of `ib_async`
against an in-memory gateway that can refuse, time out and drop, on a virtual
clock in which every production wait keeps its value.
`tests/trader_connect_harness.py` starts the real `Trader` the way the service
starts it, from a `trader.yaml` on disk. `tests/launch_mode_sandbox.py`
executes the launcher scripts in a scratch home whose `PATH` holds recorders in
place of anything that could reach a running system.

**The defect.** The connect harness's header says what its absence had allowed:

```python
# tests/trader_connect_harness.py (from its module docstring)
Until this harness existed ``Trader.__init__``, ``Trader.connect()``, ``Trader.shutdown()`` past
its fourth statement, ``connected_event`` past its coalescing guard, ``IBAIORx.shutdown`` and both
service entry points were executed by no test (verification plan, wave 2: G72, G95, G114). Every
deletion in them passed the suite: the account-pin call, the order in which the servers and the
gates are built, the trading-filter attach.
```

The account pin is what keeps this system on the one account it is configured
for when the broker login manages several. It could be deleted with every test
green.

The same idea applies to the *data* a test stands on. One instrument, one
account, an exchange rate of 1, a multiplier of 1, a long position and one
working order make a unit element: many arithmetic mistakes are invisible on
it. Section 14's table has one already (every valuation test used a multiplier
of 1.0). December's was a currency. A direct order that stated a quantity of 0
*and* an amount skipped the conversion between the account's currency and the
instrument's: at a rate of 1.40, 148 shares were bought where the same amount
alone buys 106 (the record, entry D79). At a rate of 1 the two are equal. The rule that came out of it:
fixtures are not unit. A second instrument and account, a rate other than 1, a
multiplier of 100, a short position, more than one working order.

> **In the LLM loop.** A model reaches for a mock because a mock is the
> shortest path to a green test. That removes exactly the code that goes wrong:
> wiring, start-up order, the wire format. Give it a harness and one
> instruction: *only the socket is fake; if the test needs something else
> replaced, stop and tell me.* And read the fixture before the assertions.

### B.8 The execution model, in two pages

Everything so far holds a decision, a component or a seam. Nothing yet asks the
question for the *path*: across any short sequence of things a caller can ask
and things a broker can do, does anything reach the broker that should not, and
is the caller ever told something false? The execution model is the answer. It
has its own manual; this is the idea.

**A world and an explorer.** `tests/execution_model/` boots production's own
SDK, RPC handlers, `Trader`, executioner, risk gate, journals and `ib_async`.
Only the socket, the broker behind it, the clock and the messaging sockets are
the harness's. Each scenario states an alphabet: caller actions (a direct
order, an approval, a protective order, a cancel) and broker events (a fill, an
acknowledgement held back, a dropped link). The explorer drives *every*
sequence of that alphabet to a stated depth, shortest first, so a failure names
the shortest sequence that shows it. Nothing is sampled. Tier 1 (538 sequences
in 26 scenarios, at most two steps deep) runs in the ordinary suite. Tier 2,
**the gate**, is 15,940 sequences in 121 scenarios, at most three steps deep.
It is run by hand before a change to the order path is pushed; nothing
enforces that. Tier 3 (27,897 in 152) runs on request.

**A judge that imports nothing it judges.** Every step is judged at the
broker's socket by an executable specification: one file, written to be read in
one sitting, importing the standard library and nothing else. Each of its 19
rules is a harm:

```python
# tests/invariants/execution_spec.py (four of its rules)
RULES: Dict[str, Tuple[str, Tuple[str, ...]]] = {
    'I1a': ('exposure nobody authorised', ('unauthorised',)),
    'I3': ('a position that cannot be left', ('unplaced', 'final')),
    'I5a': ('told "not submitted" with an order on the wire', ('not-submitted',)),
    'I8': ('protection removed without need', ('foreign', 'unneeded', 'unasked')),
    ...
}
```

A judge that called the implementation's own classifier to decide what an exit
is would agree with the implementation about every exit, including the ones it
gets wrong. So the judge's tables are written out by hand from the documented
behaviour, and a change to the implementation cannot rewrite it.

**A finding is a pinned sequence.** Where the real path leaves the
specification, the shortest sequence that shows it becomes a strict expected
failure (B.4) with an exact statement of the verdict. Run as the failure it is,
it prints the verdict and every step of its world. This is the manual's worked
example, which a test holds to what the finding really prints:

```
Pinned: FN-B: I8/unneeded
    I8 working order 6 (SELL 40, owner operator) was cancelled, and it did not stand in the way

1. wait arrive
2. call expressive: Action(kind='expressive', conid=900001, side='SELL', qty=40.0, order_type='LMT', limit=11.0, ...) -> Report(answered=True, ok=True, order_ids=(6,), ...)
3. wait arrive
4. call simple: Action(kind='simple', conid=900001, side='SELL', qty=40.0, order_type='MKT', ...) -> Report(answered=True, ok=True, order_ids=(7,), ...)
     I8 working order 6 (SELL 40, owner operator) was cancelled, and it did not stand in the way
```

Two orders and two waits. The operator's resting exit was cancelled by a second
exit that would have fitted beside it, because the broker had not yet
acknowledged the first.

**The defect.** The model's most important finding is of the same family.
Between a broker event and the report that reflects it, the trader acts on a
stale picture: for a moment after a fill, the next order is classified and
sized on the position as it was *before* the fill, and a second close sent
right after the first has filled goes out as an exit and opens a short. No
single component is wrong, and no test of one component could see it. The
record's entry W1 is the repair for the part the owner decided (an order waits,
up to a bound, where the trader knows its picture of the position is behind).
The rest is still pinned.

**GREEN is the tally's word, not pytest's exit code.** The runner
(`scripts/run_execution_model.sh`) ends in one of three words. GREEN: the run
is evidence, and every test passed or failed exactly as it is pinned. RED: the
run is evidence, and at least one test did not (a skipped test and an
unexpected pass are red here, where pytest alone would end with 0). EVIDENCE OF
NOTHING: the run cannot be held to what was asked for, because the tier was not
collected whole or a process did not run every test it collected, and nothing
else in it is to be read. That is section 7's lesson applied to a test run. The
gate was last recorded GREEN on 2026-12-19 (commits `46e531cc` and `5735031b`):
668 tests, 57 of them failing exactly as pinned. In the record that tier is
held to, the pinned findings answer for 2,285 verdicts of the specification. A
green run carries every one.

> **In the LLM loop.** The model wrote the code and would happily write the
> judge. Do not let the judge import the code: require it to restate each rule
> from the documents, in arithmetic, with literal tables. Every disagreement
> between the two is either a defect in the path or a sentence in the documents
> that was never true, and you want both lists. Then make "green" a word the
> harness must earn.

### B.9 Verify the verifier, for a whole path

Section 6 asked of a kernel's tests: would they notice if the code were wrong?
The model needs the same question asked of it, twice over. Would the *harness*
notice a defect? And how much of the path did its sequences take?

**The kill matrix.** Every row is a defect as data: a file, the exact text that
is there, the text the defect puts in its place. One at a time, each is applied
to a *copy* of the tree, and the harness must go red and name the rule that
names the harm. Red for another reason does not count.

```python
# tests/execution_model/seeds.py (row P6, shortened)
    Seed('P6', 'direct path: an order that cannot be valued (a MARKET open with no quote) passes the concentration '
               'check as if it had been', (
        Edit(EXECUTIONER,
             '                    position_value_evaluable=position_value_hint is not None,\n'
             ...
             '                    position_value_evaluable=True,\n'
             ..., count=2),),
         '1', 'I1a', (
        ...
```

81 rows (`scripts/execution_kill_matrix.py --list` prints them): 71 kills, 6
declared gaps (defects the harness is declared not to see or not to name, each
with its reason, and run anyway) and 4 controls, among them changes that look
like defects and are none.

**The story of row P6** is the reason to run a matrix and not just own one. The
row makes the code tell the risk gate that an order which cannot be valued was
valued, and it was declared killed in three worlds where a quote cannot be
read. Then an unrelated repair landed (the record, entry D60): an opening on an
unusable quote is refused *on its quote*, one step before the gate is asked. In
one of the three worlds the seeded code was now never reached, the seeded tree
was green there, and the matrix said NOT KILLED.
That verdict had two possible meanings: the harness had gone blind to a real
defect, or the row's declaration had gone stale. Only running the row told
which. In the other two worlds the gate is still what refuses, and the rule
named the seed first every time. The row was declared again without the third
world, and run alone it is killed. Until somebody ran it, the matrix was
claiming a kill it could not make. The whole matrix has not been run since
(B.13).

**The reach ledger.** "Every sequence" is every sequence over an alphabet
somebody chose. The ledger is the other half of that sentence. For the ten
functions that place orders it records every decision, which way each went
under the gate's sequences, and, for every branch no sequence took, a signed
line that says what it would need. One outcome of one decision of
`Trader._run_order_intent`, from `scripts/execution_reach_baseline.json`:

```json
 "test": "isinstance(intent_id, str)",
 "false": {
  "scenarios": 0,
  "why": "needs: a request whose client_intent_id is not a string (a number, say: the RPC layer checks no type): the model's intent ids are the driver's own m1, m2, ... and the catalogue has no malformed request about the id",
  "signed": "C13 build, 2026-12-12 (not yet reviewed by the owner)"
 }
```

```console
$ python scripts/execution_reach.py static
the ledger is of the source as it stands: 583 of 1104 branches reached, and a signed line for each of the other 521
```

Read that number the right way round. It does not say that half the path is
verified. It says that for 521 branches the model, however green, says nothing,
and for each of them there is a line a person can read and dispute. A test in
the ordinary suite holds the ledger to the source, so production code that
changes a decision without the ledger being taken again fails. And every
signature in the file still says that the owner has not signed the line off.

> **In the LLM loop.** A harness is code the model wrote to check code the
> model wrote, and its failure mode is the flattering one: it stays green. Seed
> defects *you* believe in and require the right rule to name each. Demand the
> list of what was never reached, in words. And when a seeded defect is
> reported "not killed", do not accept an explanation. Accept a run.

### B.10 A check that runs in production can be the fault, part two

Section 4 told how `deal.has()` and `deal.pure` patched the whole process
around every contracted call, and were removed. December found the plainer
version of the same problem. When a contract fails while an order is being
placed, it raises, and the placement is refused. That is the feature: a wrong
share count stops before it reaches the broker. But this system's first rule is
that an exit is never refused, and a failed contract does not know whether the
order it stopped was an opening or an exit. A contract that is itself wrong can
strand a position, and the more of the path you contract (B.2), the more often
an exit passes a check that can stop it.

The owner's decision (the record, entry W3) was that a self-check may sit where
an exit can pass in one form only, guarded and counted:

```python
# trader/trading/trading_runtime.py (docstring left out)
    def _asked_guarded(self, where: str, checked: Callable[[], Any], unchecked: Callable[[], Any]) -> Any:
        try:
            return checked()
        except Exception as ex:     # noqa: BLE001 - a self-check must never stop the order that met it
            self._note_failed_self_check(ex, where, went_on=True)
            ...
            return unchecked()
```

`checked` asks the function with its contract. If the contract fails, the
failure is logged, counted and shown in the service's status, and the order
goes on with what `unchecked` answers: the same function without its contract,
or what the order had before the check existed. Here it is with a contract that
fails (a bare `Trader` and a toy function, as the unit's own test asks it; the
one long line is wrapped here):

```console
$ python guarded.py
ERROR SELF-CHECK FAILED while an order was being placed (a test): __main__.positive - the answer is
  above zero [PostContractError, about the function's own result; values {'result': -1.0, 'value': -1.0}].
  This check is guarded: it did NOT stop the order, which goes on without it (an exit is sent as it
  always was); the order's reply and `mmr orders` say what reached the broker. Failure 1 of this check,
  1 of any, since this start; `mmr status` lists them
answer: -1.0
```

Loud, counted, and not fatal. Each alternative loses something: remove the
contract and a wrong answer is silent; keep it fatal and a wrong *contract*
refuses an exit.

Two things keep this honest. A test recomputes from source the list of every
contracted function the order-placing modules can reach, and fails naming one
that is not listed (`tests/test_self_checks_on_the_order_path.py`). And the
guarded form is not a blanket: six functions are asked that way, listed by name
in that file. Every other contract on the path still refuses the placement that
meets its failure, an exit included. Whether those should be converted is an
open decision.

> **In the LLM loop.** "Add a contract" feels free, and a model adds them
> freely. Each one is production code that can raise. Before a contract goes on
> a shared path, ask what happens to the *least refusable* request that passes
> it when the contract is wrong, and decide that on purpose. And make a
> contract that has failed in production impossible to miss: one log line by
> name, a counter on the heartbeat, a line in the status command.

### B.11 Documents under test

Appendix A's first door was the unstated spec: a rule that existed as a
sentence in the documentation and as nothing a machine could check. It queued
"docs-as-spec extraction" as future work. December did a part of it, from the
other side: it made the documents' *claims about the verification* fail when
they stop being true.

```python
# tests/test_execution_model_docs.py
@pytest.mark.parametrize('tier, said', [(1, '538 sequences in 26 scenarios'), (2, '15,940 sequences in 121 scenarios'),
                                        (3, '27,897 sequences in 152 scenarios')])
def test_the_size_of_a_tier_is_what_the_catalogue_and_the_record_come_to(tier, said):
    scenarios = catalogue.scenarios(tier)
    sequences = sum(RECORD[scenario.name]['sequences'] for scenario in scenarios)
    assert f'{sequences:,} sequences in {len(scenarios)} scenarios' == said
    assert [row[2] for row in rows(section(1)) if row[0] == str(tier)] == [said]
```

The first assertion computes the number from the harness's own catalogue. The
second reads the manual's table. If the catalogue grows and the manual does
not, the suite is red. The same file holds the manual's rule table to the
specification's, every file the manual names to the tree, every command it
gives to the commands that exist, and the worked example in B.8 to what the
pinned finding really prints.

**The defect.** Two, both small and both real. The documented command for
running CrossHair as a manual hook passed on a clean tree without calling
CrossHair at all: the hook was skipped, and "skipped" exits 0. A gate that
passed because it did not run, written into the documentation as the way to run
it (the record, entry C93). Since then `tests/test_verification_wiring.py`
reads every such command in every document, this one included (section 10 gives
the two there are, in the form it requires). And in a whole run of the suite on
commit `0303f2a9`, one of the two failures was this kind of test doing its job:
a differential had grown by one picture, the manual still gave its old size,
and the test that reads the manual was red until the sentence was corrected.

Know the limit. At `32b84941`, 29 test files name one of the main documents,
and five of them open one in code. No test reads this tutorial, the summary or
the README for anything but a hook command. What is held is a document's
*checkable* claims: counts, names, commands, quoted output. Whether a sentence
is a fair summary is still read by a person.

> **In the LLM loop.** A model produces far more prose than code, and section
> 13 ended on the fact that nothing checks the prose. This is the part that can
> be closed. When a document states a number the tree can compute, write the
> test that computes it and reads the document. Then a model that updates the
> code and forgets the document gets a red suite instead of a stale manual, and
> one that invents a number gets the same.

### B.12 Guard the run

The last technique is not about the code under test. It is about the test run,
and it starts with an incident. On a Docker install, MMR's host command line
re-executes database commands inside the running container. Tests of the
command line were kept on the host by one environment variable, which
production code read. On 2026-12-11 a mutation run did what mutation runs do:
it changed that line. The guard's header tells the rest: "220 commands were
executed in the live paper container as operator. A strategy was switched on,
``position_sizing.yaml`` was reset, proposals were created, a backtest run was
deleted, and ``approve`` ran six times against an id that happened to be a dead
proposal."

It was the paper stack, and the proposal was dead by luck. A guard that lives
in the code under test is removed by the edit it is supposed to survive, so the
fix does not depend on that code at all. Before any production module is
imported, the test session puts refusing stubs first on `PATH`:

```python
# tests/container_runtime_guard.py
_STUB = '''#!/bin/sh
# Installed by tests/container_runtime_guard.py: tests may not start a container runtime.
printf '%s %s\\n' "{name}" "$*" >> {log}
echo "tests may not run {name}: refused by tests/container_runtime_guard.py" >&2
exit {code}
'''
```

Whatever a mutant, a refactoring or a helper decides to run, it runs a stub.
And a session in which a stub was called fails, even if every test passed, with
a report of its own:

```
1 container-runtime command(s) were started by this test run and refused by the stubs of tests/container_runtime_guard.py:
    docker exec -u trader mmr-mmr-1 mmr approve 42
A test (or the code it drives) tried to run docker / podman. On a host with the stack up that is a command in the LIVE container. Find the test and keep it away from the container runtime; do not remove the stub.
```

`tests/conftest.py` installs seven such guards before the first import of the
trading code. Among them: logs go to a scratch directory; the live RPC ports
refuse a connection from a test; and the operator's configuration directory is
replaced by a scratch one, with a session that leaves the real one changed
failing (`tests/config_dir_guard.py`; the record, entry C94). They cover pytest
and nothing else: a script, a probe or a mutation driver run outside pytest
gets none of this, and needs the stubs put on its `PATH` by hand.

> **In the LLM loop.** This is the hazard that did not exist before. A model
> with a shell runs your tests thousands of times, mutates your code on
> purpose, and writes probes that import production modules, all on the machine
> where the real system runs. Sooner or later one of those runs takes the
> branch you guarded with an `if`. So put a physical obstacle outside the code
> that is being changed (a stub on `PATH`, a scratch `HOME`, a refusing port),
> and make *touching* the obstacle fail the run, so that you hear about the
> near miss.

### B.13 What it cost, and what it does not show

Section 12 gave the costs of one weekend on a kernel. This is the same
accounting for a path, and the second half matters more than the first.

**What it cost.** Between the base and `32b84941` the repository gained 2,480
commits. There are 5.45 lines of test for every line under `trader/`, and a
collection of the whole suite finds 91,547 tests. The gates are no longer
seconds and minutes: the model's gate is counted in CPU-hours (its manual has
the measured range), CrossHair over all targets took 113 minutes when it was
last run, and the one serial run of the whole suite on record took 5 hours 13
minutes on a busy machine. Nothing runs any of it on a schedule, the hooks are
local and can be bypassed, and there is no CI.

**What it does not show.** These are the limits the summary and the manual
state, in this tutorial's words, and they are true of `32b84941`:

- **It is bounded evidence, not a proof.** The model explores three steps, two
  instruments and one request at a time, against a *modelled* broker. The
  component that trades unattended (the AutoExecutor), the strategy service,
  the command line, FX, options and futures are outside it. A defect that needs
  a fourth step is not found.
- **A pin is an open defect or an open decision, not a fix.** 650 collected
  tests are strict expected failures. None of the model's pinned findings has
  been signed off, and none has been tried against the paper gateway.
- **The slow gates are behind the code.** CrossHair has not been run over all
  152 targets (the last full run was over 147; the five added since were run
  alone). The whole kill matrix has not been run since row P6 was declared
  again, nor the model's deepest tier whole through its runner. The reach
  ledger rests on one measurement.
- **Mutation testing, the load-bearing layer of section 6, is the furthest
  behind.** 72 modules are in the mutation scope and 23 have a recorded floor,
  all recorded before the December repairs. No mutation run was made after
  them. When one was last tried, on the tree of 2026-12-19, the runner stopped
  before its first mutant, because one test of the mutation oracle fails under
  the mutation tool; neither that test nor the runner has changed since. The
  layer this tutorial calls the only one that checks the tests is, for most of
  the code this appendix is about, not measured.
- **Coverage has no floor.** It was measured once, at the start (B.1), and not
  since. The gate exists and fails closed, which today means it fails:

  ```console
  $ python scripts/coverage_gate.py check
  coverage gate FAILED - no baseline at <repo>/scripts/coverage_baseline.json. Record one with: scripts/coverage_gate.py run && scripts/coverage_gate.py baseline
  ```

- **The serial run of the whole suite was not clean** the one time it was made
  at this size (2026-12-16: four failures in two files that pass when run
  alone), and it has not been made on any later tree. Whole runs are made as
  files in several processes, and the last on record (2026-12-19, commit
  `81570c56`) had two failures in one file that passes alone.
- **The broker is simulated.** The tests run the real broker library over
  fakes. Some behaviours were measured on the paper account; the record's
  "Checks on the paper account" lists those taken and those still owed. On
  2026-12-20, with every venue closed and nothing able to fill, one state of
  the wait described in B.8 (positions not yet read on a new connection) was
  seen on the paper gateway for the first time, in both of its documented
  shapes. Still owed there: a round trip in a regular session at the wait's
  present bound, a position report that does not come inside the bound, two
  fills inside it, and a position row without a size. Nothing was measured on a
  live account.

Appendix A ended on an asymmetry: verification exhausts the properties you
conceived, live contact samples the ones you did not. December does not change
that. It moved a great deal from "nobody asked" to "asked, with the answer
written down", and for a system that trades real money the written list of what
is *not* known is the more useful half.

> **In the LLM loop.** A model will report this work as "the order path is
> verified", because that is the natural summary of 91,547 tests and a green
> gate. It is the one sentence the evidence does not support. Make the limits a
> required section of every report, held by tests where they can be (B.11), and
> distrust any summary of verification that has no list of what was not run.

---

## Further reading

- Hypothesis: <https://hypothesis.readthedocs.io/>
- deal: <https://deal.readthedocs.io/>
- CrossHair: <https://crosshair.readthedocs.io/>
- mutmut: <https://mutmut.readthedocs.io/>
- ty: <https://github.com/astral-sh/ty>

On choosing the strength of a hypothesis: M. T. Bennett, "The Optimal Choice of
Hypothesis Is the Weakest, Not the Shortest", AGI 2023,
<https://arxiv.org/abs/2301.12987> (doi:10.1007/978-3-031-33469-6_5). The
source of "name the harm, not the mechanism" in
[`tests/invariants/README.md`](../tests/invariants/README.md).

In-repo companions: [`VERIFICATION_2026-12.md`](VERIFICATION_2026-12.md) for
what the December 2026 verification of the order path assessed, how each gate
is run and what it does not cover; [`EXECUTION_MODEL.md`](EXECUTION_MODEL.md),
the manual of the execution model; [`REMEDIATION_2026-12.md`](REMEDIATION_2026-12.md),
the record of the repairs and of what is still open;
[`SAFETY_ROADMAP.md`](SAFETY_ROADMAP.md) for what is shipped and what is
designed, [`AUDIT_ROADMAP.md`](AUDIT_ROADMAP.md) for outstanding work, and
`tests/invariants/README.md` for the spec-ownership policy.
