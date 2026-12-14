# Remediation of the December 2026 execution verification

Between 2026-12-10 and 2026-12-15 the trade-execution code was verified
([`docs/VERIFICATION_2026-12.md`](VERIFICATION_2026-12.md) says what was assessed, how, and what is still not
covered). The verification registered 455 numbered defects (BUG-01 to BUG-455). This is the record of the repairs
that are merged: one entry per fix unit, describing the tree at commit `829fd8d9` (the integration branch
`reconcile/trial`, called "the trunk" below). Five units merged last have short entries of their own near the end,
and the run of the suite on that tree had one failing test, repaired in the test by the next commit; see "Merged last". Commits made on the trunk after that tree are under "On the trunk after this record's tree": where one of them changes a sentence of an entry, the entry says so. The operator's summary of the same changes is the section "Behaviours
changed 2026-12-13 to 2026-12-15" of `CLAUDE.md`; where the two differ in detail, this record is the fuller one.

It is not a record of every defect. Most of the 455 are not repaired: a defect that is only pinned (a strict expected
failure states the behaviour that is wanted) is listed here only where a merged unit touched it.

## How to read an entry

Every unit was built on one tree ("the base", or "before") and compared with it. An entry has up to eight parts:

- **Defects** - the register numbers the unit repairs, and the owner's decision it builds, if any. "Decision N" is
  row N of the owner's decisions of 2026-12-13 (77 answers; the log is kept by the owner outside the repository).
  Test markers written before that log use the older keys of the question list the decisions answer (N1, N2, 13a,
  22c, ...); an entry gives both where they differ. "Open owner question N" is a question of the second list
  (numbers above 77), which has no answers yet. "The brief" is the written statement of what a unit was to build.
- **What was wrong** - the defect, with the measured case where there is one.
- **What the system does now** - what the trunk does, with the function or message that does it.
- **Newly refused or reported** - every request that was accepted and is now refused, and every new log line or reply.
- **Exits and protective orders** - the comparison of the unit's tree with its base for orders that reduce a position
  and for protective orders. The rule of the whole remediation is that a repair may refuse or report more for an
  opening order and must not refuse, shrink or delay an exit that goes out today. Where a cell differs, the entry says
  so and quotes the sentence of the owner's decision that accepts it, or says that none does.
- **Not built / handed back** - the part of the unit's plan that is NOT on the trunk, and the questions it leaves with
  the owner. Nothing in such a line may be read as done.
- **Tests** - the files that hold the behaviour.
- **Checks owed on the paper account** - what could not be shown on a simulated broker.

A unit whose repair was built and taken out again, because it refused or delayed an exit or because the owner's answer
did not cover what it changed, has a short entry headed "tests only": what remains on the trunk is the tests of
today's behaviour and the strict expected failures.

Five things are at the end of the document: the five units merged last, the units on the trunk after this record's
tree, [Not merged](#not-merged) (units and parts
of units that are not on the trunk), [Open questions for the owner](#open-questions-for-the-owner) (every "Not built / handed back" line, one line
each, grouped by area), and under the same heading the checks that are owed before the trunk is deployed.

"Strict xfail" and "strict expected failure" are the same thing: a test marked `xfail(strict=True)`, which fails the
suite on the day the behaviour it asks for exists and its marker has not been removed.

## Stage A of the first fix plan (U01 to U33), with U11, U05 and the narrowing of the exception arm

Every statement below was read against the trunk (`reconcile/trial` at `829fd8d9`). Decision numbers are those of the
owner's log of 2026-12-13; the older key of a decision (N1, 22c, ...) is given in brackets where the test markers
still use it. "Before" is the tree the unit was built on.

### U01 - The proposal gate withholds opening authority from every direct order

**Defects.** BUG-03 (with `require_proposal_approval` on), BUG-02 (the gate bypass), BUG-59. No owner decision is
built here; the requirement-off half of BUG-03 became decision 25 (`mmr close` may only reduce), unit D34.

**What was wrong.** The RPC gate read the position once and forwarded `allow_open=True` for "a pure reduction, as seen
here"; the server reads it again under the order lock, after the journal claim and a quote wait. Gate +100, server 0,
`SELL 100`: SELL 100 went out as an opening order with no approved proposal. A quantity of `0` / `''` sent with an
amount passed the pre-check unsized: flat, BUY amount 1015 quantity 0 bought 101 shares. BUG-59: a proposal
verification that raised after the match left the opening authorised (flat BUY 7 was placed), and the reduction half
of a crossing order was placed under the default `allow_open=True`.

**What the system does now.**
- With the requirement on, `TraderServiceApi.place_order_simple` sets `allow_open=False` before its pre-check, which
  is an early refusal only. The server places what reduces the position it reads under the lock and nothing else.
- A proposal verification that raises sets `allow_open=False`; `Trader._place_flip_split` places the reduction half
  under its caller's `allow_open`.
- A deferred direct close re-sent under its own intent id after the position moved is the same intent (the
  fingerprint hashes `allow_open`, which followed the gate's read: it was "intent ID reused").

**Newly refused or reported.** Requirement on: a direct order no share of which reduces the position at the server's
read - `Opening exposure requires an approved proposal (this request carries no authority to open): no share of this
order reduces the position held now` (nothing sent or cancelled); a position that shrank - the reduction placed, the
rest refused (`PARTIAL`); the opening shares of a zero quantity sent with an amount; `Opening authorization refused:
approved proposal could not be verified: ...`.

**Exits and protective orders.** 499 requests on both trees: 449 of 451 exit-stamped orders identical. The two not
sent: the STP child of an opening that is no longer placed, and a constructed fault (the position read raises once at
the server's read; "unreadable = the whole quantity is opening") - a caveat no numbered decision accepts. By reading,
not measured: the same path refuses a direct close while a new connection is still receiving its positions.

**Not built / handed back.** A zero quantity with an amount, requirement off: decision 6 (22c), still pinned. The
direct-path twin of BUG-59b (the executioner's own look): unit C15 built the executioner's half (`allow_open` on
`TradeExecutioner.place_order`); the hand-over from `Trader._place_order_simple` is not built and the strict xfail
`_TWIN_OF_BUG_59B` stands.

**Tests.** `tests/test_direct_gate_opening_authority.py`, `tests/test_proposal_verification_faults.py`,
`tests/invariants/test_direct_gate_moving_position.py`, `tests/invariants/test_expressive_gate_split.py`.

**Checks owed on the paper account.** A one-share `mmr close` of a held name reaches IB (then cancel it); `mmr sell
<flat name> --quantity 1 --limit <far>` is refused.

### U02 - No opening order goes out under the in-memory order journal

**Defects.** BUG-12. No owner decision.

**What was wrong.** When the durable journal cannot record an exit's reservation, the exit is remembered in the
process-local `EmergencyOrderJournal`. The opening half of a position-crossing order then went out under that same
in-memory intent: SELL 150 against 100 held with a storage error on the reduction's reservation sent both halves (with
a bracket, four orders for one), none of the opening durably reserved.

**What the system does now.** `Trader.reserve_broker_order` refuses an order the chokepoint token calls opening
(`is_exit` False) while the in-memory journal is in force for its intent, before an order id is taken or anything is
written: `order journal degraded: the in-memory emergency journal is in force for this intent; an opening order
requires a durable reservation and was not sent`. The refusal is per intent: a new request under a new intent id is
claimed and reserved durably once storage answers. The trader's log names the request (`DURABILITY DEGRADED: opening
order NOT sent for intent ...`, added later as BUG-175).

**Newly refused or reported.** (1) The opening half - entry and every bracket leg - of a crossing order whose
reduction fell back to memory: the reduction goes out, reply `PARTIAL` with its order id, opening REJECTED. (2) A
request claimed in memory during an outage and asked again after its position has gone (REJECTED) or shrunk (the
reduction of what is left goes, the remainder is refused). (3) A direct order claimed in memory and planned as a
reduction whose position goes before the executioner classifies it again.

**Exits and protective orders.** 73 scenarios / 112 requests on both trees, every order field, cancel, reply and both
journals compared: 78 exit orders identical, cancels 6 = 6; the 18 orders the old tree sent and the new one does not
are opening orders reserved only in memory and two bracket children of one. Residual, stated: under an in-memory claim
an order the server classifies as opening because its position read says flat is refused where it used to go through
the opening gates; the executor is told `not_submitted` and asks again under a new intent id.

**Not built / handed back.** Nothing.

**Tests.** `tests/test_no_opening_under_the_in_memory_journal.py`, `tests/test_exits_under_the_in_memory_journal.py`,
`tests/in_memory_journal_world.py`, `tests/test_reservation_write_failure.py`,
`tests/invariants/test_order_journal_model.py`.

**Checks owed on the paper account.** None (the fault is an injected storage failure).

### U03 - An account row that is not a number is not a NetLiquidation

**Defects.** BUG-17, the NetLiquidation row. The exchange-rate rows were handed back and became decision 54 (a
sentinel is not a rate), built as D130.

**What was wrong.** `Trader.gather_risk_inputs` read the NetLiquidation row with `float()`, which believes IBKR's
unset sentinels: `'1.7976931348623157E308'`, `'2147483647'`. With `min_margin_cushion` 0 an open of any size was
approved against an account "worth" 1.8e308; at the default cushion it was refused only by accident, as `margin
cushion 0.00% below minimum 10.00%`.

**What the system does now.** The first NetLiquidation row of the pinned account is read with
`ib_compat.account_money(text)`: `float`, or `None` for a row that carries no number - empty, text, NaN, an infinity,
the sentinels as a row spells them (`2147483647`, `9223372036854775807`, `-9223372036854775808`, the unset double in
its spellings), a magnitude of 1e300 or more, or text only one of `float()` / `Decimal` reads (a zero with an exponent
no Decimal can hold). `None` is "could not be read": `portfolio_value_evaluable` False and one WARNING, `risk inputs:
could not read NetLiquidation: the account row carries no number (<raw text>)`. The first row decides, readable or
not. Zero and negatives stay numbers.

**Newly refused or reported.** Every non-CASH opening order while that row is a sentinel or 1e300 and beyond:
`NetLiquidation could not be read (or is not positive)`. Before: placed when the cushion is 0.

**Exits and protective orders.** The three callers of `gather_risk_inputs` sit in the non-exit branch. 3,278 cells per
tree, twice: every order the server classifies as an exit reaches the broker identically with no read of
NetLiquidation. A CASH order reads neither check.

**Not built / handed back.** The exchange-rate rows (reverted in this unit: the repair refused an amount-sized exit
the old tree sent) - since built under decision 54 (D130); `Trader.fx_rates_to_base` now drops a row that carries no
number.

**Tests.** `tests/test_ib_compat.py`, `tests/test_account_rows_order_paths.py`,
`tests/test_account_rows_executor_close.py`, `tests/test_gate_inputs_order_path.py`,
`tests/invariants/test_broker_numbers.py`, `tests/invariants/test_gate_decision.py`.

**Checks owed on the paper account.** One small paper open (or the risk inputs behind `mmr status`): the account's
real NetLiquidation row reads as evaluable and no `could not read NetLiquidation` WARNING appears. Whether IBKR sends
a sentinel there cannot be provoked on paper.

### U07 - BUG-61 (a valuation that underflows; debug shading): tests only

Both halves were built, found to change orders the plan did not name (an exit refused at the approved-amount match; a
sub-cent debug BUY limit placed where it is refused today, cancelling the caller's stops) and reverted: no production
change. First half: decision 61, leave it pinned (D133, no code change). Second half: decision 57, retire the `debug`
flag - not built; `helper_create_order` still shades a debug BUY limit twice.
Tests: `tests/test_exits_at_the_broker.py`, `tests/test_notional_underflow_paths.py`,
`tests/test_debug_limit_shading.py`; strict xfails in `tests/test_standalone_boundaries.py` and
`tests/invariants/test_order_notional.py`.

### U08 - BUG-11 (a cancel sent for another API client's order): tests only

The repair (reduction coordination cancels only orders this client placed) deferred an exit that is sent today and
cancelled a working stop of ours that is kept today, in three cases the plan did not state; it was reverted and
`executioner.py` left as it was for this defect. The question is decision 12 (orders this client did not place hold
their shares); that rule is not built in reduction coordination and the strict xfails of BUG-11 remain.
Tests: `tests/test_coordination_other_client_same_name.py` (today's behaviour in each case that differed).

### U09 - A notice about a live protective order is not a rejection; a live order carrying a warning counts as open

**Defects.** BUG-43 (first edit), BUG-46 part b. No owner decision here; decisions 48 (five more notices) and 56 (the
reason text) were built later on top of it.

**What was wrong.** ib_async marks a live order `ValidationError` after any warning until IB's next status. (a) A hold
notice (399 "will not be placed at the exchange until ...") before a new stop's first status read REJECTED: replacing
an STP by a TRAIL outside regular hours wrote STP, cancel, TRAIL, cancel TRAIL, STP again and answered `IB REJECTED`;
a strategy's stop was filed UNKNOWN. (b) The book did not count such orders: with fifteen accepted orders each
answered with 2109 the count was 0 and an opening BUY was placed past `max_open_orders`.

**What the system does now.**
- `ib_informational.is_live_order_notice(code, message)` names the messages about an order IB accepted: the 2100-2199
  range, `INFO_CODES` (2109, 10349), 399 with the hold text and, since decision 48, 404 / 481 / 10233 / 131 / 10018.
  `order_acceptance.classify` calls a warning marker a rejection only when one of its messages is not such a notice;
  otherwise the order has no verdict until IB reports a status.
- `BookSubject._ACTIVE_STATUSES` is ib_async's `ActiveStates | UncertainStates`: `ValidationError` and `ApiUpdate`
  count toward `max_open_orders` and the pulse's `open_orders`, which now equals `mmr status`.

**Newly refused or reported.** An opening order (either path, an opening half, an executor OPEN) when the book holds
`max_open_orders` or more counting marked orders: `max open orders exceeded: 15 >= 15`. Orders held after the close
carry the marker for hours, so the sixteenth approval of a sleeve batch is refused where it could go uncounted.

**Exits and protective orders.** 172 requests on a real ib_async `IB` with a scripted gateway: 70 of 70 exits
identical frame by frame; the 18 protective requests that differ are the notice-before-first-status cases. One cost,
measured: the verdict wait runs under the order lock, so an exit queued behind a replacement whose hold notice is
followed by no status goes out after about 4 s (`ACCEPTANCE_TIMEOUT_S`) instead of 0.2 s.

**Not built / handed back.** The second edit (a rejection's reason never quotes a notice): handed back, since built
under decision 56.

**Tests.** `tests/test_live_order_notice.py`, `tests/test_acceptance_real_wrapper.py`,
`tests/test_open_order_count_and_exits.py`, `tests/test_executor_order_status_vocabulary.py`.

**Checks owed on the paper account.** Outside regular hours `mmr protect` twice on a held position: the second
answers success and one stop is open. With 15 orders held after the close, an open is refused and `mmr close` still
goes out. Time once whether IB sends a status within 4 s of a hold notice.

### U10 - A disaster stop that cannot be priced is reported

**Defects.** BUG-54. The state handed back became decision 60 (report, leave the stop), built as D54.

**What was wrong.** When no price lies strictly between zero and the entry at `MMR_PROTECTIVE_STOP_PCT` (a percentage
of 100 or more; an entry of about a cent at 8%), the executor placed no stop, retried on every pass and said nothing:
the holding had no broker-side stop for as long as it was held.

**What the system does now.** `AutoExecutor._warn_stop_unpriceable` writes one WARNING per holding per process (key:
strategy, conId, ownership epoch, percentage): `auto-executor: NO protective stop can be placed for <strategy> conId
<n>: no stop price strictly between 0 and the entry cost <c> exists at a stop distance of <p>%
(MMR_PROTECTIVE_STOP_PCT); the holding has no broker-side disaster stop`. Nothing is placed and every pass still
retries. It is silent when the cost is not evaluable (the existing notice speaks), when the plan is None only because
of the position read, at percentage 0, and while a stop of the holding is still working.

**Newly refused or reported.** Reported only, as above.

**Exits and protective orders.** 17 exits of a real AutoExecutor, each with the report and with it switched off, and
37 scenarios on both trees: no difference in calls, orders, rows or the clock.

**Not built / handed back.** A holding whose WORKING stop can no longer be planned (the percentage changed, or a
pyramid add left the stop covering part of the stack): handed back, since built under decision 60 - the stop is left
as it is and an ERROR names covered against held (D54).

**Tests.** `tests/test_executor_unpriceable_stop.py`, `tests/test_executor_unpriceable_stop_exits.py`,
`tests/test_executor_holding_scenarios.py`.

**Checks owed on the paper account.** None.

### U13 - `plan` / `propose --sleeve NAME` refuse a file that names another sleeve

**Defects.** BUG-60, the sleeve half. The capital half was handed back and became decision 55, built as D131.

**What was wrong.** `python -m trader.rebalance plan|propose --sleeve X` took the newest file under X's targets
directory and then followed the FILE's sleeve: a file filed under X that named Y was sized from Y's holdings and
proposed into Y's group (measured: three plans printed and six proposals created for a sleeve nobody named).

**What the system does now.** `_run` refuses before any gateway, live or offline, is built: exit 1, `refused
(WRONG_SLEEVE): <path> is for sleeve 'Y', not 'X'` - the code and wording `status X` already gave the same file.
Nothing is read, priced, proposed or journaled. A file given by path is planned for the sleeve it names; an older
mis-filed file in the directory refuses nothing; `propose --offline` is refused OFFLINE first, as before.

**Newly refused or reported.** The above, including the monthly dry-run `plan` step of `scripts/sleeve_upkeep.py`,
which then reports `FAILED  plan [X]`; in the job's own flow that needs a hand-filed file.

**Exits and protective orders.** 58 scenarios on both trees, 52 identical in every exit code, output line, gateway
call, proposal and all 40 orders; the six that differ are the refusals. The rebalancer has no port that places or
cancels; the sleeve's own PENDING SELLs are approved after the refusal and reach the broker unchanged.

**Not built / handed back.** The capital the upkeep job passes on (`--capital` rounded by `:g`): handed back because a
landed allow-list test held the old text; since built under decision 55 (`capital_argument`, D131).

**Tests.** `tests/test_rebalance_command_line.py`, `tests/test_rebalance_wrong_sleeve_exits.py`,
`tests/test_sleeve_upkeep_capital.py`.

**Checks owed on the paper account.** Optional, read-only: `python -m trader.rebalance status <sleeve>`; if it does
not answer `refused (WRONG_SLEEVE)`, `plan` / `propose --sleeve` are not newly refused on the live directory.

### U14 - The rebalancer refuses to plan while an order of the sleeve has not finished at the broker

**Defects.** BUG-09. No owner decision.

**What was wrong.** A proposal reads EXECUTED once it is submitted. A MARKET DAY order approved after the close rests
at IB until the open; the journal cannot hold a fill that has not happened, the sleeve reads as not holding those
shares, and a batch sized meanwhile asked for them again - the whole first batch, with no warning.

**What the system does now.** `fills.check_journal_current` (live `plan` and `propose`) raises
`Refusal('ORDERS_WORKING')` when the dry-run reconcile lists an order of an EXECUTED proposal of the sleeve that the
broker has not reported finished: `refused (ORDERS_WORKING): the broker has not reported N order(s) of sleeve S
finished: order <id> (proposal #<n>, <status>, <filled>/<total> filled), ...` (twelve at most, then `and N more`),
then what to do: wait, or `mmr cancel <order_id>`, then `reconcile`. `UNRECONCILED_EXECUTIONS` is judged first.
`status` shows the condition as its warning and exits 0; `reconcile` is unchanged.

**Newly refused or reported.** Exit 1 where it was exit 0, nothing priced or created, whatever the flags - a
`--sells-only` batch too, also when the only unfinished order is a BUY. Statuses that refuse: PendingSubmit,
ApiPending, PreSubmitted, Submitted, PendingCancel, ValidationError, ApiUpdate. The nightly job's monthly dry-run
`plan` then reports `FAILED  plan [<sleeve>] (exit 1)` and saves no plan.

**Exits and protective orders.** 20 and 24 scenarios on both trees, each started in the newly refused state: no
difference in any order or cancel frame; no rebalancer command wrote an order frame. The sale a withheld batch would
have proposed goes out as typed (`mmr sell`, or `mmr propose ... --group sleeve_<name>` then `mmr approve`).

**Not built / handed back.** An order whose terminal status is never observed (also one filled to its total whose
Filled was not seen) keeps `plan` / `propose` refused and `mmr orders` may not list it: no operator release exists.

**Tests.** `tests/test_rebalance_orders_working.py`, `tests/test_rebalance_orders_working_real_stack.py`,
`tests/rebalance_real_stack.py`, `tests/test_rebalance_machine.py`,
`tests/invariants/test_rebalance_unfinished_orders.py` (P15).

**Checks owed on the paper account.** Before deployment, read-only in the container: `python -m trader.rebalance
reconcile --sleeve <sleeve> --dry-run --json` - `working` must be empty, or the sleeve is refused at once. After:
approve one sleeve proposal after the close; `plan --sleeve <sleeve>` exits 1 naming that order and `status` shows the
warning; after the open, the fill and `reconcile`, `plan` plans again.

### U19 - What a placement cancelled is accounted for by that placement, on every path

**Defects.** BUG-05 (trader half), BUG-55, BUG-30. Decision 4 (N1: check first, restore after an IB rejection on an
operator command) is not built by this unit.

**What was wrong.** Reduction coordination cancels the caller's own working exits to make room. On the approve path
(approve, the executor's close, the emergency close) nothing read the record: a close answered with no warnings while
the stop was gone, a failed close named nothing, and the record stayed behind - a later standalone request refused
before the chokepoint then re-placed orders an earlier placement had cancelled. The chokepoint reset the record on
every pass, so a placed flip forgot what its reduction cancelled (BUG-55). A failed direct close was accounted for
after the lock was released and always said "outcome is unknown" (BUG-30).

**What the system does now.**
- The record lasts for one serialized placement, which reads it before it releases the order lock. One left unread is
  logged at ERROR at the next workflow (`working exit order(s) cancelled by an EARLIER placement were never accounted
  for by it ...`) and discarded: never re-placed, never reported to another request.
- Approve path (`Trader._report_displaced`): something placed - `warnings` on the reply and one WARNING per exit
  (`place_expressive_order: ...`); nothing placed or not known - one sentence naming the cancelled order ids on the
  error, and one ERROR line. Report only.
- Direct path: `Trader.place_order_simple` accounts under its own lock hold. A failure carries the intent id,
  `not_submitted` when the intent reserved no broker order, and the sentence, which says `because its outcome is
  unknown` only when an order was reserved. Nothing is put back.
- A `protect` restore reports an exit it re-placed and then cancelled again as lost under its original id.

**Newly refused or reported.** Nothing refused. No longer sent: the replay of a stale record. Reported: the lines
above.

**Exits and protective orders.** 68 scenarios through the real stack: 63 identical; five differ by one order the old
tree sent that no request asked for. One of them had put a stop back by accident after an approve-path close failed
UNKNOWN; the failed close now names the order instead. Decision 4: "executor and emergency closes only report".

**Not built / handed back.** Putting exits back after a refused or rejected `close` (decision 4): strict xfails in
`tests/test_displaced_record_lifetime.py`.

**Tests.** `tests/test_displaced_record_one_placement.py`, `tests/test_direct_close_accounting.py`,
`tests/test_displaced_exits_at_the_broker.py`, `tests/test_displaced_record_lifetime.py`.

**Checks owed on the paper account.** Optional: `mmr protect X --stop P`, approve a closing proposal for X, read the
`Replaced:` line.

### U24 - BUG-08, BUG-40, BUG-21 (an entry whose exit rule or probability is malformed): tests only

The executor-side gate and the confidence change were reverted: both refuse or resize an executor BUY that the server
classifies as an exit (a BUY over a short the executor's own position read did not show). The owner's answer is
decision 8 (repair the record: apply the fill, store no rule, log an ERROR), built later as D71; BUG-21 stays pinned.
Tests: `tests/test_executor_entry_over_unseen_short.py`.

### U26 - The gate counts an order under its owner; the direct path values an opening by the documented rule

**Defects.** BUG-26 (the bucket), BUG-01 (the valuation). No owner decision is built here.

**What was wrong.** The audit writer stamped each `ORDER_SUBMITTED` row with one name and the gate counted another: on
the approve path a blank or padded label, and on both paths a label carrying its own `|mmr:<intent id>`, was never
limited (`max_signals_per_hour` 2, four opens accepted). The direct path valued an opening at the caller's limit:
flat, a test account of 180,000, cap 10%, bid 50.00 - `SELL 400 LIMIT 20.00` was valued 8,000 and placed, while the
same order at market was refused.

**What the system does now.**
- `order_reference.order_owner(label)`: what stands before the first `|mmr:`, stripped, blank = `manual`. The audit
  writer and both gate sites use it, for the order rate and for `max_daily_open_notional_per_strategy`.
- The direct path hands the concentration check `gate_valuation.direct_opening_valuation`: the larger of its old
  figure and the approve path's rule for the order that was built (live price = the side it trades against, else
  last, else close), not evaluable when either is not. `TradeExecutioner.place_order` backfills a missing value from
  the limit for a BUY only. The block cannot raise: the multiplier is read inside it.
- A direct opening order whose label is not a string is refused before anything is reserved (`order label is not text
  (<type>): ...; the order was not sent`).

**Newly refused or reported.** Openings only: a SELL LIMIT that opens a short with its limit below the live price
(valued at the live price), or with no usable price; a MARKET order with a low limit riding along; an opening under a
blank, padded or delimiter-carrying label once its owner's budget is spent. A close sent before the position read
lists the holding is classified as an open on both paths and can meet these refusals.

**Exits and protective orders.** 1,954 and 3,852 scenarios on both trees: every exit identical apart from two in the
unit's favour (a contract whose multiplier cannot be read no longer fails a direct close).

**Not built / handed back.** Still stricter on the direct path (decision 6): a MARKET order with a limit ABOVE the
market is valued at that limit, and a plain MARKET order whose side of the book is unset is not evaluable.

**Tests.** `tests/test_order_owner_bucket.py`, `tests/test_rate_bucket_order_paths.py`,
`tests/test_direct_opening_valuation.py`, `tests/test_direct_path_valuation_rule.py`,
`tests/test_direct_path_valuation.py`, `tests/invariants/test_valuation_path_parity.py`.

**Checks owed on the paper account.** None (with the proposal requirement on, a direct open is refused before it is
valued).

### U27 - BUG-23 (the portfolio summary serves a remembered row): tests only

Every shape of the repair delayed `close` / `close-all` / `protect` to a second attempt when the position is reported
between the client's read and the server's; it was reverted and no production change remains. The owner's answer is
decision 11 (keep the cache for exits, close the gaps), not built here; strict xfails naming BUG-23 remain in
`tests/test_portfolio_summary_source.py`.
Tests: `tests/test_stale_portfolio_row_at_the_broker.py` (what the tree does; later adjusted for the reduce-only
`close`).

### U33 - The concentration check counts every working order the broker reports

**Defects.** BUG-10, the concentration half. The reduction-coordination half belongs to decision 12 and is not built.

**What was wrong.** `Trader.working_trades` keeps ONE row for all orders of a client that have no API order id (manual
TWS / mobile orders) - the last one read, whatever its side. Flat, two manual BUY 400 working, a BUY 100 at 10.00 was
judged as 5,000 where the book holds 9,000. Test account, cap 2,000 CAD, manual BUY 60 + 40: BUY 42 at market was
placed, judged on 82 shares where the book holds 142. An order of unreadable size among the hidden ones was counted as
nothing.

**What the system does now.** `Trader.every_working_order` lists one row per order - `(clientId, orderId)`, else
`('permId', permId)`, else the record itself. `Trader.aggregate_position_value` reads it beside `working_trades` and
hands the gate the larger of the two exposures (not a number if either is). An order of unreadable size that only the
complete list holds raises `WorkingOrdersUnreadableError`, which both order paths answer as an unevaluable check.
`working_trades`, the list reduction coordination reads, is unchanged.

**Newly refused or reported.** Openings only (an entry, an add, the opening half of a crossing order; a refused
bracket entry sends neither leg) on an instrument with two or more id-less working orders: `position concentration too
high: X% > Y%`, or `concentration unevaluable — UNKNOWN: working orders unreadable: the quantity of a working order on
this side cannot be read (order id 0, permId N)` (journaled RETRYABLE; through `approve` the proposal stays
APPROVED). For a crossing order the reduction goes out and the reply is PARTIAL. BUY 41 in the example still goes.

**Exits and protective orders.** 61 kept scenarios: 44 identical in every field; the 17 that differ are 20 opening
orders or halves and one stop-loss leg of a refused entry. 1,500 random requests: all 743 exit requests identical.
600 lagging crossing orders: the reduction identical in all.

**Not built / handed back.** What an exit does about id-less orders it did not place (decision 12): strict xfails in
`tests/test_coordination_wire_identity.py` and `tests/invariants/test_reduction_coordination_books.py`.

**Tests.** `tests/test_every_working_order.py`, `tests/test_manual_orders_at_the_broker.py`,
`tests/test_concentration_counts_manual_orders.py`, `tests/invariants/test_concentration_counts_every_order.py`.

**Checks owed on the paper account.** Place two manual orders on one instrument in TWS and record what
trader_service's session reports for them (orderId, permId, clientId, each once); cancel them afterwards.

### U11 - A disable that could not be saved is answered as a failure

**Defects.** BUG-14 (the answer), BUG-48 (the log line); BUG-22 handed back whole. Built later on top: decision 31
(the save is retried on every reconcile pass, D31) and decision 15 (a gauntlet switch set to anything but 0
enforces, D28).

**What was wrong.** `mmr strategies disable X` whose state write failed (the trading database locked) answered
`Disabled` with a WARNING in the log; the strategy was stopped in the running process only and came back RUNNING, able
to open, at the next restart. The gauntlet's warn-only line said `MMR_GAUNTLET_ENFORCE unset` whatever the variable
held.

**What the system does now.** The disable still takes effect in the process (opening authority revoked, worker
stopped, DISABLED), is logged once at ERROR and answered as a failure - a `RuntimeError`, which crosses the RPC as
itself: `<name> IS disabled in this process (no new entries); the disable was NOT saved (<cause>): ...`; the CLI
prints it after `Disable failed:`. On the trunk the sentence goes on to say that the save is retried on every
reconcile pass (D31). An enable whose write fails is unchanged: RUNNING and the WARNING `could not persist
enabled-state`. The warn-only gauntlet line names the value the switch holds; on the trunk only an unset, empty or
`0` switch reaches that line (D28).

**Newly refused or reported.** Nothing refused; the failure answer and the ERROR. With the database locked for longer
than the RPC's 20 s the caller is answered `RPC disable_strategy timed out after 20s; outcome UNKNOWN` and the ERROR
follows about a minute later.

**Exits and protective orders.** A disable saved against one not saved, four ways the write can fail: the time exit
fires on its bar, an operator close goes through the executor. Identical on both trees.

**Not built / handed back.** BUG-22 (a conId written in quotes is looked up as a ticker and that listing is
subscribed): every shape of the repair sent a time exit later or not at all; reverted. Decision 58 answers it in two
steps; the first is unit D74; the strict loader is not on the trunk and two strict xfails remain in
`tests/invariants/test_tick_routing.py`. Arming after a late gauntlet PASS: decision 49.

**Tests.** `tests/test_runtime_disable_not_saved.py`, `tests/test_runtime_gauntlet_enable.py`,
`tests/test_runtime_conid_exits.py`, `tests/test_runtime_conid_identity.py`.

**Checks owed on the paper account.** None. Before any deploy: no entry of the live `strategy_runtime.yaml` has a
conId that is not an integer.

### U05 - `approve` sends what was reviewed and says what it knows

**Defects.** BUG-06, BUG-36 parts A (the log line) and C (the texts), BUG-05 (SDK / CLI half). Decision 19: BUG-51's
inference from the proposal store is dropped - not built, by decision.

**What was wrong.** `MMR.approve` read `metadata['submission_quantity']` before the reviewed columns. That key lives
in the untrusted metadata blob (`propose` stores caller metadata verbatim): a proposal reviewed as SELL 10 with key
100 sent SELL 100. When the final compare-and-swap (APPROVED to EXECUTED) lost the row to another writer, nothing
said that the ledger did not show an order that was at the broker. The stale-APPROVED WARNING named a command that
does not exist. A successful approve dropped the server's `warnings`.

**What the system does now.**
- The size is `proposal.quantity`, or the whole-share sizing of the amount. The key is approve's own record of what an
  attempt sent and is read back in one case: the RESUME of an amount-sized proposal.
- `MMR._lost_final_transition` reads the row once and logs an ERROR: `proposal #N: order(s) [...] were submitted, but
  the proposal is <status>, not APPROVED, and could not be marked ...`. The reply is what it was.
- The trader's stale-APPROVED WARNING names `mmr orders`, `mmr reconcile` and `mmr reject <id>`.
- A successful approve carries the server's `warnings`; `mmr approve` prints `Replaced: <exit>; <exit>` after its
  status message, on a success and on a PARTIAL failure.

**Newly refused or reported.** Nothing refused. Newly ignored: a `submission_quantity` supplied at propose or merged
into a PENDING row; a proposal whose only size was that key sends nothing (`never_sent`, FAILED).

**Exits and protective orders.** Identical outside one stated class: an order whose size was the unreviewed key goes
out at the reviewed size, and the orders around it follow (own stop 50, reviewed SELL 60, key 10: before SELL 10 with
the stop kept, now the stop cancelled and SELL 60).

**Not built / handed back.** BUG-51: approve's refusals before the claim (unknown id, not PENDING, expired, a lost
claim race) carry no `not_submitted` - dropped by decision 19. BUG-36 B (`reject --all` pending-only) and an UNKNOWN
reply for a lost final transition: handed back, answered by decision 42, not built by this unit. A key written into an
APPROVED amount-sized row was still what a resume sent on the tree this entry describes; since BUG-345 (unit C60, on
the trunk after this record's tree) a resume sends the size approve recorded with its first request, and reads the
key only when there is no such record.

**Tests.** `tests/test_approve_unrecorded_submission.py`, `tests/test_approve_exit_orders.py`,
`tests/test_approve_return_paths.py`, `tests/test_approve_reports_replaced_exits.py`,
`tests/test_approve_state_machine.py`, `tests/invariants/test_approve_sends_what_was_reviewed.py`.

**Checks owed on the paper account.** Optional: after `mmr protect X --stop P`, approve a closing proposal for X and
read `Replaced: ...`.

### The narrowing of the exception arm of `Trader._run_order_intent`

**Defects.** BUG-30 as U19 built it, narrowed. Decision 19: "keep the U19 line narrowed to the direct path"; the
executor's side is to be resolved by decision 18's journal rule, which is not built.

**What was wrong.** U19 made the intent wrapper state `not_submitted` for every placement that RAISED and whose
journal row is REJECTED or RETRYABLE with no order. On the direct path the flag only words a reply; on the approve
path the AutoExecutor reads it and files the attempt REJECTED. Measured through the real executor: an opening that
raised `UNKNOWN: competing reduction quantity is unreadable` was retried on the next BUY signal, inside the 300 s
cooldown and uncharged to the manifest's turnover caps; behind a refused pyramid add the holding's stop was cancelled
for its close.

**What the system does now.** In the `except` arm the flag is set when the status is REJECTED, on any path, or
RETRYABLE and the operation is `simple` (`mmr buy` / `sell` / `close`), and only when the journal that was read is the
one the intent started with. A raised RETRYABLE refusal on the approve path, for a protective placement or a resize
carries no statement; the executor files it by its words (UNKNOWN for an `UNKNOWN:`-worded one), as before U19. A
refusal RETURNED as a result is flagged on every path, as before.

**Newly refused or reported.** Against the tree before U19: nothing refused. One thing newly permitted: a protective
placement refused out of the arm with status REJECTED and `unknown` / `timeout` / `connection` in its words is retried
(it stayed unresolved, with no stop and no strategy exit). Production reaches that only when a journal write fails
right after a refused stop.

**Exits and protective orders.** Three trees that differ in this one line, 310 + 89 scenarios: against the tree before
U19 the differences are a reply's flag, a wall clock, and the four protective scenarios above. Against U19's line:
behind a pyramid add refused that way the holding's close WAITS (its stop keeps working) until strategy_service
restarts or `mmr strategies resolve-intent <id> --reason "..." --attest`.

**Not built / handed back.** The one production event (an opening or add judged while another working BUY's fill
report is not a number) leaves the opening UNKNOWN in the running process; decision 18 is not built, and the strict
xfail in `tests/test_executor_raised_refusal_filing.py` and the comment in the arm still read "decision needed".

**Tests.** `tests/test_intent_exception_arm_statement.py`, `tests/test_executor_raised_refusal_filing.py`.

**Checks owed on the paper account.** None.

## Stage B of the first fix plan (U04 to U34)

Decision numbers are those of the owner's log of 2026-12-13 (`decisions_log.md`); where a test
marker still carries the older key of the decision brief (N2, N4, N14, N15, 13a, 13e, 22, 23(f)) the
key is given beside it. "Base" is the tree a unit was built on; every statement below was checked
against `reconcile/trial`.

### U04 - Which trader.yaml and which mode a launched process gets

**Defects** BUG-88, BUG-89, BUG-87 (the wizard part). No decision is built here.

**What was wrong** `./start_mmr.sh --cli` rewrote `trading_mode` to its own mode (paper with no flag): the file changed in 30 of 40 measured invocations, and a live stack's file then said paper. `--config X` named X in the banner while the launched services read `~/.config/mmr/trader.yaml`, unless the caller had exported `TRADER_CONFIG`. A trader_service started with `--config X` took its account from X and its risk limits from the default file (64 of 64 measured cases). The wizard wrote `~` or `null` as the mode, which the services resolved as live (until decision 14b: unit D20, under "On the trunk after this record's tree").

**What the system does now**
- `--cli` launches no service and leaves every file under `~/.config/mmr` as it was; the CLI is still handed `TRADING_MODE` (the flag, else paper).
- `--config X` makes X absolute and exports it as `TRADER_CONFIG`: the script and every process it launches read X. Inside the container `~/.mmr_env` still decides.
- The Trader builds its risk gate from the `risk_limits` of the file its Container read (`TRADER_CONFIG` when set, opened as written; else the `--config` path; else the default file) and logs `risk limits: the risk_limits of <file> ...` at connect.
- The wizard never writes `~` or `null` (since unit D21 it accepts only `paper` or `live`).

**Newly refused or reported** With `--config X` and X the stricter file, openings the default file let through are refused; an X with no `risk_limits` gives the code defaults; an X the services cannot use stops them at start.

**Exits and protective orders** 160 orders through a started trader_service (16 kinds, five starts, a loose and a strict limits file): all 100 exit cases identical on base and tip; the 24 that differ are openings and opening remainders of the two `--config` starts.

**Not built / handed back**
- May a start that gives up waiting for the gateway leave `trading_mode` unwritten? Today it launches nothing and still rewrites the line.
- A relative `TRADER_CONFIG` exported with no `--config` is read in the invoking directory by the launcher and in the repository by the services. Which is meant?
- An absent or null `trading_mode` resolved LIVE on the tree this entry describes. Decision 14b (it means paper) is on the trunk since unit D20: see "On the trunk after this record's tree".

**Tests** `tests/test_launcher_cli_writes_nothing.py`, `test_launcher_config_flag.py`, `test_launcher_wizard_null_mode.py`, `test_trader_limits_file.py`, `test_limits_file_exit_safety.py`.

**Checks owed on the paper account** None. Before the first start: confirm that no script passes `--config`; export `TRADER_CONFIG` absolute.

### U06 - propose never writes into the caller's metadata; the review block lists every execution field

**Defects** BUG-07 (the fix part). BUG-99's repair was built here and reverted inside the unit.

**What was wrong** `MMR.propose` wrote its pin into the dict it was handed. One dict reused for AMD and then NVDA carried AMD's conId into the second call: the NVDA row was stored with `con_id` 4391 and approval placed AMD. `allow_overnight` was sent by approve and shown nowhere in the review block.

**What the system does now** propose writes `con_id`, `unresolved_at_propose`, `auto_sized` / `sizing_blocked` and `sizing_result` into a copy, which is what is stored; the caller's dict is never modified. `proposal_detail()['trusted']` and the flat keys list every `ExecutionSpec` field; `tests/test_propose_review_surface.py` holds both to `dataclasses.fields(ExecutionSpec)`.

**Newly refused or reported** A second proposal made with a reused dict is resolved by its own symbol, so it is refused at propose when that symbol is not exactly one listing (it used to be stored pinned to the earlier instrument). No production caller reuses a dict.

**Exits and protective orders** 455 propose -> approve -> server -> broker scenarios: identical in every field on base and tip.

**Not built / handed back**
- BUG-99: may propose judge a MARKET entry's exit legs against the proposed instrument's own quote, and wait for that quote, when its own position read does not show a position the server will see? The repair refused or delayed proposals the server places today as exits (75 of 190 such scenarios), so it was reverted; all five pins in `tests/test_propose_quote_identity.py` stay strict xfails. Unit D109 (the sizing half, decision 41) was reverted as well.
- The pinned conId is not compared with the reviewed symbol and is not in TRUSTED (decision 24, N4 in the markers: not built).

**Tests** `tests/test_propose_review_surface.py`, `tests/test_exits_propose_cannot_see.py` (what is sent today for an exit propose cannot see; harness `tests/unseen_position_harness.py`), `tests/invariants/test_approve_sends_what_was_reviewed.py`.

### U12 - The order book is attached once to each order event

**Defects** BUG-105.

**What was wrong** `IBAIORx.connect_async` carries listeners to every new IB object and `Trader.setup_subscriptions` subscribed the book again. Slots of the book on (status, new, open, modified, cancelled): first connection 1 1 1 1 1; after any reconnect 1 2 2 2 2; after a setup retried once 2 3 3 3 3; retried three times 4 5 5 5 5. Each such event was entered in the book and published on the `dataclass` topic that often.

**What the system does now** `EventSubject.subscribe_to_eventkit_event` connects its listener only where this subject (owner and function, eventkit's own membership test) is not connected already: 1 1 1 1 1 after every history. The subscription in `setup_subscriptions` stays: the carry-over de-duplicates by function and drops the book from `orderStatusEvent`, which it shares with the wrapper's trade stream; the setup is what puts it back.

**Newly refused or reported** Nothing.

**Exits and protective orders** 8 connection histories x 20 scenarios (160 cases, 313 order frames, 104 cancel frames) on base and tip: no exit refused, delayed or resized, no protective order cancelled that is not cancelled today. No order path reads the duplicates.

**Not built / handed back** Nothing.

**Tests** `tests/test_book_attached_once.py`, `tests/test_connected_event_reestablishment.py`, `tests/test_setup_subscriptions_wiring.py`.

**Checks owed on the paper account** Optional: after a clean socket drop, place and cancel one resting protective order; `mmr orders` lists it once and each of its events appears once on the `dataclass` topic.

### U15 - An exclusion batch is one transaction; Return % of a short is the short's own return

**Defects** BUG-57; BUG-58 (the sign only).

**What was wrong** `strategies exclude-fill` annotated one id per transaction: `[buy_id, 424242, sell_id]` raised on the unknown id with the BUY already excluded, a half-annotated round trip left by a command that reported failure. `portfolio` / `watch` computed Return % as (mktPrice - avgCost) / avgCost whatever the side: a short sold at 100 and marked 90 read -10.00%.

**What the system does now** `EventStore.set_fill_exclusion` reads and checks every id before anything is written: a batch naming an unknown id or a non-fill raises the same error as before and annotates nothing. It is one read and one write whatever its size. Return % (`mmr_cli._position_return_pct`) turns the sign for a row whose position is negative: the short above reads +10.00%; a row that is not short is unchanged.

**Newly refused or reported** Nothing newly refused. For a short option or future the figure is no return on either side (IB's average cost includes the multiplier): such a row reads about +99% where it read about -99%; pinned as it stands.

**Exits and protective orders** 22 scenarios through the real order stack put the same 42 orders and 3 cancels at the broker with and without both repairs. One difference in the permitting direction, measured: openings placed while an exclusion batch ran in another process were refused for an undelivered audit row (17 of 26 sent on the base); the batch now holds the store's file once, and 27 of 27 went out.

**Not built / handed back** Totals that add two currencies in the `portfolio` header and `strategies pnl` (decision 51, N15 in the markers: per currency) are not built; four strict xfails in `tests/test_report_currency_totals.py`.

**Tests** `tests/test_fill_exclusion_batch.py`, `tests/test_position_return_pct.py`, `tests/test_exits_beside_the_ledger_and_the_portfolio_view.py`, `tests/test_ledger_row_selection.py`.

### U16 - Restore refuses a target that holds a database's log; `data backup` refuses the host shadow

**Defects** BUG-84; BUG-108 (the refusal). Decision 52 (backup and restore housekeeping: keep the by-name rule and reword the contract's sentence; a host-override backup goes to `backups_host/`) - the by-name rule is this unit, the override half is unit D128.

**What was wrong** `restore_snapshot` treated a target with no database file as empty although it still held `<name>-wal`, `<name>-journal` or `<name>.wal` of a lost database. The engine applies such a file to the restored database at first open: a hot rollback journal made a FILLED intent read as CLOSED with `integrity_check` ok, and a DuckDB log written against an earlier restore gave 499 rows where the snapshot holds 1. `mmr data backup` run on the host's shadow directory snapshotted the host stub into `backups/`, moved `latest` and pruned the volume's recovery points.

**What the system does now**
- Restore raises `FileExistsError`, after every check of the snapshot and before anything is written, when the target holds `<name>-wal` or `<name>-journal` of a `.sqlite3` in the manifest or `<name>.wal` of a `.duckdb`. The rule is by name: an empty file, a dangling symlink and a directory are refused too. The message names each path; nothing is moved or removed.
- Through `docker.sh` the seed of an empty volume therefore stops `-u` / `-g` before compose starts.
- `mmr data backup` asks the stores' own question first: beside the shadow marker, without `MMR_ALLOW_HOST_DB=1`, it prints `success: false`, points at `./docker.sh -B`, writes nothing and exits 1 (in the REPL the session goes on).

**Newly refused or reported** The two refusals above. No order, RPC or service start gains one.

**Exits and protective orders** 22 scenarios, 41 orders at the broker adapter, 0 differences; a stack still running on a directory whose databases were deleted under it sends the same exits whether or not a restore is attempted.

**Not built / handed back**
- A `-shm`, and logs of databases the snapshot does not hold, are accepted (decision 52(f): keep the by-name list). Not covered by that answer: a `-shm` that is a dangling symlink or a directory leaves a restored journal that cannot be opened (loud; strict xfail).

**Tests** `tests/test_restore_target_sidecars.py`, `tests/test_restore_refusal_leaves_exits_alone.py`, `tests/test_backup_refuses_host_shadow.py`, `tests/test_backup_under_host_db_override.py`, `tests/test_docker_volume_and_backup_scripts.py`.

**Checks owed on the paper account** Optional, never against the live volume: `./docker.sh -u` on a scratch volume holding only a stale `<journal>-wal`.

### U20 - Ticker publication leaves no observer behind

**Defects** BUG-103.

**What was wrong** A publish IB refused (socket down; a contract with no conId) left its observer on the tick stream with no filter recorded, so the next publish added a second. Measured: three publishes refused while the socket was down gave 3 copies of every tick; a refused contract remembered first gave 3, 4, 5 copies over three reconnects; with eight remembered instruments and one refused republish, ONE malformed batch spent the five rebuilds a minute allows and left `Live ticker broadcast is DOWN` until the next reconnect. A request the library refused was still on the 10197 recovery list.

**What the system does now** `Trader.publish_contract` disposes the subscription it holds immediately before it subscribes again: at most one observer, each tick published once. The subscription is deliberately not ended when the request fails. `IBAIORx._streaming_contracts` records a stream once its `reqMktData` has returned; a refused request is not on it; a one-time snapshot still leaves no entry.

**Newly refused or reported** Nothing.

**Exits and protective orders** 8 states x 19 exits (152 placements, 176 order frames, 24 cancels): identical in every field. In one constructed state the order NUMBER differs by one (ib_async numbers market-data requests and orders from one counter, and the old recovery pass made one request more).

**Not built / handed back** After the rebuild allowance is spent, any later publish request - refused or not - brings the whole broadcast back; pinned by name as today's behaviour, decided nowhere.

**Tests** `tests/test_ticker_publication_refused.py`, `tests/test_exits_after_refused_publication.py`, `tests/invariants/test_ticker_publication_machine.py`, `tests/test_md_recovery_loop.py`.

**Checks owed on the paper account** Optional: after a clean socket drop, `ticks_60s` per conId is what it was and `mmr listen X` shows each tick once.

### U22 - An option order's reply is read like a stock order's

**Defects** BUG-73 (the option orders; the `close` half is U28).

**What was wrong** `mmr options sell` of 5 against 3 held, with approval required, sold 3 and printed `{"success": true}`, exit 0: the opening half had been refused and nothing said so. A reply that never arrived was a raw `TimeoutError` / `ConnectionError`.

**What the system does now** `MMR._direct_order_outcome` reads the reply for `buy`, `sell`, `buy_option` and `sell_option`. A position-crossing option order whose opening half was refused or lost is a failure: `error` begins `PARTIAL: reduction SUBMITTED; opening <status>: ...`, `obj` holds both halves with the reduction's order ids, `warnings` the exits the reduction displaced; the CLI prints `failed`, the reduction order(s) working and what was replaced, exit 1. A lost reply is a failed result `UNKNOWN: option order ...; it MAY have been placed - check `mmr orders` before retrying`, never `not_submitted`; one attempt, nothing sent again. The request itself is byte-identical: no client intent id, no approver key, no overnight permission.

**Newly refused or reported** Nothing refused. The two failures above are newly reported.

**Exits and protective orders** 55 scenarios, 65 orders, 9 cancels: the broker's record identical in 55 of 55; what the caller is told differs in exactly fifteen (ten PLACED -> PARTIAL, five exception -> UNKNOWN).

**Not built / handed back**
- An UNKNOWN option order has no intent id to reconcile by; `mmr orders` / `mmr trades` are the check.
- An opening option order that states both a limit and `--market` is still placed (strict xfail; decision 6, key 22c).

**Tests** `tests/test_option_reply_envelope.py`, `tests/test_direct_order_reply_table.py`, `tests/test_option_orders_at_the_broker.py`.

**Checks owed on the paper account** Optional: with approval required and N contracts held, `mmr options sell ... -q N+2 --limit X` prints `failed` and the PARTIAL sentence, exits 1, and `mmr orders` shows SELL N working.

### U23 - `data summary` survives a catalogue row whose conId is not a number

**Defects** BUG-91 (the crash). The BUG-70 repair built here was reverted.

**What was wrong** `mmr data summary` ended with `ValueError: invalid literal for int()` on one catalogue row whose conId was `''` (a universe imported from a CSV with no conId column), `None` or a word.

**What the system does now** `_conid_symbol_map` leaves such a row out of the conId -> ticker map and prints one yellow note naming universe, ticker and conId text of at most ten such rows, with the total (on stderr under `--json`, so stdout stays one document). Exit status stays 0.

**Newly refused or reported** Nothing refused; the note is new.

**Exits and protective orders** One read-only report function; no order path.

**Not built / handed back**
- BUG-70: may a catalogue writer (`universe add`, `data migrate-symbols`, the conId registration of `strategies deploy`) be repaired although exits that go out today stop? Each repair stopped exits in 69 of 228 measured runs (a strategy's close, its time exit and its re-placed stop resolve through a row the repair would not store). All three writers are as they were; 16 strict xfails wait (decisions 21a / 28).
- What `universe import` may store (text conIds, rows with none): decision 28, not built.

**Tests** `tests/test_universe_cli_handlers.py`, `tests/test_catalogue_writers_exits_at_the_broker.py` (the exits that depend on a stored row, as they go out today), `tests/test_migrate_symbols_listing.py`, `tests/test_catalogue_row_identity.py`.

### U21 - Reconcile names what it could not read; a fill average is a proven price

**Defects** BUG-47, BUG-94, BUG-45 (parts a and b).

**What was wrong** A reconcile read that failed was an empty list: an order working at IB whose open-orders read failed produced `approved_no_broker_record` ("safe to re-evaluate") and `reconcile: no divergence`. `avg_fill_price` counted unpriced fill rows at price 0: 40 unpriced + 20 @ 12.00 read "filled 60 @ 4"; IB's unset sentinel read 1.8e308. Reconcile settled a recent proposal from a 90-day-old order that had carried its order number.

**What the system does now**
- A report carries `incomplete` and `unreadable: {input: why}` over open_orders / executions / positions / proposals / position_groups / order_journal, with one `input_unreadable` warning per input; such a report is `diverged`.
- Nothing is concluded from an input that was not read: `approved_unverified` unless open orders and executions were read; `executed_unverified` unless the order journal was read as well; every held position `protection_unverified` (info for a sleeve member) unless open orders were read.
- `avg_fill_price` / `exit_avg_fill_price` are the volume-weighted price of the fill rows read when every one has a proven price (`fill_pairing.fill_price_or_none`), otherwise None; the shares still count.
- Reconcile and the SDK select a proposal's journal events with `proposal_outcome.events_for_proposal` (its order ids, not older than its creation less a day).

**Newly refused or reported** Nothing refused. New findings as above; `mmr proposals show` prints `(filled 60)` where it printed `(filled 60 @ 4)`; `executed_no_broker_record` (warning) where a stale order had produced `executed_outcome_known`.

**Exits and protective orders** 6 states x 19 exits (114 placements, 132 order frames, 18 cancels), a reconcile in flight during every placement: no difference in any field.

**Not built / handed back**
- No upper bound on a proposal's order events when IB re-issues the number (decision 50, N14 in the markers); unit D16 is not on the trunk.
- Shares the broker's cumulative figure reports beyond the rows read leave the average that of the rows read (13e, not asked).

**Tests** `tests/test_reconcile_unreadable_broker.py`, `tests/test_reconcile_incomplete_report.py`, `tests/invariants/test_fill_outcome_average.py`, `tests/test_fill_outcome_average_rule.py`, `tests/test_proposal_outcome_bounds.py`, `tests/test_proposal_outcome_table.py`.

**Checks owed on the paper account** Optional: `mmr --json reconcile` answers `incomplete: false`, `unreadable: {}` and the findings it gave before.

### U30 - A forex quote is the quote of the pair it labels

**Defects** BUG-95.

**What was wrong** On the IB source `forex snapshot EURGBP` returned whatever the base currency alone resolved to - EUR.USD's quote under the label EUR/GBP - and `USDJPY` asked for USD.USD and failed. Quotes fetched for another pair than their label: 210 of 412 and 874 of 1,306 in two measured sweeps.

**What the system does now** `forex snapshot` / `forex quote` fetch one CASH contract on IDEALPRO whose (symbol, currency) is (base, quote) - from the catalogue's rows for the base when one is that pair, else from IB's contract details (`MMR._forex_pair_contract`) - or raise `ValueError` and quote nothing. What they ask trader_service's catalogue is unchanged (`MMR.resolve(base, sec_type='CASH')`), on purpose: the service remembers catalogue answers, and a quote that asked anything else changed what a later bare-base order or an executor exit resolved to (29 of 93 measured sequences in the first version of this repair).

**Newly refused or reported** A pair IDEALPRO lists the other way round or not at all (`GBPEUR`): `Could not resolve symbol: GBPEUR`. Two different contracts for one pair: `No quote for EUR/GBP: more than one contract is listed for that pair`. Newly answered: USD-base pairs.

**Exits and protective orders** 0 of 93 and 0 of 220 sequences differ at the broker from the base; an exit goes out right after each newly refused quote (6 cases).

**Not built / handed back** A bare currency (`forex snapshot EUR`) is still quoted as its USD pair (decision 21b: refuse and name the pair; not on the trunk).

**Tests** `tests/test_forex_quote_pair.py`, `tests/test_forex_quote_pair_property.py`, `tests/test_forex_quote_orders_at_the_broker.py`.

**Checks owed on the paper account** Read-only: `forex snapshot EURGBP|USDJPY --source ib` answer the pair asked; `GBPEUR` is refused; note what the service logs for the USD.USD contract-details question that precedes USD.JPY.

### U17 - Skill helpers: the repository root, path translation, vendor programs as constants

**Defects** BUG-102 (the container half), BUG-78.

**What was wrong** In container mode `mmr_helpers.py` took `<repo>/skills` for the repository: `<repo>/strategies/smi_crossover.py` was translated to a path the container does not have. A sibling directory whose name only begins like the checkout was taken for it. The two vendor helpers built their `python -c` program from their arguments: in 7 of 26 measured cases a value ran as Python.

**What the system does now**
- `_MMR_ROOT` is the repository: the project `uv run` is pointed at and the prefix rewritten to `/home/trader/mmr`, only for an argument that is the root or continues it after `/`.
- Only what follows the container's name is translated; docker's own words (`docker exec -i -w /home/trader/mmr ... <container>`) are handed over as built (`_dockers_own_words`).
- `_TWELVEDATA_LAST_CLOSE_SCRIPT` and `_MASSIVE_DAILY_CLOSES_SCRIPT` are constants; symbol, look-back and limit reach them as one string literal each. A look-back or limit that is not a number ends the program with `NOT_A_NUMBER` and the vendor is not asked.

**Newly refused or reported** Nothing refused. `'30+60'`, `'0x10'` and `True` as a look-back were evaluated before and are no data now.

**Exits and protective orders** Nothing differs against an exit in either mode. Newly sent: on a host whose home directory is `/home` (and for a copy of the helper file three directories below `/home/trader`, `/home` or `/`) the base itself rewrote docker's `-w` and docker refused every command; those commands, opens included, now reach the container.

**Not built / handed back** On the host a helper's command is still started in `<repo>/skills`: `strategy_create` writes `skills/strategies/<name>.py` and a relative `TRADER_CONFIG` is read against that directory. Moving it loses an exit in a session whose `TRADER_CONFIG` is written against `<repo>/skills`. Move it and require an absolute `TRADER_CONFIG`, or leave it and have `strategy_create` pass an absolute directory? Eight strict xfails in `tests/test_helper_repository_root.py`.

**Tests** `tests/invariants/test_sdk_script_is_one_program.py`, `tests/test_helper_repository_root.py`.

**Checks owed on the paper account** No order: one read-only helper call with an absolute host path in container mode; optionally `docker exec -w /no/such/directory <container> true`, to see docker's own answer (the tests take it from a stand-in).

### U18 - The loop skill's position monitor judges a position or says that it could not

**Defects** BUG-100 (the monitor; the `track_position` refusal is handed back).

**What was wrong** The check raised on the snapshot helper's own timeout answer (`{'data': None, 'timed_out': True}`), so nothing was injected for the whole outage. It took the previous session's close for the price: long 350 @ 50.00 with no last, bid 45.00 and yesterday's close 50.00 was silent. A record tracked with side `'BUY'` was judged as a short; an entry of 0 raised `ZeroDivisionError`.

**What the system does now**
- Whatever the quote helper answers, the check returns; an exception out of it becomes one `MONITORING DEGRADED: the position check failed (...)` alert naming every tracked symbol.
- A position is judged on its last trade, else its bid, each only when a finite number above zero; never on `close`. With neither it is named (`no current price for ...`). The case above now reads `STOP-LOSS BHP: LONG 350@50.00, now 45.00 (-10.00%)`.
- A record whose side is not exactly `LONG` or `SHORT`, or whose entry is not a finite number above 0, is never judged; every check names it with the reason.
- A threshold that is a number is compared as it stands (an infinite target is never reached); one that is no number at all gets the record named.

**Newly refused or reported** Nothing refused: `track_position` stores what it is given. The `MONITORING DEGRADED` alerts are repeated at every position check while the condition lasts - one LLM turn each, also for a closed venue with neither last nor bid.

**Exits and protective orders** The engine sends nothing. 11 exits x 12 states of the monitor through the real helper and order stack: the broker holds exactly the order written down in all 132.

**Not built / handed back**
- May `track_position` refuse a side that is not LONG / SHORT, a non-positive entry, a wrong-signed threshold or a symbol that is not text? A refusal raises and ends the helpers block, so an exit written after it is not sent (16 strict xfails).
- Should a NaN threshold be named, and is an infinite threshold the way to say "no target"? (92 passing pins of today's answer.)
- With a symbol that is not text tracked, the cycle pass and `start()` still raise `TypeError`.

**Tests** `tests/test_loop_engine_monitor.py`, `tests/test_loop_engine_judgement.py`, `tests/test_loop_engine_exits.py`.

### U29 - The executor does not approve a proposal number that is not its own

**Defects** BUG-82 (the resumed close). The BUG-13 repair built here was taken out again.

**What was wrong** With a proposal store older than the intent journal (a restore, a snapshot's skew), a close waiting to be resumed held a proposal NUMBER that now named another owner's proposal, and the executor approved it. Measured: an operator's unapproved BUY 9 was placed under the close's name, and the strategy's own shares were never sold with their stop already cancelled.

**What the system does now** Before a resumed approval `AutoExecutor._submit_intent` reads the row from the store approve reads. A row that carries another `client_intent_id`, or none, is neither approved nor rejected: the number is dropped (kept in the intent as `foreign_proposal_ids`), one WARNING names intent, number, status and owner, and the close proposes afresh in the same pass under its own intent. No store, no row or a failed read changes nothing.

**Newly refused or reported** The WARNING `auto-executor: CLOSE intent <id> for <strategy> conId <n> recorded proposal #<N>, but the proposal that carries that number now (...) was not created for it ...`.

**Exits and protective orders** Protective orders differ in none of 70 scenarios. Goes out now and not before: the strategy's own SELL. No longer sent by the executor's hand, both exit-class: (i) another owner's exit that nobody approved - it goes out on its owner's approval; (ii) another owner's exit that its owner approved and the trader never sent - it stays unsent, as it does when no number is crossed. Both were put to the owner in those words; no numbered decision accepts them.

**Not built / handed back**
- BUG-13: may the executor withdraw the proposal of an opening it abandoned, although approving that leftover later - if the account has gone short meanwhile - is today an order that covers the short? (Six strict xfails; decision 18 presumes the withdrawal.)
- A stuck OPEN whose number now names another proposal (decision 18, 13a in the markers): not built.

**Tests** `tests/test_proposal_number_identity.py`, `tests/test_executor_recorded_proposal_identity.py`, `tests/test_executor_proposal_bookkeeping_exits.py`, `tests/test_executor_pending_proposal.py`, `tests/test_executor_refused_opening_proposal.py`.

### U25 - A helper that stops waiting for a state-changing command answers UNKNOWN

**Defects** BUG-75 (the helper-side timeout).

**What was wrong** A skill helper whose `buy`, `sell`, `cancel` or strategy-control command outlived its 30 s budget answered `trader_service may be unresponsive (check IB Gateway connectivity)` - the SDK's own RPC budget is 30 s, so the command was killed before it could print its verdict - and a blind retry placed the order twice. `close_all_positions()` and `universe_delete()` let `subprocess.TimeoutExpired` escape.

**What the system does now**
- The runner classifies the argv from a table held to the parser in both directions; anything the table does not name is state-changing.
- A read answers an expiry as before. An order-placing command answers `UNKNOWN: `<command>` timed out after Ns in the helper ... The command MAY HAVE BEEN EXECUTED ... Do NOT retry blindly - reconcile first`; cancel / reject / strategy control answer `It MAY HAVE TAKEN EFFECT ... Once you know, repeating it is safe`. JSON helpers keep `data`, `error`, `timed_out` and add `outcome: "UNKNOWN"` and `message`.
- Budgets: orders, cancel, reject, `disable_strategy` 90 s; enable / reload / deploy / undeploy 185 s; liquidation and resize 120 s; `cli()` gives a command the budget of the helper named after it.
- `close_all_positions()` and `universe_delete()` return the verdict instead of raising.

**Newly refused or reported** Nothing refused. A dry run (`resize_positions(dry_run=True)`, `sweep run --dry-run`, `restore-ack --status`) is answered UNKNOWN on a timeout too: the table is by command, not by flag.

**Exits and protective orders** Ten exits and cancels through the real helper, CLI and SDK to a recording trader_service, answered and with the answer lost: every request identical with the base helper file. The comparison ends at the RPC boundary.

**Not built / handed back**
- A child that dies silently still hands back `''` or `Failed to parse JSON` (17 strict xfails).
- `propose` keeps 30 s, equal to its RPC's budget.
- A caller-supplied intent id, so that a retry is the same order (decision 29): not built; a blind retry still places twice.

**Tests** `tests/test_helper_command_classes.py`, `tests/test_helper_timeout_verdicts.py`, `tests/test_helper_budgets.py`, `tests/test_helper_exits_at_the_order_entry.py` (its `close` rows expect `reduce_only=True` since unit D34).

### U28 - `close` takes its side from a size that is a number; `close-all-positions` gives every position its attempt

**Defects** BUG-24, BUG-76, BUG-73's `close` half. Decision 11 (`close` may size from the positions read when the cached row has no size) is built for one case only.

**What was wrong** A portfolio row whose size is NaN read as a short: `mmr close AMD --quantity 5` sent BUY 5, placed as an opening beside the long. `close-all-positions` cancelled every order and then stopped at the first close that raised: later positions stayed open, their stops already cancelled.

**What the system does now**
- A close takes side and clamp only from a finite non-zero size (`trader/trading/close_order.py`, contracted). With a size that is not finite it asks the positions read and sends one thing: a stated quantity against a reported short, BUY min(asked, |short|), whole, no strategy's executor asked.
- Anything else sends nothing (exit 1) and says what each read answered; a reported long names `mmr sell X --quantity N --market`.
- `close-all-positions` attempts every non-zero position once after the one cancel-all. A close that raised is printed `Close X: UNKNOWN - ...` and not sent again; a NaN row gets no order; the command names the positions not confirmed closed, exit 1.
- `MMR.close_position` answers an unanswered order call `UNKNOWN: ...` instead of raising.

**Newly refused or reported** A close over a NaN row with a long, a flat or an unreadable positions read, or with no quantity stated.

**Exits and protective orders** 29 scenarios through the real stack; seven differ from the base, all over a NaN row or in the liquidation: over a long, BUY q is no longer sent; over a short with more asked than held, the cover alone (BUY 40, was BUY 40 + BUY 460); over a short while the positions read fails, nothing is sent (was BUY q) - the one reducing order no longer sent; the liquidation sends the closes after one that raised. No cancel differs. These are the refusals the unit states; decision 11 reads "`close` takes side and size from the positions read when the cached row has no size or reads zero".

**Not built / handed back**
- A SELL, or a whole-position close, from the positions read alone (the rest of decision 11).
- A cancel-all that raises still ends `close-all-positions` before any close (decision 5b, not built); so does a report to a closed stdout.
- What a requested quantity of 0 or NaN means for `close`.

**Tests** `tests/test_close_exits_at_the_broker.py`, `test_close_unreadable_size.py`, `test_close_all_isolation.py`, `tests/invariants/test_close_order.py`, `test_close_all_liquidation.py`. Merging the unit added `bytes` / `bytearray` to the purity gate's vocabulary (`tests/test_kernel_purity.py`): a change to a gate, for the owner.

### U32 - The server judges a MARKET entry's exit legs against the market

**Defects** BUG-44.

**What was wrong** Only propose judged a MARKET entry's legs against a quote; the server did not. With AUDIT at 9.98 / 10.02, last 10.00, BUY 37 MARKET with STOP_LOSS 50 was placed with a SELL STP 50, a stop that fires on the fill.

**What the system does now** An entry the server has read as opening (flat, or adding on its own side, with a finite position read), or the opening half of a position-crossing order, with order type MARKET and STOP_LOSS or BRACKET legs, is refused `Invalid execution spec: ...` when a leg is at or through the reference. The reference is `proposal.market_entry_reference`: the last trade if finite and above zero, else the midpoint of a two-sided quote, else none - the function propose applies, read off the one snapshot the valuation step already awaits. Nothing is reserved or sent (`not_submitted`). A crossing order keeps its reduction and answers PARTIAL.

**Newly refused or reported** The refusal above. `mmr to-market` of an OPENING order whose kept stop the market has moved through is refused after its limit was cancelled; nothing is opened (by construction; no test holds this path). Not judged: no reference, a position unreadable or non-finite at classification, LIMIT entries, any exit.

**Exits and protective orders** 54 tests of every order that crosses the adapter pass unchanged on base and tip: closes, covers, a close beside the owner's stop, the reduction half of a crossing order, a strategy's close, the direct path. The one stated difference is the opening half of a crossing order.

**Not built / handed back** A close that a readable-but-wrong position read (a flat answer) classifies as opening is refused when its legs are on the wrong side.

**Tests** `tests/test_server_judges_market_entry_legs.py`, `tests/test_market_entry_reference.py`, `tests/test_market_entry_legs_exits_at_the_broker.py`, `tests/invariants/test_exit_geometry.py`; `market_entry_reference` is a CrossHair target.

### U34 - A protective leg the broker has ended, and an entry rejected after a partial fill, are said

**Defects** BUG-31 (reporting only). Decision 32 (act on the survivors) is not built.

**What was wrong** An entry whose protective leg IB had already ended unfilled was answered as success (journal SUBMITTED, proposal EXECUTED). An entry IB ended after a partial fill was answered `Order rejected by IB` with no word of the fill.

**What the system does now**
- When the entry's verdict is not a rejection, a leg that is Cancelled / ApiCancelled / Inactive with zero fill, while no leg of the group has a fill, makes the reply `UNKNOWN: protective order(s) [ids] of this placement were ended by IB unfilled; entry order N (status S) was NOT cancelled and is not protected by them`, naming every order of the group. Journal UNKNOWN; the proposal stays APPROVED. Nothing is cancelled, sent or waited for.
- A rejection after a partial fill keeps its prefix and adds ` after 9 of 23 had filled - that fill stands, only the remainder ended`, and that a cancel was sent for the protective orders.
- A position-crossing order whose opening half is UNKNOWN reads `... what became of the opening remainder of M is not known (an order of it may be at the broker)`; the log says `is NOT KNOWN`, not `REFUSED by the gates`.

**Newly refused or reported** Nothing refused or cancelled. Best effort: a leg ended a moment after the entry's verdict still answers success (strict xfail).

**Exits and protective orders** 81 cells pass unchanged on base and tip; no exit reaches the leg check (a closing entry's legs are dropped). An UNKNOWN intent holds no capacity against a later exit.

**Not built / handed back** Cancelling an unfilled entry whose protection is dead; keeping or replacing the legs of a part-filled entry (decision 32, N2 in the markers). No operator act completes the APPROVED row such a reply leaves (decision 42, `proposals settle`: not built).

**Tests** `tests/test_multileg_verdict.py`, `tests/test_multileg_report_exits_at_the_broker.py`, `tests/test_bracket_fault_matrix.py`.

**Checks owed on the paper account** Before decision 32 is built: (1) a bracket whose stop is off the tick grid - the child's status and timing relative to the entry's acceptance; (2) whether IB sizes attached children to the parent's filled quantity; (3) whether IB ever reports a healthy attached child as Inactive or Cancelled (the report's false alarm).

## The owner's decisions: journals, intents and reservations; account, mode and configuration (D01 to D31)

Every statement below was read on `reconcile/trial` (tip 829fd8d9). All sixteen units are on the trunk. One carries
tests only (D25: decision 36 was built, withdrawn and is NOT in the code). Three are partial by their own stop
(D01, D03, D18), and D05 is on the trunk with a condition on deployment.

### D01 - The execution replay is a fact of the connection that made it

**Defects:** BUG-53. Decision 17b: "replay is a fact of the CURRENT connection".

**What was wrong:** "execution history replayed" was one flag of the process. Every reconnect installs a fresh `IB()`, and from then until its own replay the flag still vouched for the old connection's. Measured on the reconnect harness, in the window "new connection up, setup not yet run": a claim whose send was cut by the drop was released on the old connection's replay (reserved 100 -> 0) and the next exit was sent; `execution_snapshot` answered `complete` / `executions_complete` True.

**What the system does now:**
- `Trader._history_replayed()` is the one reader: the flag is set AND the replay completed on the IB object that is `client.ib` now. The reservation view (`broker_view_complete`), `execution_snapshot` and the 30 s retry read it; the bare `_execution_history_ready` must not be read alone.
- A snapshot on a connection that has not replayed makes one replay on it, or reports `executions_complete` and `complete` False.
- A replay that ends after `client.ib` was replaced marks nothing ready. `setup_subscriptions` clears the binding with the flag.

**Newly refused or reported:** from a new IB object until its own replay: `mmr reservations settle` ("broker view incomplete"), the automatic phantom and legacy-claim settlements; `restore-ack` (it needs a complete snapshot).

**Exits and protective orders:** eight scenarios on both trees. Equal: plain and partial close, close beside a stop, the reduction half of a crossing order, everything after setup. Different: an exit behind a claim only absence would release is DEFERRED (`not_submitted`) in the window where it was sent; after this connection's replay the operator's settle releases it. Accepted by "nothing is released for absence until that connection has replayed".

**Not built / handed back:**
- The outage guard (`execution_snapshot` starts no replay on a disconnected socket): 108 rows of `tests/test_execution_snapshot_scope.py` require today's behaviour. Cost as landed: one `broker execution replay incomplete: ConnectionError` WARNING per snapshot taken during an outage, and `replay_required=True` in the pulse for the rest of it. Open: may those rows be revised?

**Tests:** `tests/test_execution_replay_is_per_connection.py` (the guard is its strict xfail, "decision needed: 17b"), `tests/test_exits_on_a_connection_that_has_not_replayed.py`, `tests/test_setup_subscriptions_wiring.py`.

**Checks owed on the paper account:** M-A1 is on record (2026-12-14, five fresh connections: both history requests answered within 0.10 s). Not measured: MMR's own replay against a real gateway in that window.

### D02 - A replay that could not read one of the broker's orders is not complete

**Defects:** BUG-52. Decision 17b: "a replay that skipped an order is incomplete".

**What was wrong:** the tracker kept one error slot, and the journal worker's next successful write cleared it. A replay in which an observation was refused (contradictory permanent ids, an ambiguous identity, a full queue) was acknowledged as complete whenever a readable order was journaled after it; with nothing after it the refusal lasted for ever.

**What the system does now:**
- `OrderLifecycleTracker._ingest_error` is forgotten only by `begin_replay()`; the worker's own failure is `_persist_error`. `mark_replay_complete()` and `health` read both. A replay in which anything was refused is not acknowledged and `replay_required` stays True, wherever the order stood in the broker's list.
- The next replay that reads every order completes, also when its answer holds nothing to journal.
- One ERROR per connection per thing refused: `broker execution replay is NOT complete: the order tracker could not read order N (client C, permanent id A / B, SIDE SYMBOL, status S): <reason>`; repeats at DEBUG.
- After two refused replays in a row on one connection `execution_snapshot` leaves the replay to the 30 s retry (`Trader._replay_left_to_the_retry`), only where that connection's retry is armed. After one refusal the next snapshot still replays at once. This bound is not a sentence of the owner's answer; it is one condition and can be dropped.

**Newly refused or reported:** while the broker lists an order the tracker cannot read: every opening ("execution journal degraded; new exposure is disabled"), `reservations settle` and the automatic settlements ("broker view incomplete").

**Exits and protective orders:** twelve scenarios on both trees. Plain and partial closes, a close beside the session's own stop, the reduction half of a crossing order and a strategy's close are sent identically. Different: an exit behind a claim only absence would release waits (accepted by "a replay that skipped an order is incomplete"); when a lasting unreadable state ends, the first complete replay is the retry's, up to 30 s later.

**Not built / handed back:** for an order that stays unreadable on every replay the state does not end and the operator's settlement refuses; the answer names no release. A claim reserved while the state lasted is released by the operator, not automatically, once it ends.

**Tests:** `tests/test_replay_that_could_not_read_an_order.py`, `tests/test_exits_beside_an_order_the_tracker_cannot_read.py`, `tests/test_execution_replay_session.py`.

### D03 - The operator's settlement of a reservation is taken in memory while the journal is down (the automatic half is not built)

**Defects:** the built half has no defect number (a passing test required the refusal). Decision 17b: "`reservations settle --attest` accepted in memory while the journal is down". BUG-38 ("an automatic release needs its audit row") was built and withdrawn.

**What was wrong:** during an order-journal outage `reservations settle` answered "a settlement must be durable" / "settlement not persisted", so the one release for an exit DEFERRED behind an unconfirmed send did not exist exactly when the journal was down. Measured, long 100 beside a claim of 40: the base cut a close to 60, deferred the close of the same 40, or cancelled the owner's stop of 60 to make room.

**What the system does now:**
- When every other condition holds and the journal cannot be read or written, the settlement is taken in memory: reply `settled: True, durable: False` with the journal's reason in `evidence['journal_error']`, and the WARNING `RESERVATION SETTLED by operator IN MEMORY ONLY`.
- The claim stops reserving in this process. The first reservation read that succeeds writes exactly one row with the operator's reason and instant. A restart before that brings the claim back.
- `mmr reservations --all` shows it with the note `settled by the operator in memory; not yet in the journal`. The plain output of `reservations settle` prints `Settled reservation ...` and does not say "in memory".
- Every other refusal is word for word what it was.

**Newly refused or reported:** nothing refused. Newly permitted: the settlement during an outage, and the exits it releases.

**Exits and protective orders:** 58 cells on both trees; 40 equal. In the 18 where the operator settles during an outage the exit goes out whole and nothing is cancelled.

**Not built / handed back:** BUG-38. Counting an unrecordable phantom claim as reserved made reduction coordination cancel the owner's working stop of 60 and cut a close of 100 to 60; no sentence of 17b accepts either. `Trader.unobserved_reduction_quantity` is unchanged and the defect is pinned strict xfail. Open: defer such an exit whole with nothing cancelled, or treat the claim like any unconfirmed send in its first 30 s?

**Tests:** `tests/test_operator_settlement_in_memory.py`, `tests/test_exits_behind_a_release_without_its_record.py`, `tests/test_reservation_phantom_settlement.py`, `tests/test_phantom_settlement_audit.py`, `tests/invariants/test_order_journal_model.py`, `tests/test_placement_await_budget.py`.

### D04 - An order ib_async refused to send on a closed socket reserves nothing and is answered "not sent"

**Defects:** none registered (the addendum's UNSURE-02). Decision 17b: "a synchronous Not-connected from the send proves nothing left the process".

**What was wrong:** an order reserved on a live socket and handed to a dead one was filed as an unconfirmed send: reply `UNKNOWN: ... did not return a receipt: Not connected`, 100 shares still reserved after the reconnect, the next exit DEFERRED until an operator settled. In the executor a cut close stayed UNKNOWN with its stop already cancelled: 40 shares with neither exit nor stop.

**What the system does now:**
- The proof is one fact, established at the hand-over (`ib_compat.place_order_checked`): `placeOrder` raised ib_async's own `ConnectionError` (exact type), the client reports not connected, and the session holds no Trade under the order's key -> `ib_compat.OrderNotSent`.
- On it, once the submission has begun, the chokepoint releases the order's reservation and answers `order not sent: the IB socket was not connected when the order was handed to it; nothing left this process and its reservation was released`. The intent is REJECTED with no order and the reply carries `not_submitted`.
- A release that fails, a lost receipt and every other failure of a send stay UNKNOWN with their reservation; so does a bracket leg cut after its entry was handed over.
- The executor files a cut close or stop REJECTED and retries it on its backoff.

**Newly refused or reported:** nothing refused. An opening cut the same way no longer holds its key; its `ORDER_SUBMITTED` row still counts toward the rate and turnover caps.

**Exits and protective orders:** 166 scenarios on both trees (nineteen exits in eight link states, fourteen gated placements); 116 identical in every field. In the cut scenarios, after the reconnect 26 next exits that were DEFERRED are placed and 2 that were cut down go out as asked. No exit the base sends is refused, delayed or shrunk.

**Not built / handed back:**
- Exits that coordination cancelled before such a send are not put back when the link returns; the reply names their order ids. Should they be?
- A released, never-sent order number can be issued again and then carries two `ORDER_SUBMITTED` rows.

**Tests:** `tests/test_send_refused_by_a_closed_socket.py`, `tests/test_executor_after_a_send_that_was_not_sent.py`, `tests/test_exits_around_a_send_that_was_not_sent.py`, `tests/test_socket_closes_during_placement.py`, `tests/test_ib_compat.py`, `tests/test_ib_async3_port.py`.

**Checks owed on the paper account:** optional (M-A4): close the gateway-side socket of the API link during a one-share limit far from the market and read the reply.

### D05 - A journal row the broker has not reported on this connection: marked, and released by the operator (trader half)

**Defects:** BUG-62, the trader's half. Decision 1: nothing automatic; `reservations settle --attest` is accepted once this connection has replayed and read open orders and nothing matches; measure IB's reporting window on paper first.

**What was wrong:** a restart can leave a working-order row in the journal for an order that ended while the service was down. It reserved its shares, every exit of them was DEFERRED, and the operator's settlement was refused ("broker evidence matches this identity").

**What the system does now:**
- The tracker knows, per row, whether the broker has reported that order since the current connection's replay began: `observedSinceReplay`, read through `OrderLifecycleTracker.marked_snapshot()` (`snapshot()` is unchanged).
- Nothing is automatic: such a row reserves and defers as before.
- `settle_order_reservation` of a journal-only row makes one bounded open-order read (5 s) before the order lock; the pure `reservation_release.operator_settlement_refusal` decides. Accepted only with a complete broker view, this trader's client id, that read made on the current connection, no live observation, no session Trade and no working order.
- A row the broker has reported on this connection refuses as before; a failed read answers `refused: this connection's open orders could not be read`.
- `mmr reservations` notes a blocking journal-only row; the DEFERRED reason says `known from the journal only`; `execution_snapshot` rows carry `observedSinceReplay` and `operatorReleased`.

**Newly refused or reported:** nothing refused; the settlement above is newly permitted.

**Exits and protective orders:** seven exits with and without the act, on both trees. Without it every answer and order is identical. With it the trunk accepts the settlement and sends the exit whole. No working stop is cancelled in any cell.

**Not built / handed back:**
- DEPLOYMENT CONDITION: not to be deployed before paper measurement M-A2 is on record. If a working GTC stop is ever not delivered to a fresh connection's open-order read, the act would release a live order's shares.
- A journal-only row under another client's id keeps the old refusal. The executor's half (D06) is not built: nothing reads `operatorReleased`.
- The restated property of `tests/invariants/test_stale_checkpoint_release.py` needs the owner's signature.

**Tests:** `tests/test_journal_only_rows.py`, `tests/test_exits_behind_a_journal_only_row.py`, `tests/invariants/test_stale_checkpoint_release.py`, `tests/invariants/test_reservation_release_exists.py`.

**Checks owed on the paper account:** M-A2 was started 2026-12-15; its first read (one hour, one gateway session) saw a working GTC stop delivered to a fresh connection under its own order id. Owed: the reads after the close and after a gateway restart, and how long ended orders stay reported.

### D07 - A subscription setup that does not complete is run again; no opening until it has

**Defects:** BUG-69. Decision 17a: "Retry, never exit: force the reconnect path with one ERROR; opens refused, exits served until setup completes".

**What was wrong:** at the first connect `connected_event` runs as a task nobody awaits. A `setup_subscriptions` that raised there (positions or open orders unanswered) was never run again: the service stayed up with no pulse, no position sync and no order book, served RPC, and admitted openings.

**What the system does now:**
- A setup that fails outside the reconnect loop, on a Trader that `connect()` started, logs one ERROR (`IB subscription setup did not complete on this connection (...): reconnecting to run it again. New exposure is refused until a setup completes; exits are still served.`) and forces the reconnect path. The service never exits for it.
- `margin_checks`, the shared opening policy, refuses every opening while the current IB object's setup has not completed, at the first connect and after every reconnect: `checks {'broker_setup': 'unevaluable:setup-incomplete'}`.
- The trader's `status()` carries `ib_setup_complete`; the pulse appends ` setup=pending`. `mmr status` does not print the key.

**Newly refused or reported:** every opening between a new connection and the end of its setup, including an order whose position cannot be read (the server classifies it as an opening, as it always did).

**Exits and protective orders:** ten exits, two crossing orders and four openings in three states, on both trees. Every exit and both reductions reach the broker as the same order; the opening remainder of a crossing order is refused. With no positions read at all, a real close is classified as an opening on both trees: the base sent it through a half-wired process's gates, the trunk refuses it until a setup has read the positions. Accepted by "opens refused, exits served until setup completes".

**Not built / handed back:** nothing of the brief. One strict xfail with an out-of-date reason stays in `tests/test_setup_subscriptions_wiring.py` (its Trader is wired by hand and is not retried).

**Tests:** `tests/test_first_connect_setup.py`, `tests/test_exits_while_a_connection_setup_is_pending.py`, `tests/test_setup_subscriptions_wiring.py`, `tests/test_reconnect_loop_retry.py`, `tests/invariants/test_reconnect_driver_machine.py`.

**Checks owed on the paper account:** not recorded (M-A3): start trader_service while the gateway is still logging in and read whether the forced reconnect's setup completes. If it keeps failing, the service is up, refuses opens and reconnects at every backoff step, and the rule needs a bound or an alert.

### D08 - The silent-link count belongs to one connection

**Defects:** BUG-104. Decision 17c: "four unanswered requests made on that connection; requests made while disconnected neither counted nor reported".

**What was wrong:** the count of unanswered live requests survived a reconnect and was fed by probes made on a dead socket. After an outage of three pulses the fresh connection carried `failures=3` and `ib_answering=False`; one unanswered request then closed it. Every ordinary outage logged the false ERROR `IB has not answered a live request for 0s (ConnectionError: Not connected) while the socket reports connected=False`.

**What the system does now:**
- `_LinkState` carries the IB object its requests were made on. The count starts at zero on every new connection.
- No probe is made on a disconnected socket; an answer from a replaced connection, or one that arrives with the socket down, is neither counted nor logged.
- A connection is closed for silence after four unanswered probes made on it (twenty under a standing 1100).
- `link_state()` answers `None` while the socket is down and on a new connection until its first probe completes: `ib_answering` in the pulse and in `status` reads `None` then, with no `ib_silent_s`.

**Newly refused or reported:** nothing. One false ERROR per outage is gone, and the end of an outage is no longer announced as "answering again".

**Exits and protective orders:** twelve orders in four states through a started service. After an ordinary outage: no difference. A fresh connection whose first request goes unanswered: the base closed its own socket and sent nothing; the trunk sends every exit. A fresh connection that is itself half-open: the base closed it at once, the trunk at its own fourth unanswered request, about 90 s later; orders handed to it meanwhile go to a dead socket. Accepted by "four unanswered requests made on that connection".

**Not built / handed back:** on both trees an exit handed to a half-open socket is not uniformly UNKNOWN: a plain close, a limit close and a protective stop are written to it and answered success. Unchanged here; the owner may want to read it beside the four-probe window.

**Tests:** `tests/test_silent_link_count_per_connection.py`, `tests/test_exits_beside_the_silent_link_count.py`, `tests/test_reconnect_loop_retry.py`, `tests/invariants/test_reconnect_driver_machine.py` (TRIGGER-HAPPY now stated for every connection).

### D13 - An intent id under which this process reserved an order is not granted again during a journal outage

**Defects:** BUG-114, BUG-115, BUG-156. Decision 62: "Remember ids in memory: repeats answered already-claimed during an outage; first requests and RETRYABLE / DEFERRED retries still go out".

**What was wrong:** the repeat of an exit intent that was already at the broker, made while the order journal could not be asked (it cannot be opened, the claim cannot be written, or the row of a taken id cannot be read), was claimed afresh in memory, placed a second time and answered success. Measured: a partial close left 80 on offer for a request of 40; a plain close, a cover and a working protective stop were cancelled and replaced; an order through zero had its opening half cancelled as well.

**What the system does now:**
- The trader process remembers every intent id under which it reserved a broker order, durably or in memory (`reserve_broker_order` adds, `unreserve_broker_order` removes). The memory lasts as long as the process.
- In the outage arm of `Trader._run_order_intent` a remembered id is answered `UNKNOWN: intent <id> already reserved a broker order in this process and the order journal cannot be asked (<why>); reconcile reserved broker orders before retrying`. Nothing is claimed, sent or cancelled; `not_submitted` is False.
- First requests, and repeats of ids that reserved nothing (DEFERRED, RETRYABLE, refused, released after a closed socket), go on as before. With the journal healthy the arm is not reached.
- After a restart during the outage the id is not remembered.

**Newly refused or reported:** only that repeat. An opening or a resize repeating such an id now reads the UNKNOWN text where it read "Cannot durably claim intent ...".

**Exits and protective orders:** 69 scenarios over eight exits on both trees; 36 identical. In the other 33 the base sent the exit a second time (or cancelled and replaced the first) and the trunk sends and cancels nothing. Where the first order had ended unfilled, the repeat is refused and the same exit under a new id goes out. Accepted by "repeats answered already-claimed during an outage".

**Not built / handed back:** nothing. Owed as a test: `sdk.approve` and the AutoExecutor filing the new reply as UNKNOWN were read, not driven end to end.

**Tests:** `tests/test_intent_remembered_in_a_journal_outage.py`, `tests/test_exits_in_a_journal_outage.py`, `tests/test_post_send_journal_failure.py`, `tests/invariants/test_order_journal_model.py`, `tests/invariants/test_placement_fault_table.py`.

### D14 - A direct exit whose send failed with its reservation in memory keeps its durable claim

**Defects:** BUG-145, BUG-160. Decision 71: "Yes, like the other paths: UNKNOWN reply, claim kept".

**What was wrong:** a direct order (`mmr buy` / `sell` / `close`) whose durable reservation could not be written, whose order was reserved in memory and whose send then failed was answered `RETRYABLE: intent ...: UNKNOWN: ...`; the durable row was filed RETRYABLE with no order. After a restart the same id was granted and the exit sent again: 200 on offer for 100 held, 80 for a request of 40, an order through zero as both its halves.

**What the system does now:**
- The exception arm of `Trader._run_order_intent` reads and finishes the journal in force (`_CURRENT_JOURNAL.get() or started`). The in-memory row is filed UNKNOWN with its order, the reply is `UNKNOWN: intent <id>: ...`, and the durable claim is left CLAIMED.
- The same id is refused by the same process and by every later one; `retry_safe` is False after a restart.
- `not_submitted` is never set when the journal in force is not the one the intent started with.
- The arm is shared: an approve, protective or resize placement that raises after its reservation fell back to memory is answered the same way.

**Newly refused or reported:** the same direct intent id after a restart (it was sent again). `UNKNOWN: intent ...` in place of `RETRYABLE: intent ...: UNKNOWN: ...`.

**Exits and protective orders:** eight exits in three send outcomes, on both trees. The first request goes to the wire once at the size asked in all 24; a same-process repeat sends nothing; the exit under a new id goes out whole. The 29 differences are the second send the base made after a restart and the reply words, accepted by "UNKNOWN reply, claim kept".

**Not built / handed back:** `tests/test_intent_exception_arm_statement.py::test_nothing_is_stated_when_the_journal_that_was_read_is_not_the_one_in_force` (24 cases) was revised although the brief did not name it; accepting it accepts the rule on the approve, protective and resize operations, which decision 71 was not asked about. For the owner.

**Tests:** `tests/test_direct_exit_send_failed_in_memory.py`, `tests/test_exits_reserved_in_memory_send_failed.py`, `tests/test_intent_exception_arm_statement.py`, `tests/test_direct_close_accounting.py`, `tests/test_reservation_write_failure.py`, `tests/invariants/test_order_journal_model.py`.

### D18 - The order-id floor includes the ids this process's in-memory journal holds

**Defects:** BUG-150, both routes. Decision 73: "id floor includes in-memory reservations".

**What was wrong:** `_floor_order_ids` read the durable journal alone. An exit whose reservation or claim could only be written to the in-memory journal held an id the floor did not know; when the gateway's counter restarted, the same process sent that number again. Measured wire: 50, 51, 52, 53, 53.

**What the system does now:**
- On each new IB connection the sequence is first raised above `EmergencyOrderJournal.max_order_id(client)` (settled rows included), in a guard of its own, then above the durable journal's highest id as before. The wire after an in-memory 53 is 54.
- With the durable journal unreadable at the reconnect the in-memory ids still raise the floor, the connection is not marked floored, and the durable read is made again at the next order.
- Nothing here stops or delays an order: if the in-memory read or `updateReqId` raises, the order goes out on the counter in force, with the WARNING `could not floor order ids from the in-memory order journal`.

**Newly refused or reported:** nothing refused. The WARNING for an unreadable durable journal says where the ids start when the in-memory part raised the floor.

**Exits and protective orders:** seven exits in five states on both trees, 35 records; 28 identical. In the other seven only the order number differs: the base sent the exit under the in-memory exit's number a second time.

**Not built / handed back:**
- The high-water mark of every id the process reserved (durable and released ones included). `tests/test_order_id_floor_property.py::test_an_exit_does_not_wait_for_a_journal_that_cannot_be_read_and_the_floor_is_taken_next_time` requires today's ids and was not named for revision. So: with the durable journal unreadable at a connection's first order, durably reserved ids are not in the floor; and an in-memory reservation that was released leaves it.
- An id used only in memory by an order that finished before a trader restart is not known to the next process.

**Tests:** `tests/test_order_id_floor_property.py`, `tests/test_exits_beside_the_in_memory_id_floor.py`.

### D21 - The setup wizard accepts only paper or live

**Defects:** none of its own (BUG-87's wizard note). Decision 14c: "Only paper or live; revise the two wizard tests".

**What was wrong:** the wizard wrote whatever was typed at its mode prompt. Measured: `papr` -> `trading_mode: papr`; `Live` -> `trading_mode: Live`; `li\ve` was written as `live` (the backslash removed by `read`); `a/b` broke the `sed` with status 1; `"live"` was written quoted.

**What the system does now** (`run_setup` in `start_mmr.sh`):
- The answer is read whole, trimmed (space, tab, CR, VT, FF) and its ASCII letters lowered. `paper` and `live` in any casing are written lower-case.
- Any other word is not written: `'<answer>' is not a trading mode: the wizard accepts paper or live and nothing else. Nothing was written - answer paper or live.`, and the question is asked again.
- Enter stands for the mode the prompt offers. Under `--setup`, and on a first run started with no mode flag, that is the file's mode when it is one of the two, written back lower-case; on a line with no value it writes `paper`; on a line holding any other text it is asked again. On a FIRST run started with `--paper` or `--live` the prompt offers the flag's mode, so Enter writes the flag's mode and not the file's (unit D22, decision 68, on the trunk after this record's tree; a first run whose wizard answer is not the mode the launcher would start now starts nothing and exits 1).
- Input that ends with the question open: status 1, the file byte for byte what it was, no backup beside it.

**Newly refused or reported:** every answer other than the two words, including a quoted mode, a prefix, and one containing `/` or `&`; Enter on a line whose value is not a mode (a quoted `"live"` included). The summary line always shows the mode lower-case.

**Exits and protective orders:** not an order path; the wizard starts nothing and places nothing.

**Not built / handed back:** writing a typed `Live` as `live` is a reading of "only paper or live"; the other reading refuses `Live`. The seven other prompts still write their answers into `sed` unvalidated.

**Tests:** `tests/test_launcher_wizard_paper_or_live.py`, `tests/test_launcher_mode.py`, `tests/test_launcher_wizard_null_mode.py`.

### D23 - The executor opens under live rules unless the trader states a paper account and its own mode is paper

**Defects:** BUG-86. Decision 14a: one new RPC; live rules unless the trader states a paper account AND the executor's mode is paper; `PAPER_TRADING` no longer overrides; an unreadable identity refuses opens, never a close.

**What was wrong:** strategy_service decided "paper" from its own configuration and never asked which account trader_service was on, and `PAPER_TRADING` replaced the paper flag whatever the mode said. An executor could apply paper rules (no live arm, `paper_only` strategies open) beside a trader on a live account.

**What the system does now:**
- trader_service answers the read-only `get_trading_identity`: `{account, paper_account, mode, boot_id}` (`MMR.trading_identity()`).
- The AutoExecutor decides a BUY on its own flag first. Only when that answer is "open" it asks the trader (`signal_decision.opening_rules`): paper rules need its own mode paper AND the trader's mode exactly `paper` on a paper account. Otherwise the decision runs again under live rules: `MMR_AUTO_EXECUTE_LIVE=1` is required and a `paper_only` strategy is skipped.
- An identity that cannot be read refuses the open. It is read once more just before approval; nothing is cached; a changed answer is said once.
- `paper_trading` is Container-owned: it is always the resolved mode's flag. A `PAPER_TRADING` that disagrees is one ERROR per Container; a malformed one still refuses the constructor.

**Newly refused or reported:** opens by a paper-mode executor beside a live trader without the arm; every open while the identity is unreadable, including a newer strategy_service beside a trader_service that predates the call (deploy trader_service first or together); trader_service with mode paper, `PAPER_TRADING=false` and a live `IB_ACCOUNT`, refused at the account pin.

**Exits and protective orders:** nine exits through the real executor under five trader statements (paper, live, none, damaged, raising): 45 transcripts byte-identical to the base, and the identity is read zero times. No close asks the trader.

**Not built / handed back:** a refusal at the second read leaves the BUY proposal it created PENDING and approvable by hand for its TTL (BUG-13, with the owner). A contradicting `PAPER_TRADING` does not refuse the start.

**Tests:** `tests/test_executor_trading_identity.py`, `tests/test_trading_identity_exits_at_the_broker.py`, `tests/test_identity_precedence.py`, `tests/invariants/test_service_identity.py`. A test SDK stand-in that drives an open must state an identity (`tests/trading_identity_support.py`).

**Checks owed on the paper account:** after deploy: the call answers over the real RPC socket and one paper position opens; a trader_service restart refuses opens while it is down and leaves closes alone.

### D25 - A strategy's own SELL while it is not RUNNING: tests only, decision 36 is NOT built

- Decision 36 (BUG-39, the RUNNING half) was built as one branch of `signal_decision.decide` and withdrawn: `trader/` is unchanged and a not-RUNNING strategy's SELL is still skipped (`strategy is not RUNNING`).
- On the trunk: `tests/test_own_sell_at_the_broker.py`, 41 tests of what such a holding keeps today; 34 fail if the branch is re-applied.
- Open with the owner: executed, the SELL gets the executor's close, whose failure modes the answer does not accept (stop cancelled and nothing placed when a send or reply is lost; a waiting close sent after the kill switch was set; a retired deployment's SELL selling its successor's holding; an emergency SELL beside the working stop).

### D27 - A trader.yaml that is not understood: start, say so, refuse opens

**Defects:** BUG-90, BUG-28. Decision 15: start, ERROR, refuse opens (never exits) until the file is understood; 0 is the only off for the approver tier.

**What was wrong:** a policy key one letter off, stated twice (YAML keeps the last value) or holding the wrong kind of value loaded silently and was not in force. A NaN or infinite `approver_required_above_usd` made every comparison False, so no key was ever asked; text there ended the start.

**What the system does now:**
- A finding (`trader/trading/config_findings.py`, pure) is: a top-level key no component reads; one stated more than once (detected while loading); a `risk_limits` that is not a mapping, a key in it that is no limit, a limit value `coerce_limit` refuses; a `require_proposal_approval` that is not a YAML boolean; an `approver_required_above_usd` that is not a finite number >= 0. Since unit D58 (decision 7, on the trunk after this record's tree) also: an `opening_quote_max_age_s` that is not a number of seconds from 1 to 86400 (`NOT_A_QUOTE_AGE`), made by the Trader on the value it holds, so a value from the environment is caught too. The key is in `KNOWN_TOP_LEVEL_KEYS`: a file that states a usable value has no finding.
- trader_service starts, logs one ERROR naming every finding, and refuses every order the server classifies as an opening: `margin_checks` (`checks {'configuration': 'unevaluable:trader.yaml'}`) and the chokepoint, reply `not_submitted`. Until it is restarted on a corrected file.
- The trader's `status()` carries `config_findings`; `mmr verify` has a FAIL row `configuration`; the CLI prints one stderr warning per process when the file it loaded has findings. `mmr status` does not show them.
- At the tier exactly 0 is off. After the exit exemption, NaN, an infinity, text, a boolean or None refuses the opening. A service with a text threshold now starts and serves exits.

**Newly refused or reported:** every opening on a service started with a finding. Also findings: a policy key with a null value, `require_proposal_approval: 1` or a quoted word such as `'yes'`.

**Exits and protective orders:** 96 records on both trees (ten exits, two crossing orders, four openings, six states). All 50 exit records are identical where the base starts; with a text threshold the base has no service and the trunk serves every exit.

**Not built / handed back:** a negative threshold at the tier's own point is still read as off (`tests/test_tier_wiring.py` requires it); a service started with one sends no opening because it is a finding. Only a Trader acts on findings. The purity gate's vocabulary was widened by two names when the unit was merged; for the owner's eye.

**Tests:** `tests/test_config_findings.py`, `tests/test_exits_with_a_trader_yaml_that_is_not_understood.py`, `tests/invariants/test_policy_keys.py`, `tests/test_tier_wiring.py`. A new constructor parameter or flat key must be added to `KNOWN_TOP_LEVEL_KEYS`.

**Checks owed on the paper account:** before shipping (M-B2): the deployed `~/.config/mmr/trader.yaml` was read (37 top-level keys, no finding); the containers' environment was not.

### D28 - A gauntlet switch that is set to anything but 0 enforces

**Defects:** BUG-48, the spelling half. Decision 15: "a misspelt gauntlet switch counts as ON".

**What was wrong:** enforcement was on only for the exact string `1`. Measured on the base: with `true`, `TRUE`, `yes`, `on`, `enforce` or `1` followed by a space, an `auto_execute` strategy with no PASS loaded armed.

**What the system does now:**
- `strategy_runtime.gauntlet_enforced(raw)` is `raw not in ('', '0')`: OFF when the variable is unset, empty or exactly `0`; ON for every other value. Nothing is stripped or lower-cased, so `false`, `off`, ` 0` and a lone space are ON.
- What ON does is unchanged: no PASS for the exact source and class -> the strategy loads DISARMED (it still closes what it holds), and a refused enable answers ERROR.
- For a value that is ON and not exactly `1`, one ERROR per process at the first arming it refuses: `MMR_GAUNTLET_ENFORCE='true' is read as ON: gauntlet enforcement is off only when the variable is missing, empty or exactly '0', and every other value enforces. Write exactly '1' to enforce without this line, or '0' for warn-only (said once per process)`. A process in which every strategy has its PASS never logs it.

**Newly refused or reported:** arming, and so every opening and pyramid add, of an unverified `auto_execute` strategy under any such value. No order of any kind is newly refused.

**Exits and protective orders:** 426 cases on both trees. Unset, empty, `0`, `1`: no difference. Under the newly enforcing values 19 cases lose an opening and nothing else. One state differs in an exit: an enable of a DISABLED strategy that is armed in the process and has no verifiable PASS is refused, so its code computes no SELL; time exit, stop and the operator's close are unchanged. It is what `1` always did, accepted by "counts as ON".

**Not built / handed back:** the re-arming half of BUG-48 (a PASS recorded after a DISARMED load) stays a strict xfail.

**Tests:** `tests/test_runtime_gauntlet_switch_text.py`, `tests/test_runtime_gauntlet_enable.py`, `tests/test_runtime_gauntlet_switch_exits.py`.

**Checks owed on the paper account:** before shipping (M-B3, not run): what `MMR_GAUNTLET_ENFORCE` holds in the environment of the running strategy_service process (`docker-compose.yml` does not forward it; it can arrive through `~/.config/mmr/secrets.env`). Anything other than nothing, `0` or `1` loads every strategy without a PASS DISARMED.

### D31 - A disable that could not be saved is retried until it lands

**Defects:** BUG-14, the rest. Decision 31: "Retry every reconcile tick until it lands; last instruction per strategy wins".

**What was wrong:** a `strategies disable` whose state write failed disabled the strategy in the process only. A reload of its entry or source, or a restart, brought it back RUNNING and authorized. Measured: after the reload its BUY bought 7 WDS, in each of the four ways the write can fail.

**What the system does now:**
- The disable is remembered in the process (`_pending_disables`). Every reconcile pass (the 30 s tick and the pass a reload runs) ends by writing it again: one attempt per name, after every feed call, waiting for no lock. One WARNING when it lands.
- The last instruction per strategy wins: an enable that enabled the strategy takes the disable's place; a saved disable settles it; an enable that was refused changes nothing.
- Until it lands, a reload of that strategy's entry or source restores DISABLED whatever the store says; another strategy is unaffected.
- The failure answer says the save is being retried; `runtime_status()['unsaved_disables']` lists the names, sorted. No CLI command prints that field.

**Newly refused or reported:** opens of such a strategy after a reload while the disable waits, and after a restart once a pass has saved it. It is DISABLED exactly as after a saved disable: no bar reaches its code.

**Exits and protective orders:** 138 cells on both trees; 122 identical at the broker. Twelve lose an opening. Four are the strategy's own SELL after the disable and an edit of its entry: the base was RUNNING again and its SELL closed 7 BHP; the trunk stays DISABLED and the time exit sells the same shares three bars later. Time exit, broker stop and operator close are identical everywhere. Accepted by "until it lands" and "last instruction per strategy wins".

**Not built / handed back:** a restart before the disable landed forgets it. An ENABLE that could not be saved is not retried (RUNNING in this process, undone by a reload or a restart); should it be?

**Tests:** `tests/test_runtime_disable_retry.py`, `tests/test_runtime_disable_retry_exits.py`, `tests/test_runtime_disable_not_saved.py`.

## The owner's decisions: exits and protection; position reads and quotes; proposals, approval and roles (D33 to D94)

Every statement below was read on `reconcile/trial` (tip 829fd8d9). All fifteen units are on the trunk. D33 carries
tests only. D45, D74 and D84 are on the trunk with part of their brief not built; that part is listed under each.
"Decision N" is row N of the owner's decisions of 2026-12-13.

### D33 - An exit whose position shrank is placed as requested (tests only)

- **Defect / decision:** BUG-04, NOT repaired. Decision 3 ("an exit sent after its position has shrunk"): place as requested, correct the execution contract's text. No production line changed.
- **Pinned:** `tests/test_coordination_cancel_step.py::test_as_decided_an_exit_keeps_the_size_it_was_asked_for_when_its_own_stop_fills_around_the_cancel` (12 cases, approve and direct door, 100 long and 60 short) replaces twelve strict xfails: when the owner's stop fills while coordination reads the reservation journal, or answers its cancel with `Filled` while the position feed lags, one MKT order goes out for the full quantity and the excess opens the other side ungated. Where coordination reads a position that has caught up, the exit is cut to it or refused `UNKNOWN`.
- **Open:** the same windows through `protect` (a new stop left resting over a flat position; probe only, no test) - does decision 3 cover a protective order?; a stop that part-fills while the feed lags; a resumed close re-sending its recorded quantity.

### D34 - `mmr close` may only reduce

**Defects:** BUG-03. Decision 25: close tells the server it may only reduce (one optional RPC argument); `sell --quantity` keeps its meaning.

**What was wrong:** with `require_proposal_approval` off, a close was handed to the server free to open. One whose position had gone by the time the server read it under the order lock (its stop filled, a second close landed) passed the opening gates and opened the other side; one whose position had shrunk sent the rest as an opening. Measured: with the server's positions read empty just after a connect, a close of 100 went out as `MKT SELL 100 [opening]`.

**What the system does now:**
- `TraderServiceApi.place_order_simple(reduce_only=False)`: any truthy value withholds the authority to open, in both configurations. It is not passed to the Trader, adds no position read and is not part of an intent's fingerprint.
- `MMR.close_position` sends `reduce_only=True`; `buy` / `sell` do not. Under the order lock the server places what reduces the position it reads there and no opening part.
- Part placed: a success whose `notes` lead with `N of M were still held and are being closed; the rest was not sent: close only reduces` (`close-all-positions` prints it under the row). Nothing placed: a failure with `not_submitted`, `<symbol> is no longer held (or the trader could not read the position): nothing was sent. The trader answered: ...`.
- A trader_service that does not know the argument answers `never_sent`: `this trader_service does not know reduce-only close; restart it on the current code, or use mmr sell X --quantity N --market`. No retry without the argument.

**Newly refused or reported:** with the requirement off (already refused with it on): a close whose position is gone or on the other side, or sent while the server's positions read is empty. The note is new in both configurations.

**Exits and protective orders:** 22 scenarios x requirement off / on, both trees. The requirement-on cells and every `sell` cell are identical. Eight `close` cells with the requirement off differ: the opening rest of a shrunk close is not sent (its reduction is placed as before); a close whose position is gone, reversed or unread sends nothing and cancels no stop. Accepted by "close tells the server it may only reduce".

**Not built / handed back:** nothing stopped. Left as they are: a partly placed close still prints `submitted` with the requested size (only the note says N of M); under an empty read `close-all-positions` still cancels every working order first and then closes nothing.

**Tests:** `tests/test_close_reduce_only.py`, `tests/test_close_reduce_only_exit_differential.py`, `tests/test_stale_portfolio_row_at_the_broker.py`, `tests/test_helper_exits_at_the_order_entry.py`.

**Checks owed on the paper account:** restart trader_service before the host CLI is used for `close`; then `mmr close <a held symbol> --quantity 1 --yes` should answer `submitted`.

### D43 - The gate's order-history reads leave the event loop, under a 2 s deadline

**Defects:** BUG-68. Decision 16a, in part: history reads under a 2 s deadline, an open refused if missed.

**What was wrong:** the risk gate read the hour's submissions and the day's opening turnover from the event store on the trader's event loop. While another process held the database file the store retried for 55-110 s with the loop blocked: no exit placed, no pulse written.

**What the system does now:**
- On both order paths the two reads run in one worker thread the gate owns, each under `RiskGate.HISTORY_READ_DEADLINE_S` (2.0 s). They stay lazy; nothing a previous order read is reused.
- A read that fails or is late does not approve: `order_rate` or `daily_turnover` is `unevaluable:order-history` and the opening is refused. An exit never reaches the gate.
- On the direct path that refusal writes no `RISK_GATE_REJECTED` row: the row is a write to the database whose read was just given up on, awaited under the order lock. Written there, it makes an exit queued behind a direct opening wait a second retry budget (store retrying 80 s: 160 s with the row, 80 s before, 2.0 s as built). The refusal is in the reply and in two WARNING lines.

**Newly refused or reported:** an opening whose order-history read fails or is not back within 2 s.

**Exits and protective orders:** 52 tests on both trees. Exits sent after the opening was answered are identical in the states readable / fails / held. With the database held past the retry budget and a direct opening asked in the same instant, seven exits (plain, partial, cover, reduction half, a strategy's close, a close beside the caller's stop, a protective stop) have identical content and are sent sooner. Accepted by "history reads under a 2 s deadline (an open refused if missed)".

**Not built / handed back:**
- `RiskGate.evaluate` called synchronously still raises on a failed read (no order path calls it so); the strict xfail in `tests/invariants/test_unreadable_order_history.py` stays. May the characterization test that requires the exception be revised?
- An exit behind a direct opening refused for another reason (filter, concentration input, a history that was read, approver tier) while the database is held still waits out the store's retry for that refusal's row; three strict xfails in `tests/test_refusal_audit_wait.py` stand.
- Revised though not named by the brief: `tests/test_refusal_audit_wait.py::test_a_refusal_hands_one_job_to_a_worker_thread_and_it_is_the_row[the approver tier]` (two jobs: the read, then the row).

**Tests:** `tests/test_gate_history_off_loop.py`, `tests/test_exits_while_the_order_history_cannot_be_read.py`, `tests/test_event_loop_heartbeat_under_storage.py`, `tests/test_no_storage_on_event_loop.py`, `tests/test_placement_await_budget.py`.

### D45 - A proposal that reduces a held position asks for no quote

**Defects:** BUG-99, the record call, half of it. Decision 16a, in part: "opening proposal stores its own instrument's quote", and as put to the owner "a reducing one asks for none". Only the second is built.

**What was wrong:** `MMR.propose` asked for a quote to store with every proposal, a close included, and waited for it. Measured: a SELL 100 against a long of 100 asked for its quote, the cover of a short option asked for its namesake stock's, and a strategy's close through the executor made one snapshot call.

**What the system does now:**
- When the SDK's own position read says the entry is a SELL against a long or a BUY against a short, `propose` makes no snapshot request for the record, stores no `metadata['snapshot']` and returns `None` as the snapshot - any size, with or without exit legs, with market data dark.
- Flat, same side and an unreadable read ask as before. A snapshot taken earlier in the call (the sizer's, the leg check's) is still the one stored.
- A MARKET reduction stated in shares stores no `leverage_estimate` (no price without the quote); one with a limit price keeps it.

**Newly refused or reported:** nothing. In the `propose` JSON `snapshot` is null for a reducing proposal, and `leverage` too for a MARKET entry stated in quantity.

**Exits and protective orders:** twelve closes on both trees (plain, pinned, partial, beside the operator's stop, larger than the long, limit, with a stop leg, data dark, covers of a short option, future and pair): orders, cancels and stored proposals identical; only the quote request during `propose` differs. A strategy's close: the same cancel and SELL, no snapshot call. Accepted by "a reducing one asks for none".

**Not built / handed back:**
- An opening proposal for an option or a future still stores the quote of the stock with its symbol, or none; the BUG-99 strict xfails in `tests/test_propose_quote_identity.py` stand. Built, it made a future, an option on a future and a pair wait for a quote where none is asked today, also in front of an exit `propose` cannot see as one (12 cases of `tests/test_exits_propose_cannot_see.py` fail). May such a proposal wait for its own quote, or should the stored quote change only where one is already asked?
- A position-crossing entry counts as a reduction here: no quote in its record and, as a MARKET entry in shares, no estimate.

**Tests:** `tests/test_propose_reducing_asks_no_quote.py`.

### D50 - `to-market` on an order that has ended is refused

**Defects:** BUG-32. Decision 39: refuse both, also when the re-issue would reduce a position.

**What was wrong:** `MMR.to_market` never checked that the order was still working. For an ended order the cancel "succeeded" and a market order went out for what it had left: a cancelled SELL 50 came back as a live market SELL 50 and displaced its owner's working stop. Typed twice, the command sent the same shares to market twice. A dead SELL whose position had been closed since came back as a new short.

**What the system does now:**
- An order whose status at the SDK's first read is `Cancelled`, `ApiCancelled`, `Inactive` or `Filled` is not converted, whatever the conversion would do to the position: the read of the book is the only RPC; nothing is cancelled or placed.
- The reply is `SuccessFail.never_sent`: `Order #N has already ended (status S): there is no order left to convert to market. Nothing was cancelled or placed. mmr close SYMBOL --conid ID is the command that exits a position now.`
- Every other order is handled as before: one that ends between the first look and the cancel is still replaced for what it left; `PendingCancel` is not an ended status; a market order is still answered "already a market order".

**Newly refused or reported:** the command on an ended order; nothing else.

**Exits and protective orders:** 39 scenarios on both trees through the real SDK, handlers, Trader and a staged broker. 23 identical (every conversion of a working order; nine other exits made beside a dead order). 16 differ one way: the re-issue of an ended reducing order is not sent and the owner's stop is not cancelled by it ("also when the re-issue would reduce a position"); re-issues that opened exposure are not sent; a cancel request for an ended order is not sent. After the refusal the position's stop is still working and `close` exits the position.

**Not built / handed back:** nothing stopped. Left as it is: converting a WORKING entry whose stop leg was cancelled by hand places a new stop at the dead leg's price; `mmr cancel N` of a dead order printed `Cancelled order N` when this unit was built; unit C32 has since changed that answer.

**Tests:** `tests/test_to_market_ended_orders.py`, `tests/test_to_market_at_the_broker.py`, `tests/test_to_market_machine.py`.

### D52 - Five IB notices leave a new order alive

**Defects:** BUG-43, the rest. Decision 48: 404, 481, 10233, 131 and 10018 are notices; 110 and 321 stay rejections when the order never worked; 105, 329, 434, 492 and other 399 texts keep their verdict.

**What was wrong:** ib_async 3 keeps an order that draws one of its warning codes live and marks it `ValidationError`; MMR read that as a rejection when the order had not yet reported a working status. Measured: `protect` replaced a stop with a trailing stop that drew 404; the answer was `IB REJECTED`, the old stop was put back, and that restore cancelled the live replacement.

**What the system does now:**
- `ib_informational.is_live_order_notice` is True for the five whatever the text (`LIVE_ORDER_NOTICE_CODES`); `ib_log_level` gives them WARNING; `IBHistoryWorker` no longer counts one as a failed request.
- A new protective order, or an exit MMR puts back, whose only broker messages are notices is UNCONFIRMED until IB reports it working or ends it, or the 4 s acceptance wait ends, and is then kept.

**Newly refused or reported:** nothing refused. The five no longer reach `errors_<ts>.log`. The old stop is no longer put back over a live replacement.

**Exits and protective orders:** 119 scenarios on both trees: 44 identical, 75 differ, each behind one of the five and each what both trees already do behind 2109. Kept instead of rejected: decision 48. Consequences the answer does not name:
- a protective placement that draws a notice and then hears nothing holds the account's order lock for one 4 s wait per order (4.1 / 8.2 / 11.7 s against 0.1-0.3 s). A request queued behind it is judged against the position when the lock frees: at 60 a sell of 100 goes out as 60, the rest refused or sent as an opening; with the position gone the direct order sends nothing and an approved close goes out as an opening beside the kept stop;
- a cancel of the replacement confirmed after the wait leaves nothing working (before: the old stop back);
- a kept order IB ends later is not replaced;
- a replacement whose execution receipt precedes its first status reads `IB REJECTED (ValidationError: Fill N@P)` and the old stop is put back at its old size, over 70 held or over a flat position.

**Not built / handed back:** nothing stopped; the four consequences are with the owner.

**Tests:** `tests/test_decision_48_differential.py`, `tests/test_live_order_notice.py`, `tests/test_acceptance_real_wrapper.py`, `tests/test_ib_error_logging.py`.

**Checks owed on the paper account:** read-only, before live: what IB sends after each of the five on a new STP or TRAIL (when a working status follows, the size after 481, the order of a first fill's status and receipt).

### D54 - A working stop that can no longer be planned is left alone, and a shortfall is said at ERROR

**Defects:** none in the register; a state handed back by the earlier stop-plan repair. Decision 60: report (ERROR naming covered against held), leave the stop.

**What was wrong:** when no cent price lies strictly between zero and the entry cost at `MMR_PROTECTIVE_STOP_PCT` while a stop of the holding is still working, the executor returned and said nothing, also when the stop covered part of the holding. Measured: 140 @ 0.011 with a stop @ 0.01, then an add of 140 @ 0.010 (280 @ 0.0105): three passes wrote nothing at WARNING or above.

**What the system does now:**
- The stop is left as it is: nothing cancelled, placed or re-sized; every pass still retries.
- When what the holding's own working stops still cover (quantity minus filled, summed) differs from the quantity attributed to the holding, less or more, one ERROR: `auto-executor: the protective stop of <strategy> conId <n> covers <c> of <h> held and cannot be re-sized: no stop price strictly between 0 and the entry cost <cost> exists at a stop distance of <p>% (MMR_PROTECTIVE_STOP_PCT); working stop order(s) <ids> left as they are`. Once per (strategy, instrument, ownership epoch, stop distance, covered, held) per process.
- A stop that covers the whole holding: nothing is said. An unknown owned cost, or a plan that is None because of the position read, stays as quiet as it was. A percentage that can be priced again re-sizes the stop on the next pass.

**Newly refused or reported:** the one ERROR; nothing refused.

**Exits and protective orders:** 88 scenarios on both trees (real executor over the model broker; the real SDK and Trader; operator exits): every order, call, journal row and loud line identical except the new line. No difference.

**Not built / handed back:**
- A stop that covers all the holding is attributed while the ACCOUNT holds less (140 attributed, 40 held after a sale outside MMR) stays at 140 and nothing is said; pinned as today's behaviour. Should the account's quantity be compared too?
- "Held" is the attributed quantity: with 280 attributed, 140 in the account and a stop of 140 the line reads `covers 140.0 of 280.0 held` although every share in the account is covered.
- A stop the trader reports with status `Unknown` is not counted as working. The line repeats at every strategy_service start while the state lasts.

**Tests:** `tests/test_executor_stop_coverage_report.py`, `tests/test_executor_stop_coverage_report_exits.py`, `tests/test_executor_unpriceable_stop.py`.

### D55 - A deferral the executor predicted is examined again on a fresh read

**Defects:** BUG-121. Decision 67: executor-predicted deferrals re-examined on a fresh complete read; trader-issued deferrals keep the wait.

**What was wrong:** the executor predicts the trader's `DEFERRED` verdict from the account position it reads. Predicted between a fill and its position report (the account still read 7, all reserved by another strategy's stop), the close waited for as long as the named order kept working, although the account held 147 and the trader would have placed the exit. Measured: still WAITING thirty hours later.

**What the system does now:**
- The intent journal records who made a deferral (`deferred_predicted`); an older row is the executor's own when its reason ends `(predicted before cancelling own protection)`.
- A predicted deferral is examined again at every due retry on a complete position read and order snapshot. While one foreign working order covers the position it waits. Once the foreign working orders, added up, no longer reserve the whole account position, the close goes to the trader on its ordinary path. An incomplete read waits.
- A close released while the order its prediction named still works records the deferral it left (`deferred_ahead_of`) and leaves no later than before: at the first pass that sees that order not working, whatever a trader verdict names and whether or not its backoff has run. A release that cannot be journaled is not made.
- Only a close that still has shares to sell is examined again. A trader-issued deferral keeps its wait.

**Newly refused or reported:** nothing. Newly sent: the exit of a predicted deferral whose foreign orders no longer reserve the position, beginning with the cancel of the holding's own stop.

**Exits and protective orders:** 15 real-stack and 29 model sequences on both trees. Identical where the old rule held; the differences are the releases the decision asks for ("re-examined on a fresh complete read").

**Not built / handed back:**
- No single foreign order covers the position and together they reserve all of it: the old wait stands. BUG-121 stays open there when those orders are one blocking OCA group (the executor cannot see OCA fields).
- After a release the trader defers on capacity the executor cannot see, the holding's stop has been cancelled for the attempt and the trader may refuse to re-place it. Should the trader be asked before the stop is cancelled?
- A released close can be cut by the trader's clamp: SELL 20 of 40 now and 20 when the operator's order ends, where one SELL 40 went out later; the other 20 have no stop meanwhile.

**Tests:** `tests/test_executor_deferral_origin.py`, `tests/test_executor_deferral_exits.py`, `tests/test_executor_holding_scenarios.py`, `tests/test_executor_lifecycle_machine.py`.

### D67 - A remembered position row with no size is unknown when an opening is valued

**Defects:** BUG-155 repaired; BUG-146 (a row whose size is IBKR's unset sentinel is believed as a long) stays pinned. Decision 72: opening side only; the sentinel row stays pinned.

**What was wrong:** a position row that states no size was read as 0.0, so an add to a holding of unknown size was valued as if nothing were held: a BUY worth 1,000 beside a holding of 1,000 left 11,000 of exposure with the size stated and 1,000 with it missing. The state exists before a connection's first positions sync, or when the live read raises and the cache answers.

**What the system does now:**
- The concentration input of an opening is read by `Trader._opening_position_read` (pure rule `gate_valuation.opening_position`). A row of the instrument with no size makes the exposure NaN and the gate refuses the opening (`aggregate position could not be valued`), as a failed read already did.
- The exit classifier's reader (`_signed_position`) is unchanged: it still reads such a row as flat.
- The working-order book is read beside such a row exactly when it was before, so an unreadable book still refuses the opening; for a currency pair, whose concentration is not checked, that is the only refusal in that state.

**Newly refused or reported:** an opening, or the opening half of a crossing order, in an instrument whose remembered row states no size. A WARNING `could not read broker positions to value an opening order` when that read raises.

**Exits and protective orders:** 1,276 stock scenarios and 32 currency-pair cells on both trees. Every classified exit and cancel is identical. 137 differ, each an order the server classified as OPENING beside a size-less row, now refused - among them a SELL of a real holding that the classifier reads as flat in that state (an opening to the server before and after; placed before). Accepted by "a row with no size is unknown for opens". For the executor: its close in that state cancels its stop, is refused and retried with backoff, and the stop cannot be re-placed until a read states the size; then the close goes out as an exit.

**Not built / handed back:** nothing stopped. Unchanged and pinned: an opening currency-pair order whose position READ FAILS is placed on both paths whatever the working-order book says.

**Tests:** `tests/test_opening_position.py`, `tests/test_opening_position_order_paths.py`, `tests/test_opening_position_executor.py`, `tests/test_portfolio_summary_source.py`.

### D71 - A fill is applied even when its exit rule cannot be kept

**Defects:** BUG-08, BUG-40. Decision 8: no order refused; when the rule cannot be stored at `apply_fill`, store none and log an ERROR; the holding loses its time exit and keeps its stop, the strategy's SELL and `mmr close`.

**What was wrong:** `max_hold_bars` was validated nowhere. A value the BIGINT column cannot take (`[20]` from a trailing comma, `'abc'`, a mapping) was proposed, approved and filled; then the statement that applies the fill raised on every pass: the broker held the shares, no holding was recorded, no stop was placed, every management pass and restart raised. A `close_by_time` with a timezone was recorded, and every later time-exit check raised.

**What the system does now:**
- `AutoExecState.apply_fill` decides both fields before its transaction, for an OPEN intent. `max_hold_bars`: None or a plain integer inside 64 bits is itself; anything else is put to the store (`SELECT CAST(? AS BIGINT)`) and its answer is stored, so what stored before stores the same; a conversion or range error means none; any other error propagates and the fill is applied on a later pass.
- `close_by_time` (`auto_executor.kept_close_by_time`): a time of day without a timezone is kept as given; a timezone, or no time of day, means none.
- Each field is decided by itself. For a pyramid add the add's rule replaces the stack's, a field that cannot be kept included.
- The fill is applied either way: holding, cost evidence and checkpoint recorded, stop placed.

**Newly refused or reported:** nothing refused. One ERROR per intent: `auto-executor: <strategy> conId <n> intent <id>: max_hold_bars=[20] is not a whole number of bars the store accepts; the holding is recorded WITHOUT that time exit; its stop, the strategy's SELL and mmr close remain`.

**Exits and protective orders:** five exits x seven entry rules on both trees: 25 identical; 10 differ, all for bar counts that could not be stored, where the holding and its stop now exist. The strategy's SELL and the operator's close go out (before: nothing); `mmr sell 104` of an account holding 104 goes out as SELL 100, the strategy's 4 staying under its stop (before: SELL 104). Accepted by "keeps stop / strategy SELL / mmr close".

**Not built / handed back:**
- Rows already stored with an unreadable `close_by_time` still break `open_position` / `ownership_snapshot` for every holding.
- `kept_close_by_time` is a contract no symbolic pass runs (CrossHair cannot import `auto_executor.py`; it is in `_CROSSHAIR_EXCLUSIONS`).
- On an early-close day a `close_by_time` with a timezone used to fire; such a holding now has no time exit.

**Tests:** `tests/test_exit_rule_kept_or_none.py`, `tests/test_exit_rule_record_exits_at_the_broker.py`, `tests/test_executor_entry_over_unseen_short.py`.

**Checks owed on the paper account:** before deploying, read-only in the live and paper trading databases: `SELECT strategy, conid, close_by_time FROM auto_exec_positions WHERE status='OPEN'`, each value through `kept_close_by_time`.

### D74 - Every attributed holding has its own exit feed

**Defects:** the dependency behind BUG-22: a holding's feed came from the deployment that happened to be loaded, or from another strategy's subscription. Decision 58, first half: "every attributed holding gets its own exit feed and history backfill". Only the feed is built.

**What was wrong:** the feed was asked for the managed contexts alone, by the reconcile pass alone, and not at all after a configuration that could not be reloaded. Measured: a holding with recorded policy whose YAML entry was gone had its feed asked 120 or 330 s after a start; a retired strategy's adopted holding after a trader restart got no order.

**What the system does now:**
- `StrategyRuntime._restore_exit_feeds` asks trader_service to publish the conId of every holding the executor attributes to a strategy, by the exact catalogue row or not at all, whether or not a context exists or its strategy is loaded: at the start of the service, before the strategies' subscriptions and the history backfill, and on every reconcile pass, one whose configuration reload failed included. Once per conId per trader process.
- A holding with no recorded exit policy and no loaded strategy is fed, and its time exit is still deferred with the existing ERROR.

**Newly refused or reported:** `could not restore exit feed for <strategy> conId <n>: <cause>` is one ERROR per (conId, cause), no traceback, retried every pass; `could not read the attributed holdings to restore their exit feeds: <cause>` once per cause. One more market-data line per holding whose instrument no loaded strategy subscribes.

**Exits and protective orders:** every difference is an exit that was late or absent: the time exit at second 180 after a start (300 / 480 before), also beside a working broker stop; the retired strategy's holding sold; the time exit and the strategy's own SELL after a trader restart during a failed reload. Operator closes and a start with the strategy loaded are identical. Accepted by "every attributed holding gets its own exit feed".

**Not built / handed back:**
- A holding has NO history backfill of its own. Built, it made a loaded strategy's own SELL later (second 370 against 250; 560 against 410): the backfill is one serial lane. A lane of its own for holdings, or a bounded delay the owner accepts? The bars of a downtime count towards `max_hold_bars` only where a loaded strategy's backfill fetches them.

**Tests:** `tests/test_runtime_holding_feeds.py`, `tests/test_runtime_holding_feeds_exits.py`.

**Checks owed on the paper account:** restart strategy_service with a holding whose entry was removed from `strategy_runtime.yaml`: one publish request for its conId at start, no `could not restore exit feed` ERROR.

### D80 - The role gate is an allow-list, asked before the container proxy

**Defects:** BUG-49, BUG-74. Decision 13: roles are an allow-list checked before the container proxy and forwarded; the proposer really loses approve; cancel / close / protect stay.

**What was wrong:** the gate was a deny-list: `strategies deploy` / `undeploy`, filter and session writes, fill annotation, `to-market`, `risk` with a limit and any command it had never heard of passed for every role. On a Docker host a DB-backed command was re-run in the container before the gate was asked and ran there as operator: `MMR_ROLE=proposer mmr approve 3` approved.

**What the system does now:**
- Every (command, sub-action) of the parser has one row in `mmr_cli._ROLE_TABLE`; a test holds the table to the parser both ways. `proposer`: reads, local research, propose, reject and `proposals expire`, and cancel / cancel-all / close / close-all-positions / protect. `approver`: the same with approve in place of propose.
- A command or sub-action with no row is refused to a restricted role; an unknown role is refused everything; the operator is asked nothing. `risk` is a read only with no option set, `restore-ack` only as a bare `--status`.
- `main()` asks the gate before the proxy: a refused command starts no docker process and builds no SDK object. An allowed DB-backed command is exec'd with `-e MMR_ROLE` (the name only) and runs in the container as that role. `MMR_APPROVER_KEY` is never forwarded.

**Newly refused or reported:** to both roles everywhere: `strategies deploy` / `undeploy` / `exclude-fill` / `include-fill`, `risk` with a limit, `filter deny | allow | remove | reset | set`, `session set | reset`, `to-market`, anything without a row. On a Docker host also: `approve` to the proposer (a closing proposal included), `propose` to the approver, `strategies enable | disable | reload | adopt | resolve-intent` to both, every DB-backed command to an unrecognised role. Operator-only refusals give one generic reason.

**Exits and protective orders:** 22 scenarios x three roles on both trees. Close (plain, partial, cover, beside a stop, a strategy's holding), close-all, protect, cancel and cancel-all are identical for every role. Differences: `to-market` of a resting exit refused to both roles ("both roles lose ... to-market"); on a Docker host `approve` of a closing proposal by the proposer ("proposer really loses approve") and `strategies disable` / `adopt` by either role.

**Not built / handed back:** `reject --approved` and `proposals settle` have no row: neither exists in the parser. `reject` is a RETIRE row, so a flag added to it without its own rule would be open to both roles.

**Tests:** `tests/test_cli_role_surface.py`, `tests/test_role_gate_before_proxy.py`, `tests/test_role_gate.py`, `tests/test_exits_under_the_role_gate.py`.

### D81 - The helpers run each command with the environment as it is at the call

**Defects:** BUG-101. Decision 13, the helpers: the role is forwarded into the container and by the helpers.

**What was wrong:** `mmr_helpers` named the `MMR_*` variables of the call-time environment for `docker exec -e` but ran the client with a copy of the environment taken when the module was imported. A role set after the skill was loaded reached neither the host CLI nor the container, and the command ran as operator.

**What the system does now:** every helper subprocess gets the environment as it is when the helper is called, plus `PYTHONDONTWRITEBYTECODE` and `NO_COLOR`, through one function, `_child_env()`; there is no module-level copy. The role is judged as it is at the call, in host and container mode.

**Newly refused or reported:** through a helper, any command the role in force at the call forbids when that role was taken after the skill was loaded. For a proposer or approver: approve (proposer), buy, sell, option orders, resize, to-market, strategy control; cancel / close / protect are sent. For a value the gate does not recognise (a misspelt role): every command, cancel, cancel-all, close, close-all-positions and protect included; before, that session ran everything as operator.

**Exits and protective orders:** twelve exits plus approve and to-market, sixteen pairs of (role at load, role at call), both modes, both trees. No order's content differs. (1) Refused where sent, under a proposer's or approver's role at the call: exits typed as an order, to-market, approve to the proposer (decision 13). (2) Refused where sent under an unrecognised role at the call, cancel / close / protect included (six cells): accepted as "an allow-list ... forwarded" - a reading, since the answer also says "cancel/close/protect stay" with no role named. (3) Sent where refused: a load-time role removed or relaxed no longer binds.

**Not built / handed back:** should a mistyped `MMR_ROLE` still be allowed the de-riskers? That is the gate's fail-closed arm in `mmr_cli._role_allows`, not the helpers.

**Tests:** `tests/test_helper_exits_with_a_role_taken_after_load.py`, `tests/test_helper_env_at_the_call.py`, `tests/test_helper_env_forwarding.py`, `tests/test_helper_vendor_programs_run.py`.

### D84 - A multiplier that is not a positive number values nothing; the blank-field refusal is built and not in force

**Defects:** BUG-27, in part. Decision 26, second sentence: interim refusals for blank filter fields and unusable multipliers.

**What was wrong:** a stock contract sent with multiplier `'0'` was valued at nothing (concentration `skipped:zero-notional`) and an opening of half the account was placed under a 10% cap. A contract with a blank symbol and type passes every deny rule. Only a raw RPC peer can send either.

**What the system does now:**
- `TradeExecutioner._multiplier`: a stated multiplier that is `'0'`, negative, infinite, NaN or not a number is read as NaN. An opening valued with it is not evaluable and is refused, on both order paths and at the approver tier. A blank multiplier keeps its reading (1.0 for a stock, NaN for OPT / FUT / FOP). Only `'0'` changes an outcome; the others were already not evaluable.
- `trading_filter.unreadable_identity` and `RiskGate.check_instrument(..., opening=True)` exist: a reason exactly when a kind of rule is configured and its field is blank (symbol, security type, listing venue; a router is not a venue). NO order path passes `opening=True`, so nothing is refused by it.

**Newly refused or reported:** an opening whose contract states the multiplier `'0'` or `'0.0'`, the opening half of a position-crossing order included; its reduction is still placed.

**Exits and protective orders:** 134 exit cases (plain, partial, cover, reduction half, a strategy's close, a close beside the caller's own stop; eleven contract states, both paths) pass unchanged on both trees, and nineteen exits on the real stack with every multiplier stated as `'0'` and `'-1'` are identical frame by frame. No difference.

**Not built / handed back:**
- The two opening call sites do not pass `opening=True`; the strict xfail on `tests/invariants/test_trading_filter_properties.py::test_an_open_in_a_denied_instrument_is_refused_however_little_the_contract_says` stays. Wiring it fails tests the brief does not name: a static pin of the four `check_instrument` arguments, a fake gate in `tests/test_executioner.py`, and 15 ids of `tests/invariants/test_gates_both_paths.py` that require a venue refusal to mention "exchange". Reword the venue reason, or revise the two spec states?
- Once wired, an SDK-built opening option order (routed SMART, no primary exchange in the test catalogue) would be refused under any venue rule.

**Tests:** `tests/test_unusable_multiplier.py`, `tests/test_filter_unreadable_identity.py`, `tests/test_exits_when_the_contract_states_little.py`, `tests/test_gate_inputs_order_path.py`.

**Checks owed on the paper account:** before the wiring lands: what IB contract details report as `primaryExchange` for a US equity option, and whether the deployed `trading_filters.yaml` has a venue rule.

### D94 - The loop skill's `auto_approve` and `max_proposals_per_cycle` are deleted

**Defects:** none (gap G89). Decision 53: delete both keys and the document line.

**What was wrong:** `auto_approve` was read by no code; `max_proposals_per_cycle` only put a number into the cycle prompt. Both were documented under "Safety" as if they acted.

**What the system does now:** `loop_engine.DEFAULT_CONFIG` holds neither key, the cycle state has no `proposals_this_cycle`, and the cycle prompt's third phase is headed `## PHASE 3: PROPOSE` with no number: the model is no longer told a per-cycle maximum of proposals. A configuration that still carries either key is ignored like any unknown key. `skills/mmr-loop-skill/references/LOOP_CONFIG.md` lost its two rows and two example lines in the same commit.

**Newly refused or reported:** nothing.

**Exits and protective orders:** the loop engine places and cancels nothing; its position-monitor branch is unchanged. No difference.

**Not built / handed back:** `daily_pnl_alert_pct`, `risk_hhi_warning` and `compact_after_cycle` are still read by no code and still documented as if they acted (strict xfails kept); a saved configuration that carries a deleted key gets no notice. What keeps the loop from approving is the role (`MMR_ROLE=proposer`) and, with the approver tier on, the key - nothing in this configuration.

**Tests:** `tests/test_loop_engine_config.py`.

## The owner's decisions: catalogue, routing and the command line; restore, backup, the rebalancer and exchange rates (D99 to D133)

Every statement below was read on `reconcile/trial` (tip 829fd8d9). All thirteen units are on the trunk; three of them
carry tests only (D109, D129, D133).

### D109 - An auto-sized option, future or pair proposal sized on its own quote: NOT built, today's sizing pinned

- **Defects / decision:** BUG-99 (sizing half); decision 41 ("Its own quote; the sizing result says no volatility data was used"). The change was built and withdrawn: `trader/sdk.py` is unchanged, and an unsized option, future or pair proposal is still sized on the quote of the stock that carries its symbol, or on none.
- **Not built / handed back:** under the shipped `config_defaults/position_sizing.yaml`, own-quote sizing ends below the 500 minimum on every account under about 167,000 at confidence 0. On a 100,000 account SELL 12 against 500 long options, SELL 2 against 100 long futures and BUY 3 covering a short beside the operator's stop are sent today and would have been stored unsized and not sent. The decision accepts a change of size, not an exit that is no longer sent. Open: store such an exit unsized and say so; or own quote without the spread penalty and minimum zeroing a non-stock proposal; or leave it.
- **Tests:** `tests/test_unsized_non_stock_exits_under_the_shipped_sizing.py` (eight unsized exits are sized and sent under the shipped configuration; a rebuild of decision 41 fails it).

### D110 - The protective stop is priced on the instrument's minimum tick where that is coarser than a cent

**Defects:** BUG-111. Decision 34 (stops on options and futures "once the stop plan takes the increment as an argument"): this is the price-grid half only; which holdings the executor protects is unchanged.

**What was wrong:** the stop was priced on a one-cent grid whatever the instrument. An entry of 5001.25 at 8% planned 4601.15 where the tick is 0.25; 123.40 planned 113.52 on a 0.1 grid. IB rejects such a stop and the holding has none.

**What the system does now:**
- `protective_stop_plan(..., tick=None)`. No tick, an unreadable one, or a cent or finer: the cent plan, to the bit. A finite tick above 0.01: the largest multiple of it at or below `avg_cost x (1 - pct/100)` and strictly below entry (4601.0, 113.5). The quantity never depends on the tick.
- `AutoExecutor._stop_increment(conid)` is the `minTick` of the conId's catalogue row when that is a finite number above 0.01, otherwise None, never an exception. It is read where a stop is about to be placed; nothing is remembered.
- A tick finer than a cent is not used: `minTick` is the smallest increment of the price bands, not the one at the stop's price. A working stop is never re-priced.

**Newly refused or reported:** nothing refused. The `protective stop placed` line ends `, priced on the instrument's minimum tick of T`. An entry at or under one coarse tick gets no stop and one WARNING per holding (`no multiple of the instrument's minimum tick T lies strictly between 0 and the entry cost ...`); every pass retries, without backoff.

**Exits and protective orders:** ten kinds of exit x eight catalogue states: exit orders identical in all 80. Differences: one conId lookup before each stop placement; the stop's price where the cent price is off a coarse grid ("once the stop plan takes the increment as an argument"); no stop sent for an entry at or under one tick, where a price IB rejects was sent.

**Not built / handed back:**
- Is any roster row's stored `minTick` above 0.01, or wrong? Not read; such a row changes that holding's next stop price.
- After an add that leaves the entry at or under one coarse tick the old stop is cancelled and nothing replaces it (before: a replacement IB rejects). Should the tick plan be asked before the cancel?
- The mutation floor of `protective_stop.py` is not re-recorded; the docstring of `tests/invariants/test_stop_price_tick.py` still says "xfail: BUG-111".

**Tests:** `tests/test_executor_stop_increment.py`, `tests/test_executor_stop_tick_exits.py`, `tests/invariants/test_protective_stop.py`, `tests/invariants/test_stop_price_tick.py`.

**Checks owed on the paper account:** read the roster rows' `minTick` before this reaches the running stack.

### D113 - A resize is a trim only when the target lies between zero and the position

**Defects:** BUG-113, BUG-116, BUG-125, BUG-162. Decision 63: "Defer them: the trim rule stated as comparisons".

**What was wrong:** the rule was `held * target < 0 or abs(target) > abs(held)`, and both halves could lie. `abs()` of a numpy signed integer at its type's minimum is itself: a short of 100 asked for `np.int16(-32768)` sent BUY 32,668, and a flat position (a zero row) asked for `np.int8(-128)` sent BUY 128, minted exit-class. A product of two tiny numbers underflows to zero: long 1e-170 with target -1e-170 sent SELL 2e-170.

**What the system does now:** `resize_plan` answers TRIM exactly when `(held > 0 and 0 <= target < held) or (held < 0 and held < target <= 0)`: no product, no absolute value. A target equal to the position is UNCHANGED; everything else is DEFERRED. The contract's two harm clauses have no exemption left. For Python ints and floats the answer is the old one everywhere except the underflow corner.

**Newly refused or reported:** nothing refused. Newly DEFERRED with the existing text `DEFERRED: coordinated resize supports reductions; use a reviewed proposal to grow` (nothing sent): a target at a numpy signed integer's minimum against a short or a flat position, and a target through zero that an underflowing product hid.

**Exits and protective orders:** 38 exits made alone (closes, covers, exits beside our own stop, reduction halves, strategy closes, 18 resizes) are identical on both trees. Twelve resize requests that were answered with an order are deferred. Eight opened or crossed zero. Four reduced the position and no longer go out: short 100 to `np.int8(-128)` (BUY 28), short 20,000 to `np.int16(-32768)` (BUY 12,768), long 0.25 to -5e-324 (SELL 0.25) and its mirror - accepted by "Defer them" and "the trim rule stated as comparisons" (`mmr close` flattens a position). No working protective order is touched; a protected position asked for such a target is answered with the grow text.

**Not built / handed back:**
- The size of a trim with a 16- or 32-bit numpy float target is unchanged (long 2,051 with `np.float16(0.0)` plans SELL 2,052). Should it be exact?
- A numpy integer target inside the position sends its trim and the reply is `UNKNOWN: ... not JSON serializable`, as before.
- The mutation floor of `resize_plan.py` is not re-recorded.

**Tests:** `tests/test_resize_rule_exits_at_the_broker.py`, `tests/test_money_kernel.py`, `tests/test_resize_server.py`, `tests/invariants/test_resize_plan.py`.

### D114 - One rule for a stock or option that names no exchange

**Defects:** BUG-161. Decision 77: "US or USD via SMART, everything else to its listing exchange, everywhere".

**What was wrong:** a stock or option with `exchange=''` and a listing was routed by two rules. The placement chokepoint sent it SMART for its own list of eight US venues or a USD currency and otherwise to the listing; `Trader.routable_contract` (the RPC boundary's `_routed`, the emergency close) sent it SMART whatever the listing. The two named different venues in 48 of 276 cells (SEHK / HKD: SMART by one, SEHK by the other).

**What the system does now:** `ib_compat.blank_exchange_route(primary, currency)` is the one rule, called by both: SMART when the listing (upper-cased, stripped) is one of the fourteen `US_LISTING_VENUES` or the currency is exactly `'USD'`, otherwise the listing exchange. The chokepoint has no list of its own. Every other branch is unchanged: a contract that names an exchange, the US listing-route shape, CASH, a stock with no listing, and ETF / WAR / CFD / BOND / FUND at the resolver.

**Newly refused or reported:** nothing. An order that was sent is still sent; in two sets it names another venue, and the chokepoint's `routing ... via ...` line says which.

**Exits and protective orders:** eleven exits x six blank-exchange stocks and their named-route twins (132 scenarios): 110 identical in every field; 22 differ in `contract.exchange` alone. SEHK and ASX through the RPC entries, which route before the chokepoint: SMART becomes the listing exchange ("everything else to its listing exchange, everywhere"). NYSENAT and PINK handed to the chokepoint unrouted: the listing becomes SMART ("US ... via SMART ... everywhere"). No size, side, type, price, owner or cancel changed. The snapshot, depth, batch-snapshot and margin-preview requests follow the same route.

**Not built / handed back:**
- Does IB accept the direct route where it accepted SMART for a blank-exchange non-US listing? Not measured.
- A blank-exchange contract for a US venue outside the fourteen (MEMX, CBOE) with no currency now goes to that venue directly. No production caller builds one. Should the table grow?

**Tests:** `tests/test_route_agreement.py`, `tests/test_exits_on_a_contract_that_names_no_exchange.py`, `tests/test_protect_acceptance.py`.

**Checks owed on the paper account:** in an ASX session, one far-from-market DAY limit BUY of 1 share on a contract with `exchange=''` and `primaryExchange='ASX'`, cancelled at once. IB 200 or 10311 on it sends the decision back.

### D121 - The rebalancer refuses a broker book it cannot believe

**Defects:** BUG-18. Decision 44 (a, b): "refuse a non-number size and an incomplete position read".

**What was wrong:** the adapter read the book with `MMR.positions`, which answers a failed read from the trader's cache or as an empty frame. An empty frame is a flat book, and the whole journaled sleeve was planned again (the spec's case: BUY 25 AAPL and BUY 7 MSFT created). A size of NaN read as "IB shows none" and the name was bought again.

**What the system does now:**
- `SdkGateway.stock_positions` reads the trader's `execution_snapshot` and raises unless `positions_complete` is the boolean True (missing, False, None, `'true'`, 1 all refuse).
- A stock row whose size is not a finite number raises, naming the symbol and the value; judged per row, so two unreadable rows never sum to a readable one.
- The planner refuses on its own, whatever gateway handed the book over: a held or targeted name with a non-finite size. A name neither held nor targeted is ignored.
- A COMPLETE book is read as before: a name it does not list is "IB shows none - treated as flat" with its warning, for one name or all of them.
- Only stock rows of the snapshot's account count, summed per upper-cased symbol. The package no longer uses `MMR.positions`.

**Newly refused or reported:** `python -m trader.rebalance plan | propose | status | reconcile` (not `--offline`) answer `IB_UNREADABLE` while the position read is not complete (IB disconnected, account not confirmed, the request failed or timed out) or a stock position has no finite size; nothing is priced, proposed or journaled. The nightly `sleeve_upkeep` steps fail at that moment and the next run goes through. Each command makes one unscoped `execution_snapshot` request where it made a positions request.

**Exits and protective orders:** none on this path; the package cannot place, cancel or close. What is withheld is a plan, a batch of PENDING proposals, a status table or a journal write.

**Not built / handed back:**
- `plan` / `propose` of a sleeve with EXECUTED proposals show `JOURNAL_UNCONFIRMED` with `(IB_UNREADABLE: ...)` inside, because the journal check reads the book first. Should the bare code be shown?
- `trader/lowfreq_live/__main__.py::_ib_positions` still reads `MMR.positions()` and takes an empty frame for an empty book.

**Tests:** `tests/test_rebalance_unbelievable_book.py`, `tests/test_rebalance_gateway.py`, `tests/test_rebalance_price_source.py`, `tests/test_rebalance_holdings_clamp.py`, `tests/test_rebalance_allowlist.py`, `tests/invariants/test_rebalance_unreadable_book.py`.

**Checks owed on the paper account:** `python -m trader.rebalance status <sleeve> --json` must answer in steady state; `IB_UNREADABLE` there sends the decision back.

### D122 - The unset sentinel is never a price in the rebalancer

**Defects:** BUG-159. Decision 70: "sentinel = no price -> UNPRICEABLE".

**What was wrong:** `price_from_snapshot` read ib_async's unset value (`sys.float_info.max`, finite and positive) as a price, or as half of one: `{last: unset}` priced the name at 1.797e308, `{bid: 99, ask: unset, close: 90}` at 8.99e307. `floor(weight x capital / 1.797e308)` is zero target shares, so a held, still-targeted name was planned as a full SELL. No path is known by which a live snapshot delivers the sentinel.

**What the system does now:** a field holding the sentinel is no value, like -1, 0, NaN and a missing field; the next source in line is asked (last, else bid/ask midpoint, else close). A name with nothing else is None and refuses the plan as `UNPRICEABLE`. A fifth postcondition states that the result is None or a finite number above zero that is not the sentinel. A quote whose two real sides sum to infinity is priced at `bid + (ask - bid) / 2`; every other quote is still `(bid + ask) / 2`.

**Newly refused or reported:** `plan` / `propose` for a sleeve one of whose held or targeted names has only sentinel fields (before: sold in full, or silently not bought). Newly permitted: a normally sized order for a name whose `last` or one quote side is the sentinel beside a real price.

**Exits and protective orders:** none on this path. A refused plan withholds the batch's SELL proposals with the rest, as any `UNPRICEABLE` does.

**Not built / handed back:** the contract does not say that the result is one of the snapshot's own numbers; only tests hold that.

**Tests:** `tests/test_rebalance_price_source.py`, `tests/test_rebalance_contracts.py`.

### D123 - `plan` and `propose` refuse exactly when `reconcile` would journal something

**Defects:** BUG-124. Decision 70: "refuse exactly when a dry-run reconcile would insert a row (new read on the journal port)".

**What was wrong:** the journal check compared per-ticker sums of executions with per-ticker sums of the journal. A filled SELL that was not journaled could pass, and an unjournaled purchase and sale of one name that cancel always passed. The sleeve was then planned on an inventory it did not have (measured: SELL 40 AAA proposed of shares the sleeve did not own).

**What the system does now:**
- `check_journal_current` refuses `UNRECONCILED_EXECUTIONS` when a matched execution of the sleeve's EXECUTED proposals is not a row of THIS sleeve's journal, by execution id (`fills.unjournaled_fills`, `fills.missing_by_ticker`; the journal port gained the read `sleeve_fills`). The message lists each ticker with signed shares and the direction of the error: `+ is bought and not journaled: would be bought again`, `- is sold and not journaled: still counted as held`.
- `reconcile` (dry or not) reports the same list as `unjournaled`, and warns per ticker when an execution is in the journal under another sleeve's name (`put right by hand`).
- A journal holding rows no execution explains is not refused. `JOURNAL_UNCONFIRMED` and `ORDERS_WORKING` are unchanged, in the same order. `status` warns in the same words.

**Newly refused or reported:** live `plan` / `propose` (the nightly job's monthly dry-run plan included) for a sleeve with an unjournaled filled SELL, or an unjournaled round trip in one name, until `reconcile` is run. An execution journaled under another sleeve's name stays refused until put right by hand.

**Exits and protective orders:** none on this path; what is withheld is a batch of PENDING proposals.

**Not built / handed back:**
- `deal.safe` is not on the two new functions (`deal.ensure` only): the package's allow-list permits no other spelling. Should the allow-list be revised?
- An IB execution correction that arrives under a new execution id refuses until `reconcile` runs, and `reconcile` adds it beside the old row. Is that double count to be handled?
- `docs/MUTATION_REBALANCE.md` cites `reconcile_sleeve` mutants by number; the numbers have moved and the mutation run was not repeated.

**Tests:** `tests/test_rebalance_exact_journal_check.py`, `tests/test_rebalance_fills.py`, `tests/test_rebalance_orders_working.py`, `tests/test_rebalance_machine.py`, `tests/test_rebalance_static.py`, `tests/invariants/test_rebalance_journal_current.py`, `tests/invariants/test_rebalance_unfinished_orders.py`.

**Checks owed on the paper account:** `python -m trader.rebalance reconcile --sleeve <sleeve> --dry-run --json` must show an empty `unjournaled` list, or the sleeve's next `plan` refuses at once.

### D128 - Under the host-database override `mmr data backup` writes to `backups_host/`

**Defects:** BUG-108 (the half left pinned). Decision 52 (e): "host-override backup goes to backups_host/".

**What was wrong:** on a Docker install, `mmr data backup` run on the host with `MMR_ALLOW_HOST_DB=1` snapshotted the HOST-side database into `backups/`. That snapshot became `backups/latest` - what an empty container volume is seeded from - and its retention pruned the volume's own recovery points.

**What the system does now:** when the data directory carries the shadow marker and the command proceeds only because of the override, the snapshot goes to `~/.local/share/mmr/backups_host/`, with its own `latest` and its own retention. `backups/` is not read, written, pruned or created. The marker decides, never the variable: with no marker (inside the container, a non-Docker install) `backups/` is used as before whatever the variable says; with the marker and without exactly `MMR_ALLOW_HOST_DB=1` the refusal stands (exit 1, nothing written).

**Newly refused or reported:** nothing refused. Text output: one line naming `backups_host/` and saying `backups/latest` was not touched, for a complete and an incomplete snapshot. `--json`: `data.backup_dir` and `data.host_database: true`, present only under the override beside the marker.

**Exits and protective orders:** none; the command copies files and prints.

**Not built / handed back:** host snapshots written into `backups/` under the override before this change stay there, and `backups/latest` may name one. Nothing reads `backups_host/` for freshness.

**Tests:** `tests/test_backup_under_host_db_override.py`, `tests/test_backup_refuses_host_shadow.py`.

**Checks owed:** once at deployment, on the host: what `backups/latest` names (its label, or its manifest's instants against the container's nightly run).

### D129 - What restore refuses in its target: the by-name list stays

- **Defects / decision:** none; decision 52 (f): the contract's "requires an empty target" is reworded to what restore refuses, and the wider by-suffix rule is not adopted. No production change: `restore_snapshot` refuses a database file, the restore marker, or the log companion of a database it would publish (`<name>-wal` / `<name>-journal` beside a `.sqlite3`, `<name>.wal` beside a `.duckdb`) and leaves anything else alone.
- **Not built / handed back:** a `-shm` that is a dangling link or a directory is accepted and the restored journal then cannot be opened (strict xfail kept). Should that one name join the list?
- **Tests:** `tests/test_restore_target_sidecars.py` (the three parameters that asked for the wider rule removed; one test added: the log of a stack database the snapshot does not hold is left alone).

### D130 - An exchange-rate row that carries no number is not a rate

**Defects:** BUG-17 (exchange-rate half). Decision 54: "a sentinel is not a rate; amount-sized order with no usable rate refused; a real row beside a sentinel answers".

**What was wrong:** `Trader.fx_rates_to_base` read the account's `ExchangeRate` / `$LEDGER-ExchangeRate` rows with `float()`. IBKR's unset integer `2147483647` became a rate of 2.1 billion: an exit sized from a large amount sold 1 share, the approver tier's USD value was divided away, and an opening was refused by a concentration of 107,374%.

**What the system does now:**
- A rate row is kept only when `ib_compat.account_money` reads a number above zero from it. Unset sentinels, 1e300 and beyond, NaN, infinity, text, zero and negatives are dropped.
- A currency whose only row is dropped has no rate: `convert_notional` answers None both ways.
- With both tag forms, the ledger row wins when it is a rate; otherwise the plain row answers.

**Newly refused or reported:**
- An order sized from a base-currency AMOUNT in a currency with no rate, opening and exit alike: `Cannot size base-currency amount: FX rate unavailable`; nothing sent, nothing cancelled.
- An opening above the approver tier whose USD value cannot be computed; an opening in a currency with no rate (`no price available to value the position`).
- The SDK is handed no rate (`FX rate unavailable for 'USD'`): a resize plan, approve's amount sizing and the risk report stop. Audit rows carry `notional_evaluable: false`.
- Newly PLACED where the ledger row is a sentinel beside a real plain row: openings, amount-sized orders, a strategy's entry and pyramid add.

**Exits and protective orders:** 18 kinds of exit given as a quantity x 9 states of the USD rate row: orders, statuses and cancels identical in all 162 cells. Amount-sized exits differ as decided: the only row a sentinel, SELL 1 becomes refused ("amount-sized order with no usable rate refused"); a real plain row beside it, SELL 1 becomes the whole holding ("a real row beside a sentinel answers").

**Not built / handed back:**
- Built, and covered by no sentence of the decision: a FOREX order whose position cannot be read, approver tier on, USD row a sentinel, pair quoted in a non-USD currency (SELL 20,000 USD.CAD) was placed and is now refused by the tier. It may be the close of a position nobody could read. Does the owner accept it?
- The SDK's own `float()` of NetLiquidation and `get_account_cash_by_currency`'s `float()` of the rate rows are untouched.

**Tests:** `tests/test_exchange_rate_rows_exit_differential.py`, `tests/test_account_rows_exchange_rate.py`, `tests/test_account_rows_order_paths.py`, `tests/test_fx_rates_ledger_tags.py`, `tests/invariants/test_gate_decision.py`.

**Checks owed on the paper account:** after deployment, read-only: `status` and `session` show the same currencies with a rate at the same values. A healthy rate row reading as no rate sends the decision back.

### D131 - The upkeep job passes the sleeve's capital on exactly

**Defects:** BUG-60 (capital half). Decision 55: "Take it and update the reviewed copy in the allow-list test".

**What was wrong:** `scripts/sleeve_upkeep.py` wrote `--capital` for next month's `lowfreq_live targets` command as `f'{capital:g}'`, six significant digits. Measured: 1,234,567.89 was passed as `1.23457e+06` (1,234,570); 123,456.78 as `123457`; 1,000,001 as `1e+06`. The next month's decision was sized on the rounded number.

**What the system does now:** `capital_argument(capital)` writes the old text when it reads back as exactly the capital, and `repr(capital)` otherwise. The command line is byte-identical wherever six digits carried the number (50000.0 is `50000`, 25000.5 is `25000.5`); 1,234,567.89 is `1234567.89`.

**Newly refused or reported:** nothing.

**Exits and protective orders:** none; the job never proposes, approves or trades.

**Not built / handed back:** `sleeve_spec` accepts a JSON `Infinity` capital and passes `inf` on, as before. Should it refuse?

**Tests:** `tests/test_sleeve_upkeep_capital.py`, `tests/test_rebalance_allowlist.py` (the reviewed copy of the upkeep chain), `tests/test_sleeve_upkeep.py`.

### D133 - A valuation that underflows to zero stays an evaluable zero

- **Defects / decision:** BUG-61 (first half); decision 61: "Leave it pinned". No code change: `order_math.order_notional` answers `(0.0, True)` for a product that underflows (price 1e-200 x quantity 1e-200), because reporting it as "could not be valued" refused an exit the RPC handler could not yet read as a reduction.
- **Not built / handed back:** the three strict xfails in `tests/invariants/test_order_notional.py` still read "decision needed" and wait for the owner-signed re-wording. Two neighbours stay open: the retry of a DEFERRED exit under an approved amount is refused `intent ID reused with a different account or payload` when the amount-match verdict differs between attempts; with the approver tier off the concentration check reads an underflowing product as 0 and places the opening.
- **Tests:** `tests/test_standalone_boundaries.py` (the strict marker's reason now names the decision), `tests/test_notional_underflow_paths.py` (unchanged).

### D99 - `universe remove` refuses a ticker with two listings unless `--conid` names one

**Defects:** BUG-97 (the `universe remove` half). Decision 9: "create refuses an existing name; remove with two listings lists conIds and requires --conid".

**What was wrong:** `universe remove NAME SYMBOL` removed the first stored listing of the ticker and said `Removed SYMBOL`. With an ADR and the ASX listing under one ticker, which one went was the storage order, unnamed.

**What the system does now:**
- The universe's rows whose ticker equals the text as written are grouped by conId (`mmr_cli._rows_to_remove`). One listing: as before, every row of that conId goes, `Removed SYMBOL from NAME`.
- Several listings and no `--conid`: nothing is removed; the failure names each listing as `conId N (listing venue, currency, secType)` and asks for `--conid`; exit status 1.
- `--conid N`: the rows whose ticker is the text AND whose conId is N (or the decimal text of N) go, `Removed SYMBOL (conId N) from NAME`. No such row: nothing removed, said, exit 1.
- `MMRHelpers.universe_remove(name, symbol, conid=None)` passes it on. No other universe is touched and nothing is asked of trader_service or IB.

**Newly refused or reported:** the two-listing removal without `--conid`, including an int conId and the text of the same number under one ticker (a row from `universe add` beside one from `universe import`): two stored listings, and `--conid N` removes both. A `--conid` that names no row of the ticker is a failure.

**Exits and protective orders:** none on this path. A refused removal leaves the catalogue as it was, so every later exit is answered as before with both listings stored ("remove with two listings lists conIds and requires --conid").

**Not built / handed back:**
- The `universe create` half: `universe create NAME` over a stored name still writes an empty universe over it and says `Created`. Building the refusal needs a landed test sequence in `tests/test_forex_quote_orders_at_the_broker.py` (R05, which types `universe create portfolio` over a stored universe as a fixture step) revised. May it be?
- With `--conid` on a universe that has no rows the answer is the old `is empty`, exit 0.
- Without `--conid`, a row of the same conId stored under another ticker goes too; with `--conid` it stays.

**Tests:** `tests/test_universe_remove_listings.py`, `tests/test_universe_cli_handlers.py`, `tests/test_helper_command_classes.py`.

## Repairs of the second and third triage passes (C1 to C99)

All twenty units of this section are on `reconcile/trial`. Every statement below was checked against the code or the
tests on that branch. "Open owner question N" is a question of the second brief (numbers above 77) that has no
answer yet; "decision N" is one of the 77 answers of 2026-12-13.

### C1 - The command line prints the server's words as text, and close-all lists the size it will close

**Defects:** BUG-126, BUG-130, BUG-141, BUG-135. No owner decision.

**What was wrong:** the command line handed text it did not write (a refusal, a broker message, an exception) to the
console as markup. `mmr close-all-positions --yes` with F long 100 and T short 34: F's close refused in words holding
`[/stop 1090]` raised `MarkupError` inside the loop; the cancel-all had already run and BUY 34 T was never
attempted. The same words on the cancel-all warning ended the command before any close was sent. Words in
lower-case brackets (`[stop 1090, trail 1091]`) were silently cut. `approve`, `buy`, `sell`, `close` and `options
buy|sell` ended in a traceback the same way; in the REPL the session ended there. Separately, the list close-all
shows before consent used `:.0f`: 7.5 WDS, 2.5 F and short 0.4 BHP were listed as 8, 2 and 0 shares while SELL 7.5,
SELL 2.5 and BUY 0.4 were sent.

**What the system does now:**
- `print_status`, the two close-all report lines and the direct-order report (error, exception, `replaced:`,
  `note:`) print through `mmr_cli._print_words`: markup off, same colour, a red line still sets exit 1. `--json` is
  unchanged.
- close-all goes on to the remaining positions after a refusal in any words; a refused cancel-all is a warning and
  the closes go out.
- `approve --all` still stops at a report that holds text in square brackets (going on would place orders the
  command never placed) and now says which proposals were not attempted.
- close-all lists each size with every digit and no exponent (`_size_in_full`); a size that is not a finite number
  prints as before.

**Newly refused or reported:** nothing refused; the server's words are shown whole.

**Exits and protective orders:** eight exits (plain, partial, fractional, beside a working stop, the reduction half
of a crossing sell, a strategy holding through its executor, close-all with every close refused, close-all after a
refused cancel-all), each answered in three kinds of words: 22 of 24 identical in what was asked of trader_service;
the two that differ are close-all answered in words with a closing tag, where each position's close is now sent
once. More exits reach the broker; none is withheld.

**Not built / handed back:** none. Still pinned and not fixed: the console reads `:name:` in a message as a
pictogram code.

**Tests:** `tests/test_approve_report.py`, `tests/test_cli_words_as_text_exits.py`,
`tests/test_sdk_direct_order_unknown.py`, `tests/test_helper_argv_contract.py`, `tests/test_cli_options_dispatch.py`,
`tests/invariants/test_close_all_liquidation.py`.

### C10 - An RPC request whose handler ends cancelled is answered

**Defects:** BUG-140. No owner decision.

**What was wrong:** a request whose handler awaited work that something else cancelled (ib_async 3 cancels every
follower of a withdrawn broker request) ended cancelled while the server went on serving: no reply, no log line.
The caller waited out its whole timeout (10 s, 30 s on order placement).

**What the system does now:** `RPCServer._handle_request` catches `CancelledError` around the handler. When the
request's own task is not being cancelled (`current_task().cancelling() == 0`) it logs one WARNING naming the method
and replies with an error of type `TimeoutError`: `RPC <method>: the request ended cancelled inside its handler;
outcome UNKNOWN`. The words are the caller's own timeout's on purpose: the handler may already have sent an order,
and the executor files that text UNKNOWN exactly as it files its own timeout. A request cancelled by
`RPCServer.close()` is still unanswered and unlogged.

**Newly refused or reported:** nothing refused. The caller learns at once instead of after its timeout. Because this
is a reply, the client does not reset its socket for that call: "a `TimeoutError` from an RPC" no longer implies a
fresh socket.

**Exits and protective orders:** seven kinds of exit (plain close, partial close at a limit, close beside its own
stop, the reduction half of SELL 150 against 100, a strategy's close as `approve` sends it, a protective stop, an
emergency close) through a real client, the wire and the real handlers, with the awaited work withdrawn before and
after the order path ran: 22 cells, orders, statuses, cancels and audit rows identical before and after the change.

**Not built / handed back:** an order intent whose handler ended cancelled is still left CLAIMED in the server order
journal with nothing reserved, and a retry with the same intent id is still answered "already claimed".

**Tests:** `tests/test_rpc_request_slots.py`, `tests/test_rpc_cancelled_handler_exits.py`.

### C11 - A runtime restart that is waiting when strategy_service is told to stop is dropped

**Defects:** BUG-142. No owner decision.

**What was wrong:** a runtime generation crashed and the service armed its restart timer; SIGTERM or SIGINT arrived
before the timer was due and the loop was still alive when it fired (the stop keeps it up to 30 s). A new
`StrategyRuntime` was built, connected and run in a stopping service; nothing cancelled it and its own shutdown never
ran before the process was gone.

**What the system does now:** `strategy_service.main()` keeps the timer handle. `stop_loop` cancels a restart that is
still waiting, and `_start_runtime` returns at once while the service is stopping. Either way one INFO line:
`strategy_runtime restart dropped: the service is stopping`. A restart that comes due while the service is running is
built as before.

**Newly refused or reported:** no runtime generation is built once a stop was requested (signal, or the restart
budget running out); the INFO line follows the `restarting strategy_runtime in Ns` line it withdraws.

**Exits and protective orders:** no order path is touched. The one difference is the defect itself: a generation
built during the stop could have sent orders, exits included, until the process was killed; that generation no longer
exists. Broker-side stops are untouched.

**Not built / handed back:** none.

**Tests:** `tests/test_service_entrypoints.py` (`TestAStopThatComesBetweenAnAnswerAndItsRestart`).

### C15 - A failed audit write no longer replaces a refusal's reason; a refused direct order is logged; the executioner can honour a withheld authority to open

**Defects:** BUG-348 (executioner half only: NOT closed), BUG-349 (trader half), BUG-281. Decision 3 (an exit keeps
the size it was asked for) bounds the first.

**What was wrong:** BUG-281: the four refusal sites of the direct door awaited their `RISK_GATE_REJECTED` row with no
guard, so the caller of a refused `mmr buy` whose row could not be written read only `IO Error: Could not set lock
on file ...`, and so did the intent journal. BUG-349: the trader's refusal of a direct order for want of authority
to open left no line in its log. BUG-348 (latent): with approval required the executioner's second look at the position was
never told the order may not open.

**What the system does now:**
- A refused opening whose audit row cannot be written is still not sent; the reply and the intent journal carry the
  gate's own reason plus `; the audit record of this decision could not be written`; the storage error is one ERROR
  line (`the audit row of a refused opening order (...) could not be written ...`) and the journal is marked
  degraded.
- One WARNING per direct order the trader refuses for want of authority: `direct order not sent: <action> <qty>
  <symbol> (conId N) carries no authority to open and no share of it reduces the position held now ...`.
- `TradeExecutioner.place_order` takes `allow_open` (default True). Withheld, an order that is no exit at the
  executioner's own look is refused before any gate; an exit there is sent unchanged, also when larger than the
  remaining position.

**Newly refused or reported:** nothing a production caller can reach is refused (no caller withholds the authority
yet). In the failed-write state an opening refused over unreadable working orders is journaled RETRYABLE, where the
database text used to file it REJECTED.

**Exits and protective orders:** eight direct exits with proposals required, every opening refused and the audit row
unwritable, against a control: same order field for field, same stop cancelled, same reply.

**Not built / handed back:** the hand-over in `Trader._place_order_simple` (its authority passed to the executioner
at the plain order and the reducing half). It needs one line in the spec fixture of
`tests/invariants/test_proposal_gate_split.py` and one landed test named for a text revision; the strict expected
failure `_TWIN_OF_BUG_59B` in `tests/invariants/test_direct_gate_moving_position.py` stands. Does the owner allow
both?

**Tests:** `tests/test_direct_gate_opening_authority.py`, `tests/test_refusal_audit_wait.py`,
`tests/test_direct_exits_in_the_refusing_states.py`.

### C22 - The opening part of a position-crossing order is never judged on less than itself

**Defects:** BUG-426. Decision 16b applies unchanged: the excess of an approved close whose position has shrunk is an
opening part and is refused exactly when it does not fit.

**What was wrong:** IB reports a fill before the position it makes (0.38 s on 2026-12-09). 100 held, cap 500, SELL
250: the closing 100 filled, the read still showed 100, and the opening 150 was netted against shares that were gone:
judged on 50 shares (499.00) and placed, a short worth 1,497. Mirror: short 40, BUY 100, the opening 60 judged on 20
shares (402.00), worth 1,206. Reproduced on both order paths.

**What the system does now:** for the part the server split off as opening (`force_open`, both order paths) the
concentration figure is the larger of the netted figure and the part alone from flat
(`gate_valuation.opening_part_exposure`, contracted with `deal.safe`, a CrossHair target; said through
`Trader.aggregate_position_value(..., opening_part=True)`). The figure is never lowered; NaN stays NaN. No other
order's figure changes.

**Newly refused or reported:** the opening part in that gap when it does not fit by itself: `PARTIAL: flip split:
reduction R submitted, but the opening remainder of N was refused: Risk gate: position concentration too high`
(expressive), `PARTIAL: reduction SUBMITTED; opening REJECTED: ...` (direct). The closing part stands. Two other
states read the same at the gate and get the same answer: a holding that grew on the other side after the split, and
a closing part that ended unfilled while the holding stands.

**Exits and protective orders:** nine exits and four crossing orders on both paths, in the lagging-read state: 13 of
17 runs identical in every field; in the other four (an opening part that does not fit) the closing part is the
identical first row.

**Not built / handed back:** in the same gap, other working orders on the part's side are still netted against the
stale holding (100 held, cap 500, SELL 110 beside manual SELL 30 + 60: the opening 10 are still placed). Counting
them from flat would refuse an opening part that is placed today beside another owner's working exit; it needs the
position the split was made from. Strict expected failure in the test file.

**Tests:** `tests/test_opening_part_is_judged_on_itself.py`, `tests/test_exits_while_the_position_read_lags.py`.

### C26 - An unconfirmed cancel is named; another API client's order is never re-placed or called cancelled

**Defects:** BUG-207, BUG-217; the words of open owner question 158 (BUG-209). Decision 12 (MMR never cancels
an order it did not place) is not built: a cancel request for that order NUMBER is still written.

**What was wrong:** BUG-217: an order another API client placed under the same owner name was recorded as "cancelled
by us"; after a rejected `protect` replacement MMR placed a live copy of it (200 shares of sells against 100 held in
the run), and a success reply called it cancelled. BUG-207: when the 8 s wait for a cancel ran out the failure was
the bare `UNKNOWN: competing reduction cancellation not confirmed`. BUG-209: an exit deferred behind the caller's
own just-sent order read "owned elsewhere []" and pointed at `mmr reservations settle`.

**What the system does now:**
- An order whose client id is readable and differs is recorded as `CancelRequestForAnotherClientsOrder` and
  `Trader._restore_displaced` never re-places it. Replies say `Working order N belongs to API client M and was not
  re-placed` or `a cancel request was sent for order number N; it cannot reach API client M's order`.
- On the direct door and `protect`, the order whose cancel is outstanding is recorded as `CancelNotConfirmed` before
  the same refusal is raised; the failure names it, says it may still be working or may be gone and that nothing was
  placed. It is never put back and never called cancelled.
- A deferral behind the caller's own unacknowledged order names that order and says the request can be repeated.
  The sums are unchanged.

**Newly refused or reported:** nothing refused; the sentences above.

**Exits and protective orders:** closes, the reduction half of a crossing order, a strategy's close, three kinds of
`protect` and the put-back of an own stop, in the three states reported on: none refused, delayed or resized; an
own stop is put back after an IB rejection as before.

**Not built / handed back:** the approve door still answers the bare refusal for an unconfirmed cancel (the trader
log names the order); a landed test requires that text. Strict expected failure in
`tests/test_unconfirmed_cancel_is_named.py`.

**Tests:** `tests/test_unconfirmed_cancel_is_named.py`, `tests/test_displaced_other_client_order.py`,
`tests/test_deferral_names_own_unacknowledged_order.py`, `tests/test_c26_exits_unchanged.py`.

**Checks owed on the paper account:** `protect` beside an own stop while the cancel confirmation is slower than 8 s
(the failure should name the stop); with a second API client holding a SELL under the operator's name, a rejected
`protect` replacement must place no copy of it.

### C3 - A database that cannot be opened is no longer retried because its path contains "lock"

**Defects:** BUG-127. BUG-144 (the pure classifier) is handed back.

**What was wrong:** DuckDB quotes the file path in its error text and the store searched the whole text for "lock" /
"conflict". A file that is not a database under a directory such as `blocker` was re-opened 32 times (55 to 110 s,
holding the per-file lock) before its error was raised; all five permanent failures (not a database, truncated,
missing directory, a directory in its place, permission denied) behaved so. With the trading database unreadable one
plain close makes about 24 store calls: 768 waits. The backup waited 8 times (9.1 to 9.9 s); the compaction waited 12
times and then said "database stayed locked by another process".

**What the system does now:** `DuckDBConnection.execute_atomic` classifies the text with the store's own path taken
out. `db_backup.backup_database` takes out source and destination (as given and as resolved);
`db_compact._is_lock_error` / `_retry_on_lock` take the paths the action hands to DuckDB. A permanent failure is
raised at the first attempt as DuckDB's own error. A file really held by another process is still waited for, with
the same budgets.

**Newly refused or reported:** nothing refused. On paths without those words, the live deployment's included,
nothing changes.

**Exits and protective orders:** six exits with the trading database under `blocker`, damaged and really held:
orders, cancels and replies identical before and after. In the damaged state every exit still reaches the broker and
the opening half of a crossing sell is refused ("execution journal degraded; new exposure is disabled") on both.

**Not built / handed back:** BUG-144: `lock_retry.is_lock_contention` still answers "held" for any text mentioning
lock / conflict; its contract and two passing properties require that. Retire the strict expected failure in
`tests/invariants/test_lock_retry.py`, re-point it, or change the classifier? Also unchanged: backup and compaction
catch every `duckdb.Error` and look for "lock" only.

**Tests:** `tests/test_lock_retry_store_path.py`, `tests/test_lock_retry_twins_path.py`,
`tests/test_lock_retry_path_exits_at_the_broker.py`, `tests/invariants/test_lock_retry.py`.

### C32 - `cancel` says what happened

**Defects:** BUG-234, BUG-235, BUG-271 (trader's log half); the words of open owner question 196 (BUG-431).

**What was wrong:** a cancel the trader did not make answered `Cancel failed: None`; the reason existed only in the
trader's log. `mmr cancel N` printed `Cancelled order N` for every success, also for an order that had filled. The
trader logged one ERROR per request for a cancel it does not make, once a second while a strategy close waits.

**What the system does now:**
- The reply carries the reason (`executioner.cancel_not_made_reason`, the same function that decides whether a
  request is written): no order N is known to this trader session; placed by API client X, or by hand in TWS, not by
  MMR; or the cancel was written but this session does not track the order.
- `mmr cancel N` reads the returned Trade. Filled, or part-filled before it ended: FAILURE (exit 1, `success: false`)
  with the filled quantity. Ended unfilled: success, `had already ended (status) with nothing filled`. Ended with an
  unreadable fill figure: failure saying so. Working: `Cancel requested for order N; `mmr orders` shows when the
  broker confirms`. `--json` carries `order_id`, `status`, `filled`. The service's answer and what is sent to IB are
  unchanged.
- The same cancel not made for the same reason is one ERROR, repeated every 300 s
  (`TradeExecutioner.CANCEL_NOT_MADE_SAID_EVERY_S`) with the count of requests since; requests in between are at
  DEBUG.
- A cancel with no IB socket still raises `ConnectionError`, now reading `order N was NOT cancelled: trader_service
  is not connected to IB; nothing was sent`.

**Newly refused or reported:** nothing refused. A script chaining on the exit status of `mmr cancel` now sees a
failure for an order that had filled.

**Exits and protective orders:** 16 trader exits in five cancel states, and a strategy's close alone, beside its
stop and with its entry still working: orders, cancels and timing identical before and after.

**Not built / handed back:** `cancel-all` still reports `Failed to cancel: [ids]` with no reasons. The executor's
half of BUG-271 (one ERROR in the strategy log naming the close that waits) was not built by this unit; it is on the
trunk since unit C40 (see "On the trunk after this record's tree").

**Tests:** `tests/test_cancel_answers.py`, `tests/test_cancel_answers_exit_differential.py`,
`tests/test_cancel_scope.py`, `tests/test_rpc_surface_classification.py`.

**Checks owed on the paper account:** `mmr cancel` of a resting limit, of an order that has just filled, and of an
unused order number.

### C33 - `mmr to-market` checks whose order it read under a shared number, and prints what it did

**Defects:** BUG-231, BUG-233 (command-line half). Part of open owner question 201 (BUG-232).

**What was wrong:** `to-market N` took instrument, side and size from the newest book entry under N, which can be
another API client's order. Measured on the SDK with a stub of the repaired cancel of decision 12: it cancelled our
order 12 and placed a market SELL 30 of the other client's instrument. The command printed one line and dropped the
reply's cancelled exits and the working reduction order.

**What the system does now:**
- When the entries under N were placed by more than one API client, `MMR.to_market` asks the trader which client it
  is (`execution_snapshot`'s `client_id`). If the newest entry is positively another client's it answers never-sent:
  `Order #N was NOT converted ... placed by API client M, not by MMR ... Nothing was cancelled or placed`. No cancel
  RPC is made. A trader that does not report its id is not taken for a no: the order is left to the server's cancel.
- The command prints `replaced:` per cancelled exit and `note:` per note; for a failed reply that still placed
  something, `reduction order(s) working: [ids]`. Under `--json` one document with `replaced`, `notes`,
  `reduction_order_ids` beside `success` / `message`. A reply with none of these prints what it printed before.

**Newly refused or reported:** the shared-number case is refused one step earlier (it already failed at the server's
cancel).

**Exits and protective orders:** twelve cases on the real SDK, handlers, book and trader (conversions of our own
order under a shared number; exits beside a foreign order under our resting cover's number): orders, cancels and
working book identical before and after.

**Not built / handed back:** the SDK naming the attached orders it does not carry over ("the new position has NO
STOP"); the words of open questions 144 and 196 for `to-market`; the lone foreign order (it ends at the server's
cancel, which now names the owner). Each needs new statements in `MMR.to_market`, which a landed test counts: may
that count be revised? Strict expected failures in `tests/test_to_market_says_what_it_did.py`.

**Tests:** `tests/test_to_market_whose_order.py`, `tests/test_to_market_says_what_it_did.py`,
`tests/test_to_market_whose_order_exit_differential.py`.

**Checks owed on the paper account:** with a second API client whose order number collides with one of MMR's, run
`mmr to-market N`: the refusal should name the other client.

### C4 - Unreadable sleeve inputs refuse, and another account's stop is not protection

**Defects:** BUG-128, BUG-136, BUG-137, BUG-138. No owner decision.

**What was wrong:**
- BUG-128: `ledger.reconcile_holdings({'AAA': 500.0}, {'AAA': nan})` recorded no problem (`nan + 1e-9 < 500` is
  False): `track` appended the session rows and reported "reconciled against IB".
- BUG-136: a $10,000 sleeve holding 25 AAPL, still targeted, AAPL's last at ib_async's unset sentinel (1.797e308):
  0 target shares, plan SELL 25 AAPL at a notional of infinity.
- BUG-137: an EXECUTED order's row with `fillQuantityKnown` true and `filled` NaN / None / text was read as "0
  filled, known": `reconcile` listed it as unfilled.
- BUG-138: with the pinned account long 100 AAA and no working exit, another account's SELL STP on AAA silenced
  `unprotected_position`.

**What the system does now:**
- A broker size for a journaled name that is not a finite number is a problem (`IB's size could not be read`):
  `track` / `rebuild` refuse, nothing written.
- A price is `0 < number < 1e300` (`plan.NOT_A_PRICE_FROM`); the sentinel, a midpoint with one sentinel side and
  1e300 itself refuse the plan `UNPRICEABLE`. This is the planner's own rule, whatever gateway hands the price
  over; the live adapter's reader asks the next source of the quote first (D122), so a field holding the sentinel
  refuses only when nothing else prices the name.
- Such a fill row reaches the matcher as NaN with the flag still true and is refused (`not a finite number`):
  `reconcile` `EXECUTIONS_INCOMPLETE`, live `plan` / `propose` `JOURNAL_UNCONFIRMED`.
- Open-order rows carry `account`; `reconciliation.reconcile(..., account=)` does not count an order that states
  another account as protection. A row with no account behaves as before. Proposal matching still ignores the
  account.

**Newly refused or reported:** the three refusals above; `mmr reconcile` and the post-connect reconcile report
`unprotected_position` (`unprotected_by_design` for a sleeve member) for a pinned-account position whose only
working exit belongs to another account.

**Exits and protective orders:** 19 exits placed between two reconciles that read another account's stop, a
strategy's close, and a sleeve's SELL proposals approved after the three refusals: every order frame, cancel and
reply identical before and after.

**Not built / handed back:** BUG-137 was built as the adapter handing NaN on, not as the flag turned False (a landed
property requires the flag copied exactly). Is that form accepted? Unchanged: another account's working SELL still matches this account's APPROVED proposal.

**Tests:** `tests/test_lowfreq_live_ledger.py`, `tests/invariants/test_rebalance_unreadable_book.py`,
`tests/test_rebalance_price_source.py`, `tests/test_reconcile_unreadable_broker.py`, `tests/test_reconciliation.py`,
`tests/test_exits_beside_foreign_stops_and_unreadable_sleeve_inputs.py`.

**Checks owed on the paper account:** none asked. Optional on the two-account login: `mmr --json reconcile` while
the other account has a working stop on an instrument the pinned account holds.

### C45 - A retired deployment whose conids cannot be read no longer stops every tick

**Defects:** BUG-307. Decision 58 (the strict loader) is not built; this is the tick path only.

**What was wrong:** `conids: '2222'` (quotes, no brackets) loads as text. When the entry was corrected the old
deployment was retired but kept, and `2222 in '2222'` then raised `TypeError` on every tick of every instrument,
outside the per-strategy protection: the tick feed was detached for all strategies until the service restarted. A
holding due for its max-hold exit kept its 7 shares with nothing sent.

**What the system does now:** `StrategyRuntime._retired_deployments_for` consults a retired deployment's conids when
they are a list, tuple, set, frozenset or mapping, as before; any other shape, and anything that raises, matches no
instrument, per deployment. One ERROR per retired deployment: `the retired deployment of strategy X has conids
'2222', which cannot be read as a list of instruments (...): it is matched to no tick and is handed no bar`.

**Newly refused or reported:** nothing refused; the ERROR line.

**Exits and protective orders:** with an unreadable retired deployment of another strategy in memory: max-hold exit
beside its working stop (stop cancelled, SELL 7), flatten-by-time, the strategy's own SELL, and an adopted holding's
exit carried by a readable retired deployment all go out; before, each ended in the `TypeError` with nothing sent.
The exits carried by a retired list, tuple, set and mapping are identical before and after.

**Not built / handed back:** a retired mapping (`conids: {2222, 3333}`) is still read by its keys, because it carries
a time exit today. Should it be named at ERROR, or stop matching once the strict loader lands?

**Tests:** `tests/test_retired_deployment_tick_lookup.py`, `tests/test_runtime_conid_exits.py`.

### C46 - A declared conId that nothing answers, or that another instrument answers, is said in the strategy service's log

**Defects:** BUG-304, BUG-305. Report only, until decision 58 (the loader refuses non-integer conIds and a row that is
not the conId asked) is built; BUG-22 is still open.

**What was wrong:** a reconcile pass skipped a declared conId the catalogue cannot answer without a line: the
strategy kept running and never received a bar for it. A quoted conId (`conids: ["4391"]`) is looked up as a ticker
and subscribed to whatever answers; with `auto_execute` the first sign of the mistake was the order.

**What the system does now:**
- Reconcile pass, nothing answers: one ERROR per (strategy, value): `strategy X declares conId 404 and the local
  catalogue has no row for it: it receives no bars for it, and keeps running on its other instruments`. One WARNING
  when a row answers again; a later loss is said again.
- Reconcile pass, service start and history backfill, when the value is not an integer or the first row's conId is
  not the value asked: one ERROR per (strategy, value, conId that answered) per process: `strategy X declares conId
  "4391" (a text, not an integer: a text is looked up as a ticker) and the resolver answered with (conId ..., 4391,
  TSEJ): not that instrument`. The row is still subscribed and backfilled exactly as before.

**Newly refused or reported:** nothing refused, unsubscribed or stopped; the lines above.

**Exits and protective orders:** eight exits through a real runtime and executor in the states the lines are said in,
each with the lines said and with a logger that raises: same orders, seconds, stops and cancels before and after.

**Not built / handed back:** none. The start and backfill lines for an unanswered conId still print the strategy
object, not its name.

**Tests:** `tests/test_runtime_declared_conid_unanswered.py`, `tests/test_runtime_declared_conid_misanswered.py`,
`tests/test_runtime_declared_conid_report_exits.py`.

### C6 - A symbol with two dots and no exchange is refused by name

**Defects:** BUG-131. No owner decision.

**What was wrong:** `mmr resolve BT.A.LSE`, `mmr sell BT.A.LSE --market --quantity 5`, `BCE.PR.A`, `BA..` answered
`Error: too many values to unpack (expected 2)`.

**What the system does now:** `UniverseAccessor.resolve_universe` raises `ValueError` (same type, same inputs):
`'BT.A.LSE' is not TICKER.EXCHANGE: it has more than one dot. For a ticker that contains a dot, state the exchange
separately (--exchange)`. The text is never cut at a dot. One-dot texts, texts given with an exchange and integer
conIds are unchanged.

**Newly refused or reported:** nothing newly refused; the message, wherever the error is shown (`resolve`, `buy`,
`sell`, `propose`, `universe add`, `data query`, `history --symbol`, the SDK).

**Exits and protective orders:** for a holder of 140 BCE.PR.A, 24 cases (plain close, partial close, a stop and the
sale beside it, a sale of 200 against 140, a strategy's close, the ticker typed bare): what reaches the order RPCs is
identical before and after.

**Not built / handed back:** none.

**Tests:** `tests/test_two_dot_symbol_text.py`, `tests/test_two_dot_symbol_exits.py`,
`tests/test_catalogue_row_identity.py`.

### C67 - The trading loop's position monitor runs whatever the two intervals are

**Defects:** BUG-341. No owner decision.

**What was wrong:** with the shipped intervals (cycle 120 s, monitor 180 s) the loop never checked tracked
positions: every cycle restarted the monitor's clock and checked nothing, and the monitor ran only after a whole
interval without a cycle. An agent relying on the stop alert was never told.

**What the system does now** (`TradingLoop._loop_hook` in `skills/mmr-loop-skill/scripts/loop_engine.py`): a due
cycle makes the position check itself, at its start, when anything is tracked; what it found is injected after the
cycle's prompt as the same `[Position Monitor]` message. Only a check that was made restarts the monitor's clock.
Between cycles the check is made when the interval is up, as before. A check that raises at a cycle becomes
`MONITORING DEGRADED` and the cycle still starts.

**Newly refused or reported:** nothing refused. The documented alerts now appear with the shipped intervals. A due
cycle waits for the quote command before its prompt is injected.

**Exits and protective orders:** the engine sends no order. Six exits written after a hook pass with a cycle due, in
twelve monitor states (72 cases): orders, cancels and state-changing commands identical before and after.

**Not built / handed back:** two landed tests that pinned the defect were revised with the repair
(`tests/test_loop_engine_config.py`, `tests/test_loop_engine_judgement.py`); does the owner accept the revisions?
Unchanged: a watchlist key that is not text still ends a due cycle in `TypeError`, now after the cycle's own check
ran.

**Tests:** `tests/test_loop_engine_monitor.py`, `tests/test_loop_engine_config.py`,
`tests/test_loop_engine_judgement.py`, `tests/test_loop_engine_cycle_exits.py`.

### C7 - A socket that closes during a starting service's connect is reported as that

**Defects:** BUG-132. No owner decision.

**What was wrong:** for every socket that closed during the synchronous connect, whatever closed it (the gateway
hanging up inside the handshake, ib_async's own 10 s timeout), the handler logged ERROR `clientId already in use,
msg: , object ib_client_id: 23` and raised `ValueError`, which eventkit swallowed and logged as a second ERROR with a
traceback. IB had said 326 in neither case.

**What the system does now:** `IBAIORx.connect` logs one ERROR, `the IB socket closed during connect, msg: '',
ib_client_id: 23`, names no cause and does not raise. When IB does say 326 its own sentence reaches the log through
the `ibrx ... errorCode: 326` line. The connect's outcome and retries are unchanged.

**Newly refused or reported:** one ERROR per failed first try in place of two.

**Exits and protective orders:** not an order path; nothing on a placement path reads the handler.

**Not built / handed back:** none. `IBHistoryWorker.connect` has a handler of the same shape, untouched.

**Tests:** `tests/test_connect_async_replacement.py`.

### C8 - An execution-journal transaction asked for from inside one is refused before anything is begun

**Defects:** BUG-133 (latent: no caller nests). No owner decision.

**What was wrong:** on one thread, a `journal.transaction()` opened inside another: SQLite refused the inner BEGIN,
the except arm's rollback undid what the OUTER transaction had written, and the outer block returned without an
error. The file held no row.

**What the system does now:** `ExecutionJournal.transaction` keeps a flag under its re-entrant lock. A request that
finds it set raises `sqlite3.ProgrammingError` (`... journal transactions do not nest; nothing was begun and the open
transaction was not rolled back`) before BEGIN IMMEDIATE. The outer transaction commits what it wrote, or raises and
is rolled back once when its body does not catch the refusal. Nesting is not made to work. A transaction of another
journal may be asked from inside one; another thread waits as before; a stray transaction left open on the
connection is still healed by the next call.

**Newly refused or reported:** the same misuse, earlier and under another exception type (was
`sqlite3.OperationalError` after a rollback).

**Exits and protective orders:** eight direct exits and a strategy's close (alone and beside its stop): no exit asks
for a transaction from inside one, and after every journal has lived through a nested request the broker is handed
the same orders as a control stack.

**Not built / handed back:** none.

**Tests:** `tests/test_execution_journal_pragmas.py`, `tests/test_journal_nesting_exits.py`.

### C9 - A deferred exit names its release command with `--attest`; an amount with no price is refused by name

**Defects:** BUG-139, BUG-134. Decision 6 (a contradictory direct order) is untouched.

**What was wrong:** the DEFERRED reason of an exit behind an unconfirmed send gave `mmr reservations settle
<intent_id> <client_id> <order_id> --reason "..."`; run as written the CLI answered `settle requires --attest` and
released nothing. `mmr sell AUDIT --amount 500 --market` on a quote with a last trade and no bid / ask answered
`price must be a finite number > 0, got nan`. `mmr buy OPEN --amount 5000 --limit 101` with data dark logged
`placing the quantity-specified BUY without one` about an order that was neither, and then refused it in the same
kernel words.

**What the system does now:**
- The hint ends `--attest`.
- `helper_create_order` refuses `Cannot size <symbol> from an amount: the quote has no <ask|bid> price`.
- `Trader._place_order_simple` needs a quote when the order states no quantity and either has no limit or states an
  amount; a failed snapshot refuses `Cannot size <symbol> from an amount: no market data (<why>)`, with no WARNING.
  An exit that states its quantity needs no quote, as before.

**Newly refused or reported:** nothing refused that was accepted; only the texts differ.

**Exits and protective orders:** eleven exits in six market-data states (66 rows): success, orders, quote requests,
lock hold and cancels identical before and after; the error text differs in 16 rows. Six exits behind an unconfirmed
send are DEFERRED on both, nothing reaches the broker, the reservation still holds its 40.

**Not built / handed back:** none. Unchanged: a quantity of 0 sent with an amount and a failed snapshot still logs
the false WARNING (decision 6's order).

**Tests:** `tests/test_amount_without_a_price.py`, `tests/test_deferred_exit_release_command.py`,
`tests/test_exit_quote_wait.py`, `tests/test_refusal_commands_parse.py`.

### C91 - The spec guard reads git the same way on every machine, guards a spec module that is not a test file, and treats a renamed property file as removed

**Defects:** BUG-453, BUG-454, BUG-455. No owner decision.

**What was wrong:** the hook read git's output as printed for people: under `color.ui=always`, an external diff, a
text-conversion filter or a binary attribute a removed assertion passed without the four points; a property file
whose name git prints in quotes moved with `trader/`; an assertion after a form feed, U+2028 or lone carriage return
was not seen. In `tests/invariants/order_paths_world.py` (the world three property files run in) changing the fake
broker's `filled=Decimal(0)` to filled passed both stages. `git mv test_thing.py thing_helper.py` switched a property
file off unasked.

**What the system does now** (`scripts/invariants_guard.py`): git is read in a fixed form (no colour, no external
diff or text conversion, names NUL-separated, a line ends at a line feed only). In a spec module that is not a test
file every removed or changed line of code needs the four-point message; renaming or deleting it is every line
removed. A property file renamed to a name pytest does not collect, or moved out of the directory, counts as
deleted, and a file that was under `tests/invariants/` before the commit may not move with `trader/` under any name.
The suite fails on a mutation-oracle exclusion entry whose file is gone.

**Newly refused or reported:** those commits. One exception to "additions always pass": the commit that makes a
non-test spec module unreadable. Newly accepted on a machine with `diff.renames=false`: a rename between two
`test_*.py` names with no line changed.

**Exits and protective orders:** not applicable; nothing under `trader/` changes.

**Not built / handed back:** 22 tests of `tests/test_invariants_guard_judge_rules.py` are skipped until
`tests/invariants/execution_spec.py` exists on the branch. A property file moved into a directory under the spec
that pytest does not search (`.off/`, `build/`) passes the hook; the suite's wiring test catches it. The sentences
for `tests/invariants/README.md` are the owner's to add.

**Tests:** `tests/test_invariants_guard.py`, `tests/test_invariants_guard_judge_rules.py`,
`tests/test_verification_wiring.py`.

### C94 - A test run neither reads nor writes the operator's live configuration directory

**Defects:** BUG-452. No owner decision.

**What was wrong:** importing the trading code creates `~/.config/mmr` when it is missing, copies every bundled
template it does not hold, and reads `logging.yaml` and `trader.yaml` there. A host pytest run did that in the live
directory (bind-mounted into the container; roster, sizing rules, trading filter, risk limits); what kept a test from
writing there was the test's own patching.

**What the system does now:**
- `trader.container.config_dir_in_force` decides the directory: `~/.config/mmr`, or what `MMR_CONFIG_DIR` names when
  `MMR_PYTEST` is exactly `1`. Set anywhere else it is ignored and the process says so once at WARNING.
- `tests/conftest.py` installs `tests/config_dir_guard.py` before any `trader` import: a scratch directory per
  session, the templates copied there, children inherit it.
- The defaults of `trader/config.py` and of `mmr_cli` (`trader.yaml`, `data_refresh.yaml`) come from
  `container.config_file_default`.
- The guard records names and modification times under the real directory at the start (no file opened); a session
  at whose end anything appeared, changed or was removed FAILS with a `live configuration directory changed` section.

**Newly refused or reported:** nothing in trading. A run that overlaps an operator's edit or a container restart
(which rewrites `trader.yaml`) fails too. Tests now read the templates, not the operator's files.

**Exits and protective orders:** no order path touched; outside a test run the derived defaults are the literals
they replace (three controls in child processes).

**Not built / handed back:** the roster fallback of `mmr_cli._strategy_config_path` is still the literal path (a
landed test requires it); and the template `trader.yaml` names `config_file`, `pycron_config_file` and
`strategy_config_file` as `~/.config/mmr/...`, so a real Container still hands out the live roster and pycron paths
unless the test moves HOME. A write there is caught by the guard; a read is not. `scripts/sleeve_upkeep.py` keeps its
own hard-coded default.

**Tests:** `tests/config_dir_guard.py`, `tests/test_tests_cannot_reach_live_config.py`,
`tests/test_position_sizing_config_path.py`, `tests/conftest.py`.

### C99 - A check that refuses the operator's private values in a commit, a commit message and a push

**Defects:** no repair of its own: the go-ahead part of open owner question 130 (BUG-442).

**What was wrong:** the repository is public, and account numbers reached tracked files and commit messages through
fixtures and prose. Nothing refused them.

**What the system does now** (`scripts/private_values_guard.py`): the values are read from a list OUTSIDE the
checkout, `~/.config/mmr-private/account_numbers.txt` (one per line; the text after the last tab is the value; `#`
comments; `MMR_PRIVATE_VALUES_FILE` moves it).
- pre-commit (`private-values-guard`): every line and path a staged change ADDS, compared without case, binary files
  included. Removed lines do not count.
- commit-msg (`private-values-message`): the message up to the scissors line.
- pre-push, reached through `scripts/env_guard.py pre-push`: the whole history of every pushed ref (added lines,
  messages, author fields, an annotated tag's text). A value removed at the tip is still refused through the commit
  that added it.
- A refusal names file and line and the line of the LIST, never the value. No list, or no entry: `NOT ARMED ...
  Nothing was checked`, exit 0. A list that is unreadable or holds an entry shorter than six characters refuses.
- `tests/conftest.py` points `MMR_PRIVATE_VALUES_FILE` at a file that does not exist.

**Newly refused or reported:** on a machine that has the list, such a commit or push, and every push of a branch
whose history holds a listed value. `git cherry-pick` does not run the commit hooks.

**Exits and protective orders:** not applicable; nothing under `trader/` changes.

**Not built / handed back:** the commit that replaces every number in the tracked files; installing the push hook in
the main checkout (today it has commit-msg and pre-commit only: run `uv run python scripts/install_git_hooks.py`
once after the merge); the owner's look at the account-shaped string in the two reconnect test files. A push from a
checkout older than this commit runs the old script and gets no check.

**Tests:** `tests/test_private_values_guard.py`, `tests/conftest.py`.

## Merged last: C16, C39, D09, D17 and D53

These five units were merged in the last batch before this record was written. They are on the tree at `829fd8d9`,
so what follows is true of it; the entries are short because they were read from the code and the commits, not
written up in the form above. The run of the suite on that tree (2026-12-15, whole files in eight processes: 73,332
passed, 24 skipped, 794 expected failures) had ONE failure, which failed alone as well:
`tests/test_executor_emergency_sizing.py::test_a_contract_never_changes_what_a_call_does` lists every contracted
function of three modules and had no case for `submission_outcome.claim_never_sent`, which D09 adds. The next commit
on the trunk (`e6584f75`, that test file only) gives the table its case, and the file passes there (119 tests). The
suite as a whole has not been run since.

- **C16** - BUG-191, BUG-175. An order under a label that ENDS in the bare marker (`strat|mmr:`) went out naming no
  request, so the service could not match it to its own reservation: the working order was counted once as an order
  and once more as a reservation (held 1,500, SELL 500 working under such a label: the operator's SELL 1000 went out
  for 500, and a later close was DEFERRED behind an unconfirmed send until an operator settled it). The bare marker
  is now taken off and the request id appended as for any other label; only the reference changes. No MMR command
  sends such a label; an RPC peer or a strategy given such a name can. And the refusal of an opening under the
  in-memory order journal (U02) is preceded by one ERROR naming the request and the instrument (`DURABILITY
  DEGRADED: opening order NOT sent for intent ...`).
- **C39** - BUG-325, BUG-225, BUG-168, BUG-328: what the executor writes in the strategy log. An order the executor
  finds at the broker after it got no clean answer (approve's reply lost, or its result unrecordable) is taken over
  with the cooldown clock started for a CLOSE and one INFO line (`auto-executor: OPENING / CLOSING ... order(s) N
  taken over from the broker's record (...); awaiting fills`); before, a BUY signal seconds after such a close
  opened the position again (BUY 4, SELL 4, BUY 4). After a successful approve one WARNING names each working exit
  the strategy's close cancelled. The ERROR for a CLOSE filed UNKNOWN whose stop was already cancelled says that the
  holding may have NO stop and NO exit working and names the two `mmr strategies` commands. An opening stopped
  between its proposal and its approval (authority withdrawn, kill switch set, live arm removed) is one WARNING and
  one decision row. Not built, with the owner: the per-bar record of a taken-over close - with the cooldown at 0 or
  over, a BUY on the bar of that close still opens again.
- **D09** - BUG-85, the trader's half; decision 18 ("the snapshot states the proof in its own field").
  `Trader.execution_snapshot(intent_id=...)` carries two more keys: `never_sent` (true exactly when the durable
  journal answered, no claim row lists a reserved order, and the answering row is REJECTED or RETRYABLE) and
  `intent_claim` (`{'status', 'reserved_orders'}`). The decision is the pure `submission_outcome.claim_never_sent`.
  NOTHING READS THE KEYS YET: the executor's resolution of an intent left UNKNOWN after a clean refusal is not
  built, and the three BUG-85 markers of `tests/test_intent_unknown_after_clean_refusal.py` stay.
- **D17** - BUG-147, decision 73 ("replay journals each execution at its price"). An order that completed in several
  executions while MMR was not listening (a stop that filled during a restart) was journaled by the history replay
  as ONE row at price 0.0, `price_evaluable` False, when IB listed the receipts oldest first: a stop that sold 50 at
  9.40 and 50 at 9.30 read SELL 100 at 0.0, `strategies pnl` could not price the round trip and the proposal's
  outcome had no average. Inside a replay the journal now advances receipt by receipt (50 @ 9.40, then 50 @ 9.30);
  the tracker's row, which the executor and reduction coordination read, is unchanged. Newly permitted, only with a
  turnover cap switched on: a day on which such a fill left the turnover history unvalued refused every further
  opening (`unevaluable:turnover-history`); the fill has a price now.
- **D53** - BUG-43, the second edit; decision 56. The reason given for a rejected protective order (`IB REJECTED
  protective ...: <reason>`, in the reply, the trader's ERROR line and the executor's record) is `<status>:
  <message>` for the LAST log message that is not a notice by `ib_informational.is_live_order_notice`, and the status
  alone when every message is a notice. It used to quote a notice as if it were the cause. The verdict is untouched.

## On the trunk after this record's tree

The entries above describe the tree at `829fd8d9` (`e6584f75` for the one test file named under "Merged last"). The
trunk has since gained the commits of nineteen more units. They were read here from the code and the commits at
`f3ae013e`, not written up in the form above, and the whole suite has not been run on a tree that holds them. If one
of them is taken out again, the sentence it replaced in an entry above stands as it was written. The first nine
change a sentence of this record or of the manual and have an entry; the other ten are named at the end.

- **D20** - BUG-87, decision 14b ("Paper; revise the test that requires missing-means-live"). A `trader.yaml` with no
  `trading_mode` line, or the key with no value (`~`, `null`), read by a process with no `TRADING_MODE` in its
  environment, resolved mode LIVE: the live account, the live port, paper flag False. Measured through the real
  `from_yaml`, Container, Trader and StrategyRuntime on a file that configures both accounts: live account, port 7496,
  the trader's pin passing. Now every process resolves paper there (`service_identity.DEFAULT_MODE = 'paper'`):
  `ib_paper_account` or a non-empty `IB_ACCOUNT`, the paper port, paper flag True; a default-constructed `MMRConfig`
  is paper on the paper port. A mode that is stated is read as before: the variable beats the file, a word that is
  neither mode refuses, and an EMPTY `TRADING_MODE` still refuses. Newly refused: trader_service started on such a
  file with a LIVE account (`IB_ACCOUNT` naming one, or only `ib_live_account` filled in) is a paper trader now and
  its account pin refuses the start (`trading_mode is "paper" but ib_account "..." looks live`, or `no ib_account
  configured`), where it started live. Newly permitted: such a file with a paper account starts on the paper account
  and port. No order path is edited: the change decides what a process connects to when it starts. Tests:
  `tests/test_config.py`, `tests/test_identity_precedence.py`, `tests/identity_lattice_14b.tsv` (72 of 1,260 cells
  moved), `tests/invariants/test_service_identity.py` (BUG-87's strict xfail marker is gone).
- **D22** - BUG-122, decision 68 ("Refuse the disagreement: start nothing, exit non-zero, state both"). On a first
  run (no `~/.config/mmr`) the launcher runs the wizard and then wrote its own mode - its flag, or paper with none -
  over the wizard's answer and started every service in it: `./start_mmr.sh --live` with `paper` typed, or Enter
  (the prompt offered the template's `[paper]` whatever the flag said), reported paper and started the services with
  `TRADING_MODE=live`; no flag with `live` typed reported live and started them paper. Now, on a first run only:
  started with `--paper` or `--live` the mode prompt offers the flag's mode, so Enter writes it; and after the
  wizard, before "Start services now?", the mode the wizard wrote is compared with the mode the launcher would start.
  When they differ nothing is started (no service, no probe for the gateway), the status is 1, the output names both
  modes, whose each is, and the command for each (`./start_mmr.sh --live`, `./start_mmr.sh --paper`, with `--config
  <file>` when it is not the default file), and the file keeps what the wizard wrote. `--setup` is unchanged. Newly
  refused: a first run with `--live` answered `paper`, and one with no flag or `--paper` answered `live`, also when
  `n` is answered at "Start services now?" and under `--cli`. Not built: the BUG-148 half of the same decision (a
  key the file states on more than one line; one strict xfail in `tests/test_launcher_mode.py`). Tests:
  `tests/test_launcher_first_run_mode.py`, `tests/test_launcher_mode.py`.
- **D58** - BUG-64, decision 7 ("Fresh live quote: live-type, not halted, a tick within a configurable bound
  (default 60 s), not older than a recorded data loss; unknown age refuses; openings only"). What exists is the rule
  and its setting; NO ORDER PATH CALLS THE RULE, and BUG-64 is as it was (`mmr buy X --amount 9000 --market` on a
  halted stream whose last tick was six hours old placed 1,800 shares). `trader/trading/quote_usability.py`
  (`opening_quote_gap`, pure, contracted) answers None or one sentence naming the first clause that fails: no receive
  time; a receive time more than 2 s ahead of the clock; received more than the bound ago; received at or before a
  recorded loss of market data; a market-data type that is not LIVE; a halt status above 0. `ib_compat.quote_facts`
  reads those facts off a Ticker, and `Trader._opening_quote_gap` holds the rule over this trader's bound and
  `IBAIORx._md_lost_at`. The setting is `opening_quote_max_age_s` (default 60; `trader.yaml` or
  `OPENING_QUOTE_MAX_AGE_S`). In force today: a value that is not a number of seconds from 1 to 86400 (0, a negative,
  NaN, text, a boolean) does not end the start; it is a configuration finding (`NOT_A_QUOTE_AGE`, unit D27's
  mechanism): one ERROR, `status()['config_findings']`, every opening refused until the service is restarted on a
  usable value, exits never asked. The key is in `KNOWN_TOP_LEVEL_KEYS`. The purity gate was widened for this unit
  when it was merged (`datetime.fromtimestamp(x, timezone.utc)` in exactly that form); a change to a gate, for the
  owner. Tests: `tests/test_opening_quote_rule.py`, `tests/test_exits_with_an_opening_quote_age_that_is_no_bound.py`,
  `tests/invariants/test_quote_usability.py`.
- **D86** - BUG-26, decision 27 (4) ("Add an account-wide ceiling on opening orders per hour, default off;
  per-label counting stays"). `max_signals_per_hour` counts the last hour's opening submissions per owner label, so a
  caller that gives each order a label of its own never fills a bucket: limit 2, five opens under five labels, on
  either order path - all five placed. New limit `max_opening_orders_per_hour` (a whole number, default 0 = off,
  under `risk_limits:` or through the `set_risk_limits` RPC; `mmr risk` has no flag for it). On, an opening is
  refused once the opening submissions of the last hour by ANY owner have reached it (`account order rate limit
  exceeded: <n> >= <limit>/hour`); the count is the per-owner check's rows (`ORDER_SUBMITTED` without the exit-class
  stamp) with no owner filter, from the same read; forex openings count; a count that was not read refuses
  (`unevaluable:order-history-not-read`). Off, the gate's record has the entries it had, in the order it had them.
  The per-owner limit and the turnover caps are unchanged. Exits are neither counted nor asked. The shipped
  `trader.yaml` template documents the key; a build that does not know it treats it as an unknown `risk_limits` key.
  Tests: `tests/test_exits_at_the_account_order_ceiling.py`, `tests/invariants/test_gate_decision.py`,
  `tests/invariants/test_policy_keys.py`.
- **C40** - BUG-168, BUG-271 (the executor's half), BUG-270: what the executor says about a close that is not going
  out. `AutoExecutor._advance_close` could leave a close unsent at five bare `return`s: behind an entry or add of the
  strategy's own with no broker order; behind a protective stop attempt with no order number; after its stop was
  cancelled, while the account position cannot be read; as a submission whose outcome is unknown, waiting for the
  trader's proof; while the trader's position read or order snapshot stays incomplete. Measured: 4 shares held, an
  add whose reply was lost, a SELL signal and four management passes - no SELL at the broker and no record naming
  the close. Each is now ONE WARNING per close and cause in the strategy log (`auto-executor: CLOSE <id> for
  <strategy> conId <n> is WAITING and has NOT been sent: <what it waits for; whether the holding has a stop; the
  commands>`; an incomplete read only after it has lasted 60 s), and the PENDING answer of `mmr close` carries the
  sentence in a new key, `waits_for`. A stop cancel the trader REFUSES (rather than being slow to confirm) wrote
  `protective cancellation remains pending` once a second, naming no close; it is now one ERROR, `... is WAITING and
  has NOT been sent: the trader REFUSED to cancel the holding's protective stop <N> (<context>): <the trader's
  reason> ...`, said again every 300 s (`CLOSE_WAIT_REPEAT_S`, marked `(still)`) and once more when the reason
  changes; a refused cancel that no close waits on is one ERROR of the same kind. A deferral the executor predicted
  (unit D55) records the figures it was made on (`deferred_figures`) and is reported as the executor's own: `mmr
  strategies intents` says `exit not sent: the executor predicts the trader would defer (held 140; order #555 of
  proposal reserves 140) - the trader was not asked; examined again at the next retry (...)`, and the DEFERRED
  answer of `mmr close` and the WARNING end with the same words. Nothing is refused, sent, cancelled or retried
  differently. Not built, because landed tests require today's text or rows: a decision row per wait; the wait's
  sentence in `detail` of the PENDING answer, so the one-line text of `mmr close` does not print it (`--json` does);
  a WARNING for an entry of the running process that cannot be proven unsent; and the WARNING of a predicted
  deferral still begins `DEFERRED by the trader`. Tests: `tests/test_executor_waiting_close_says_so.py`,
  `tests/test_executor_refused_stop_cancel.py`, `tests/test_executor_deferred_close.py`,
  `tests/test_executor_waiting_close_exits.py`.
- **C23** - BUG-407. Two functions answered "does this recorded check refuse the order?" and disagreed on two texts:
  `gate_decision.check_refuses` did not refuse on `fail:<detail>` or a bare `unevaluable`, and
  `gate_evidence.disqualifies`, the placement chokepoint's reading, did. `check_refuses` now calls `disqualifies`:
  the state is the text before the first colon, compared exactly. No check writes either text today, so no order is
  judged differently. Tests: `tests/test_one_rule_for_a_refusing_check.py`, `tests/test_gate_decision_kills.py`.
- **D125** - BUG-19, decision 44. The `sleeve_fills` journal holds executions as executed and IB's position is in
  today's shares: 25 AAPL bought at $200 for a $5,000 target, a 2-for-1 split, IB shows 50 - the sleeve counted 25 of
  them as held and the next plan was BUY 25. A sleeve's journal quantity for a name is now the sum over its rows of
  quantity x K, K the product of `split_to / split_from` of the recorded splits (`corporate_splits`, history
  database) of that ticker executed strictly after the row's trade date and on or before the plan's date (the US
  trade date of now unless `--today` is given), summed exactly (45 shares after a 7-for-5 split are 63, where a
  double gave 62.99999999999999 and the planner floored it), then clamped to IB as before. One warning per name a
  split changed; the journal is not rewritten; `reconcile` and the journal check are unchanged. IB at a multiple of
  the journal with no split recorded stays outside shares. Newly refused, for `plan` / `propose` / `status` of a
  sleeve whose journal has rows: `SPLITS_UNREADABLE` (the split history cannot be read: `history_duckdb_path` not
  configured, no history database, no `corporate_splits` table, a failed query), `SPLIT_UNAPPLIED` (a recorded split
  of a journaled ticker with no usable ratio or execution date, or a ratio outside 1e-6 .. 1e6), `SPLIT_AT_HAND` (a
  recorded split executed within one session of the plan's date, before or after). The purity gate was widened for
  this unit when it was merged (a date named or parsed, `Fraction`, `Decimal`, a local's annotation); a change to a
  gate, for the owner. Tests: `tests/test_rebalance_splits.py`.
- **D124** - BUG-37, decision 44 (d). An approved sleeve order that crosses the account's position goes out as a
  reduction and an opening remainder; when the remainder is refused the proposal ends FAILED with the reduction
  placed, and `reconcile` read EXECUTED proposals only. Measured: 25 AAPL journaled, SELL 25 approved while the
  account holds 15, the 15-share reduction fills - the journal still said 25, and 20 AAPL bought outside the sleeve
  later were read as its own. A FAILED proposal whose `submission_outcome` says a reduction was SUBMITTED, with
  order ids, is now matched like an EXECUTED one for those orders (`fills.submitted_reduction`), by the proposal's
  side, and an order nobody observed is settled by receipts that account for the REDUCTION's quantity. Newly
  refused: `plan` / `propose` while such a reduction is unjournaled (`UNRECONCILED_EXECUTIONS`), still working
  (`ORDERS_WORKING`) or not settled by its evidence (`JOURNAL_UNCONFIRMED`). A FAILED proposal with order ids and no
  such block is ignored as before. Not covered: a crossing order whose opening half ended UNKNOWN leaves the
  proposal APPROVED with the block and no order ids, and is not journaled by this rule. Tests:
  `tests/test_rebalance_failed_reduction.py`, `tests/test_rebalance_failed_reduction_real_approve.py`.
- **C60** - BUG-345 (with BUG-343, BUG-344, BUG-347, named below). A repeated approval (`resume=True`, after a lost
  reply; in the running stack the caller is the strategy executor) was built from the proposal's metadata as it read
  at that moment - the conId, the owner label, the intent id and, for an amount-sized proposal, the size - and
  `update_metadata` merges any key into a row that is not terminal. Measured: BUY 40 placed, the reply lost, the
  intent id changed in the metadata, the approval repeated - a second BUY 40. Nothing in MMR rewrites those keys.
  Before a request leaves, approve now records it (conId, quantity, owner label, intent id) in a column of its own,
  `trade_proposals.submission_request`, written once on an APPROVED row; a repeat sends what the record holds. With
  no record (the claimer never reached transport, a claim made by a build that kept none, a record that cannot be
  read at that moment: one ERROR) the repeat is built as before, the size of an amount-sized proposal from
  `metadata['submission_quantity']`. The record is never a condition of sending. With `require_proposal_approval`
  on, a repeated OPENING whose metadata keys were changed after the first attempt no longer matches the changed row
  and is answered `Opening authorization refused`. Tests: `tests/test_approve_followups_exit_differential.py`,
  `tests/invariants/test_approve_sends_what_was_reviewed.py`.

On the trunk with no entry here yet, by the subject of their commits:

- **C12** (BUG-179, BUG-181, BUG-185, BUG-188) - the answers of `Trader._run_order_intent`: a request under an id
  that is taken by another checksum and whose record holds a reserved order is told `UNKNOWN: intent <id> is already
  claimed; reconcile reserved broker orders [ids] (...)`, and with no order under the id keeps the plain refusal; an
  UNKNOWN reply after a storage failure that follows the send names the broker order ids; the answers given before
  any placement carry the request id, and the replay of a stored refusal repeats "nothing was sent"; a payload that
  cannot be given a checksum is `malformed request: <why>; nothing was sent`.
- **C60**, the rest (BUG-343, BUG-344, BUG-347) - approve's `could not record the submission result` reply names
  the exits the placement cancelled; a list field of the trader's reply that is not a list cannot change approve's
  answer; a PENDING proposal with no creation time is refused as expired instead of raising.
- **C62** (BUG-342) - the dashboard's approval message names the exits the approved order replaced.
- **C44** (BUG-330) - `strategies adopt` without `--avg-cost` is refused for a holding whose contract states a
  multiplier other than 1.
- **C76** (BUG-370, BUG-371) - `mmr data query` names the instrument its bars belong to; `mmr history <source>
  --symbol X` downloads one listing or names the ones it could not choose between.
- **C77** (BUG-372) - `mmr data audit` leaves out and names a catalogue row whose conId cannot be read.
- **C81** (BUG-380) - `mmr data compact` refuses a host directory that the container volume shadows.
- **C57** (BUG-297) - the `market data RECOVERED` line says how many streams have ticked since the loss and names
  the ones that have not.
- **C59** (BUG-430) - a refusal's diagnosis prints `storage_connected` and `ib_connected` under their own names.
- **C100** (BUG-384) - a store that opens its default file in place of the path it was given says so at ERROR;
  which file is opened is unchanged.
- **D69** (decision 45) - tests only: the shared executor fixtures hand the executor a bar with a time zone.

## Not merged

Two units were merged and reverted, and are not on the trunk:

- **D16** - a proposal's order events end at the next submission under the same order number (decision 50, the upper
  bound BUG-45 still lacks). Its two new `deal.safe` functions in `trader/trading/proposal_outcome.py` fail the static
  purity gate (`tests/test_kernel_purity.py`: `getattr`, `next` and `datetime.timedelta` are outside the gate's
  vocabulary). To come back it needs the gate's vocabulary widened, the contract dropped from those two functions, or
  the helpers rewritten; the first two are the owner's choice. BUG-45's bound is pinned strict xfail again
  (`tests/test_proposal_outcome_bounds.py`).
- **D59** - tests only: a quote handed to an order path says when it was received and of what type. Its test stand-in
  stamps a quote at each read, which makes the spec property
  `tests/invariants/test_approve_sends_what_was_reviewed.py::test_a_metadata_dict_is_not_a_channel_between_two_proposals`
  fail (two proposals of one test store two receive times, and the property compares the stored metadata whole). It
  needs the owner's word on that property, or a stand-in whose stamp cannot differ between two proposals of one test.

Parts of merged units that were built and taken out again (the tests of today's behaviour are on the trunk, the
repair is not):

| Unit | Part | Why it was taken out |
|---|---|---|
| U03 | The exchange-rate rows of BUG-17 | It refused an amount-sized exit that was sent. Built later under decision 54 (D130). |
| U06 | BUG-99, propose judging a MARKET entry's legs against the instrument's own quote | It refused or delayed proposals the server places as exits (75 of 190 scenarios). |
| U07 | BUG-61, both halves | An exit refused at the approved-amount match; a sub-cent debug BUY limit placed where it is refused today. Decisions 61 (leave it) and 57 (retire `debug`, not built). |
| U08 | BUG-11, coordination cancelling only orders this client placed | It deferred an exit that is sent today and cancelled a working stop that is kept today. Decision 12, not built. |
| U11 | BUG-22, a conId written in quotes | Every shape of the repair sent a time exit later or not at all. Decision 58: D74 is its first step, the strict loader is not built. |
| U17 | Moving the helpers' host working directory | It lost an exit under a relative `TRADER_CONFIG`. |
| U18 | `track_position` refusing a malformed record | The refusal ends the helpers block before a later exit. |
| U23 | BUG-70, the three catalogue writers | It stopped exits that resolve through a stored row (69 of 228 runs). Decisions 21a / 28, not built. |
| U24 | BUG-08 / BUG-40 as an executor-side gate, BUG-21 | It refused or resized an executor BUY the server classifies as an exit. Decision 8 was built as D71; BUG-21 stays pinned. |
| U27 | BUG-23, the portfolio summary serving a remembered row | Every shape delayed `close` / `close-all` / `protect` to a second attempt. Decision 11, built for one case in U28. |
| U29 | BUG-13, withdrawing the proposal of an abandoned opening | It refused a later approval that covers a short. |
| D03 | BUG-38, an automatic release needs its audit row | It made coordination cancel the owner's working stop and cut a close. |
| D25 | Decision 36, a strategy's own SELL while it is not RUNNING | Executed, the SELL gets the executor's close, whose failure modes the answer does not accept. |
| D109 | Decision 41, own-quote sizing of an option, future or pair proposal | Under the shipped sizing configuration it stored exits unsized that are sent today. |

Not built by decision: BUG-51 (approve's refusals before the claim carry no `not_submitted`) was dropped by decision
19. BUG-04 (an exit sent in full after its position shrank) is accepted behaviour by decision 3 (D33).

Units that were planned and are not yet built or not yet merged have no entry in this record. Three of them are named above because merged
units depend on them: D06 (the executor's half of BUG-62; nothing reads `operatorReleased`), the executor's half of
decision 18 (nothing reads `never_sent`), and the strict loader of decision 58.

## Open questions for the owner

Every "Not built / handed back" line of the entries above, one line each, with its unit. A line that ends in a
question mark waits for an answer; the others are decided and not built, or are known limits that nobody has been
asked about. The entry has the measured case.

### Orders and exits

- A quantity of 0 sent with an amount, with the proposal requirement off, is still sized from the amount and placed; an opening option order that states both a limit and `--market` is still placed; a quantity of 0 with an amount and a failed snapshot still logs a false WARNING (decision 6, not built). [U01, U22, C9]
- The direct path stays stricter than the approve path: a MARKET order with a limit above the market is valued at that limit, and a plain MARKET order whose side of the book is unset is not evaluable (decision 6). [U26]
- A direct close whose position read raises once at the server's read is refused whole ("unreadable = the whole quantity is opening"); no numbered decision accepts that. The same path refuses a direct close while a new connection is still receiving its positions (by reading, not measured). [U01]
- BUG-348: the hand-over of the authority to open from `Trader._place_order_simple` to the executioner needs one line in the spec fixture of `tests/invariants/test_proposal_gate_split.py` and a text revision of one landed test; `_TWIN_OF_BUG_59B` stands. Does the owner allow both? [C15, U01]
- Retiring the `debug` flag (decision 57) is not built: `helper_create_order` still shades a debug BUY limit twice. [U07]
- Orders this client did not place hold their shares, and MMR never cancels one (decision 12): not built in reduction coordination. The BUG-11 strict xfails remain, a cancel request for another client's order NUMBER is still written, and what an exit does about id-less manual orders is unchanged. [U08, U33, C26]
- Putting exits back after a refused or rejected `close` (decision 4: check first, restore after an IB rejection on an operator command) is not built; nothing is put back except by `protect`. [U19]
- Exits that coordination cancelled before a send that a closed socket refused are not put back when the link returns. Should they be? [D04]
- Decision 11 (`close` takes side and size from the positions read when the cached row has no size or reads zero) is built for one case: a stated quantity against a reported short. A SELL, and a whole-position close, from the positions read alone are not built; BUG-23's strict xfails remain. [U27, U28]
- A cancel-all that raises still ends `close-all-positions` before any close (decision 5b, not built); so does a report to a closed stdout. [U28]
- What does a requested quantity of 0 or NaN mean for `close`? [U28]
- Does decision 3 (an exit keeps its size when its position shrinks) cover a protective order - a new stop left resting over a flat position? Also unanswered: a stop that part-fills while the position feed lags, and a resumed close re-sending its recorded quantity. [D33]
- A partly placed `close` still prints `submitted` with the requested size (only the note says N of M); under an empty positions read `close-all-positions` still cancels every working order and then closes nothing. [D34]
- A close that a readable-but-wrong position read (a flat answer) classifies as opening is refused when its legs are on the wrong side of the market. [U32]
- Acting on the survivors of a multi-leg placement (decision 32): cancelling an unfilled entry whose protection is dead, keeping or replacing the legs of a part-filled entry. Not built; a leg ended a moment after the entry's verdict still answers success. [U34]
- Decision 42 is not built: no `proposals settle`, no pending-only `reject --all`, no UNKNOWN reply for a lost final transition. No operator act completes the APPROVED row that an UNKNOWN multi-leg reply leaves. [U05, U34, D80]
- Converting a WORKING entry whose stop leg was cancelled by hand places a new stop at the dead leg's price. [D50]
- Keeping an order behind one of the five notices (decision 48) has four consequences the answer does not name: the placement holds the order lock for one 4 s wait per order; a cancel of the replacement confirmed after the wait leaves nothing working; a kept order IB ends later is not replaced; a replacement whose execution receipt precedes its first status reads `IB REJECTED` and the old stop is put back at its old size. They are with the owner. [D52, U09]
- A stop that covers the whole attributed holding while the ACCOUNT holds less is left and nothing is said. Should the account's quantity be compared too? "Held" in the ERROR is the attributed quantity, and a stop reported with status `Unknown` is not counted as working. [D54]
- A predicted deferral still waits when no single foreign order covers the position and together they reserve all of it (one blocking OCA group: the executor cannot see OCA fields). After a release the trader may defer on capacity the executor cannot see, with the holding's stop already cancelled: should the trader be asked before the stop is cancelled? A released close can be cut by the trader's clamp. [D55]
- An opening currency-pair order whose position READ FAILS is placed on both paths whatever the working-order book says; a position row whose size is IBKR's unset sentinel is believed as a long (BUG-146, pinned by decision 72). [D67]
- Rows already stored with an unreadable `close_by_time` still break `open_position` / `ownership_snapshot` for every holding; on an early-close day a `close_by_time` with a timezone used to fire and such a holding now has no time exit; `kept_close_by_time` is a contract no symbolic pass runs. [D71]
- A holding has no history backfill of its own (decision 58 asked for it). Built, it delayed a loaded strategy's own SELL: a lane of its own for holdings, or a bounded delay the owner accepts? [D74]
- The blank-field refusal of decision 26 exists and is not in force: no order path passes `opening=True`. Wiring it fails tests the brief does not name. Reword the venue reason, or revise the two spec states? Once wired, an SDK-built opening option order would be refused under any venue rule. [D84]
- The tick-priced stop: is any roster row's stored `minTick` above 0.01, or wrong? After an add that leaves the entry at or under one coarse tick the old stop is cancelled and nothing replaces it: should the tick plan be asked before the cancel? [D110]
- A trim stated as a 16- or 32-bit numpy float is not sized exactly. Should it be? A numpy integer target inside the position sends its trim and the reply is `UNKNOWN: ... not JSON serializable`. [D113]
- Does IB accept the direct route where it accepted SMART for a blank-exchange non-US listing? Not measured. Should the table of US venues grow (MEMX, CBOE)? [D114]
- A FOREX order whose position cannot be read, with the approver tier on, the USD rate row a sentinel and the pair quoted in a non-USD currency, was placed and is now refused by the tier; it may be a close. Does the owner accept it? The SDK's own `float()` of NetLiquidation and of the rate rows is untouched. [D130]
- A valuation that underflows stays an evaluable zero (decision 61); the three strict xfails in `tests/invariants/test_order_notional.py` wait for the owner-signed re-wording. Two neighbours stay open: the retry of a DEFERRED exit under an approved amount can be refused as a reused intent id, and with the approver tier off the concentration check reads an underflowing product as 0 and places the opening. [D133, U07]
- In the gap between a fill and its position report, other working orders on the opening part's side are still netted against the stale holding. Counting them from flat needs the position the split was made from. [C22]
- The approve door still answers the bare `UNKNOWN: competing reduction cancellation not confirmed`; a landed test requires that text. [C26]
- `to-market` does not say when a trailing stop or take-profit was not carried over, and does not use the words of questions 144 and 196; a lone order of another client ends at the server's cancel. Each needs new statements in `MMR.to_market`, which a landed test counts: may that count be revised? [C33]
- `cancel-all` still reports `Failed to cancel: [ids]` with no reasons. [C32]
- A close that waits has no decision row of its own; its sentence is in `waits_for` and not in `detail`, so the one-line answer of `mmr close` does not print it; an entry of the running process that cannot be proven unsent has no WARNING; the WARNING of a predicted deferral still begins `DEFERRED by the trader`. Each needs a landed test revised. [C40]
- The fresh-quote rule for openings (decision 7) is written and no order path calls it: an opening is still sized and valued on a quote of any age, type and halt state (BUG-64). [D58]
- An exit handed to a half-open socket is not uniformly UNKNOWN: a plain close, a limit close and a protective stop are written to it and answered success. Unchanged; to be read beside the four-probe window. [D08]
- Own-quote sizing of an option, future or pair proposal (decision 41): store such an exit unsized and say so, size on the own quote without the spread penalty and minimum zeroing a non-stock proposal, or leave it? [D109]
- A strategy's own SELL while it is not RUNNING (decision 36) is still skipped: executed, it gets the executor's close, whose failure modes the answer does not accept. [D25]
- An opening or add judged while another working BUY's fill report is not a number leaves the executor's intent UNKNOWN in the running process; resolving it from the trader's journal (decision 18) is built on the trader's side only (D09: the snapshot states `never_sent`) and the executor does not read it. The strict xfail in `tests/test_executor_raised_refusal_filing.py` and the comment in the arm still read "decision needed". [the narrowing of the exception arm]

### Journals, reservations and reconnects

- The outage guard of decision 17b (`execution_snapshot` starts no replay on a disconnected socket) is not built: 108 rows of `tests/test_execution_snapshot_scope.py` require today's behaviour. May those rows be revised? [D01]
- For an order that stays unreadable on every replay the degraded state does not end, the operator's settlement refuses and the answer names no release. The bound "after two refused replays the snapshot leaves the replay to the 30 s retry" is not a sentence of the owner's answer and can be dropped. [D02]
- BUG-38 (an automatic release needs its audit row) is not built. Defer such an exit whole with nothing cancelled, or treat the claim like any unconfirmed send in its first 30 s? [D03]
- The operator's release of a journal-only row must not be used before paper measurement M-A2 is on record. A journal-only row under another client's id keeps the old refusal; the executor's half (D06) is not built; the restated property of `tests/invariants/test_stale_checkpoint_release.py` needs the owner's signature. [D05]
- If a first-connect setup keeps failing, the service is up, refuses opens and reconnects at every backoff step: the rule needs a bound or an alert once M-A3 has been measured. [D07]
- Owed as a test: `sdk.approve` and the AutoExecutor filing the "already reserved" reply as UNKNOWN were read, not driven end to end. [D13]
- `tests/test_intent_exception_arm_statement.py::test_nothing_is_stated_when_the_journal_that_was_read_is_not_the_one_in_force` was revised although the brief did not name it; accepting it accepts the rule on the approve, protective and resize operations, which decision 71 was not asked about. [D14]
- The order-id floor is not a high-water mark of every id the process reserved: with the durable journal unreadable at a connection's first order, durably reserved ids are not in the floor; a released in-memory reservation leaves it; an id used only in memory before a restart is not known to the next process. A landed property requires today's ids. [D18]
- A released, never-sent order number can be issued again and then carries two `ORDER_SUBMITTED` rows. [D04]
- An order intent whose RPC handler ended cancelled is left CLAIMED in the server order journal with nothing reserved; a retry under the same id is answered "already claimed". [C10]
- What should a request under an id that another checksum holds be told when the claim that holds it has not ended and holds no order (CLAIMED after a cancelled wrapper, UNKNOWN)? It keeps the plain refusal `intent ID reused with a different account or payload`: an UNKNOWN that names no order would hold a strategy's close with nothing to reconcile against. [C12]
- After the ticker broadcast's rebuild allowance is spent, any later publish request brings the whole broadcast back; pinned as today's behaviour, decided nowhere. [U20]
- A proposal's order events have no upper bound when IB re-issues the number (decision 50; D16 is not on the trunk). Shares the broker's cumulative figure reports beyond the rows read leave the average that of the rows read (not asked). [U21]
- `RiskGate.evaluate` called synchronously still raises on a failed history read (no order path calls it so): may the characterization test that requires the exception be revised? An exit behind a direct opening refused for another reason while the database is held still waits out the store's retry for that refusal's row. One test was revised though the brief did not name it. [D43]

### Approval, proposals and roles

- A `submission_quantity` written into an APPROVED amount-sized row is what a resume sends only when approve kept no record of the request it sent (the claimer never reached transport, the claim was made by a build that kept none, or the record cannot be read at that moment). [U05, C60]
- BUG-99: may `propose` judge a MARKET entry's exit legs against the proposed instrument's own quote, and wait for it, when its own position read does not show a position the server will see? May an opening option or future proposal wait for its own quote, or should the stored quote change only where one is already asked? A position-crossing entry counts as a reduction for the record (no quote, no estimate). [U06, D45]
- The pinned conId is not compared with the reviewed symbol and is not in TRUSTED (decision 24, not built). [U06]
- BUG-13: may the executor withdraw the proposal of an opening it abandoned, although approving that leftover later can cover a short? A stuck OPEN whose number now names another proposal (decision 18) is not built. A refusal at the identity's second read leaves the BUY proposal PENDING and approvable by hand for its TTL. [U29, D23]
- Two exit-class orders are no longer sent by the executor's hand when a proposal number is crossed (another owner's exit nobody approved; one its owner approved and the trader never sent). Both were put to the owner; no numbered decision accepts them. [U29]
- A contradicting `PAPER_TRADING` is one ERROR and does not refuse the start. [D23]
- A negative approver threshold at the tier's own point is still read as off (a landed test requires it). Only a Trader acts on configuration findings. [D27]
- `reject --approved` and `proposals settle` have no role row because neither exists; `reject` is a RETIRE row, so a flag added to it without its own rule would be open to both roles. [D80]
- Should a mistyped `MMR_ROLE` still be allowed the de-riskers (cancel, close, protect)? Today it is refused everything. [D81]
- `daily_pnl_alert_pct`, `risk_hhi_warning` and `compact_after_cycle` of the loop skill are still read by no code and documented as if they acted; a saved configuration that carries a deleted key gets no notice. [D94]

### Configuration, start-up and the strategy service

- May a start that gives up waiting for the gateway leave `trading_mode` unwritten? Today it launches nothing and still rewrites the line. A relative `TRADER_CONFIG` exported with no `--config` is read in two directories: which is meant? [U04]
- The wizard writes a typed `Live` as `live`; the other reading of "only paper or live" refuses it. Its seven other prompts still write their answers into `sed` unvalidated. [D21]
- The other half of decision 68 (BUG-148: a key the file states on more than one line, at the wizard) is not built; which of two repairs was meant is with the owner. [D22]
- Re-arming after a gauntlet PASS recorded after a DISARMED load (decision 49; the other half of BUG-48) is not built. Not read: what `MMR_GAUNTLET_ENFORCE` holds in the running strategy_service's environment (M-B3). [D28, U11]
- A restart before an unsaved disable landed forgets it. An ENABLE that could not be saved is not retried: should it be? [D31]
- A conId written in quotes is still looked up as a ticker and that listing subscribed (BUG-22; the strict loader of decision 58 is not built; two strict xfails in `tests/invariants/test_tick_routing.py`). A retired mapping of conids is still read by its keys: name it at ERROR, or stop matching once the strict loader lands? [U11, C45, C46]
- The roster fallback of `mmr_cli._strategy_config_path` and the template `trader.yaml` keys still name `~/.config/mmr/...` literally: a test's write there is caught, a read is not. `scripts/sleeve_upkeep.py` keeps its own hard-coded default. [C94]
- On the host a skill helper's command is still started in `<repo>/skills`. Move it and require an absolute `TRADER_CONFIG`, or leave it and have `strategy_create` pass an absolute directory? [U17]

### Command line, reports and the skills

- Totals that add two currencies in the `portfolio` header and `strategies pnl` (decision 51: per currency) are not built. [U15]
- An UNKNOWN option order has no intent id to reconcile by. [U22]
- BUG-70: may a catalogue writer (`universe add`, `data migrate-symbols`, the conId registration of `strategies deploy`) be repaired although exits that go out today stop (decisions 21a / 28)? What `universe import` may store (decision 28) is not built. [U23]
- A bare currency (`forex snapshot EUR`) is still quoted as its USD pair (decision 21b, not built). [U30]
- May `track_position` refuse a side that is not LONG / SHORT, a non-positive entry, a wrong-signed threshold or a symbol that is not text? Should a NaN threshold be named, and is an infinite threshold the way to say "no target"? With a symbol that is not text tracked, the cycle pass and `start()` still raise. [U18]
- A helper's child that dies silently still hands back `''` or `Failed to parse JSON`; `propose` keeps a 30 s budget equal to its RPC's; a caller-supplied intent id (decision 29) is not built, so a blind retry still places twice. [U25]
- `universe create NAME` over a stored name still writes an empty universe over it (the other half of decision 9): the refusal needs a landed fixture step revised. May it be? With `--conid`, a universe that has no rows answers `is empty`, exit 0; without it a row of the same conId under another ticker goes too. [D99]
- The console still reads `:name:` in a message as a pictogram code. [C1]
- The start and backfill lines for an unanswered conId still print the strategy object, not its name. [C46]
- Two landed tests that pinned BUG-341 were revised with the repair: does the owner accept the revisions? A watchlist key that is not text still ends a due cycle in `TypeError`. [C67]
- `IBHistoryWorker.connect` has a handler of the same shape as the one repaired for BUG-132, untouched. [C7]

### The rebalancer and the sleeve tools

- An order whose terminal status is never observed keeps `plan` / `propose` refused (`ORDERS_WORKING`), and no operator release exists. [U14]
- A crossing sleeve order whose opening half ended UNKNOWN leaves the proposal APPROVED with its reduction recorded and no order ids: what that reduction sold is not journaled. [D124]
- IB at a multiple of the journal with no split recorded is still read as outside shares, and a split executed within one session of the plan's date refuses the plan (`SPLIT_AT_HAND`) rather than choosing a basis: nothing establishes the instant at which IB's position and quote change basis. [D125]
- `plan` / `propose` of a sleeve with EXECUTED proposals show `JOURNAL_UNCONFIRMED` with `(IB_UNREADABLE: ...)` inside: should the bare code be shown? `lowfreq_live`'s own position read still takes an empty frame for an empty book. [D121]
- The price contract does not say that the result is one of the snapshot's own numbers; only tests hold that. [D122]
- `deal.safe` is not on the two new functions of the journal check because the package's allow-list permits no other spelling: should the allow-list be revised? An IB execution correction under a new execution id refuses until `reconcile` runs, and `reconcile` adds it beside the old row: is that double count to be handled? `docs/MUTATION_REBALANCE.md` cites mutants by numbers that have moved. [D123]
- `sleeve_spec` accepts a JSON `Infinity` capital and passes `inf` on. Should it refuse? [D131]
- BUG-137 was built as the adapter handing NaN on, not as the flag turned False: is that form accepted? Another account's working SELL still matches this account's APPROVED proposal. [C4]

### Backup, restore and storage

- A `-shm` that is a dangling symlink or a directory is accepted in a restore target and leaves a restored journal that cannot be opened. Should that one name join the by-name list (decision 52 keeps the list)? [U16, D129]
- Host snapshots written into `backups/` under the override before D128 stay there and `backups/latest` may name one; nothing reads `backups_host/` for freshness. [D128]
- BUG-144: `lock_retry.is_lock_contention` still answers "held" for any text that mentions lock or conflict. Retire the strict expected failure, re-point it, or change the classifier? Backup and compaction still catch every `duckdb.Error` and look for "lock" only. [C3]

### Tests, gates and tooling

- The purity gate's vocabulary (`tests/test_kernel_purity.py`) was widened when four units were merged: `bytes` / `bytearray` (U28), two names (D27), `datetime.fromtimestamp(x, timezone.utc)` in exactly that form (D58), and a date named or parsed, `Fraction`, `Decimal` and a local's annotation (D125). A change to a gate, for the owner. [U28, D27, D58, D125]
- The mutation floors of `protective_stop.py` and `resize_plan.py` are not re-recorded. [D110, D113]
- 22 tests of `tests/test_invariants_guard_judge_rules.py` are skipped until `tests/invariants/execution_spec.py` exists; a property file moved into a directory pytest does not search passes the hook (the suite's wiring test catches it); the sentences for `tests/invariants/README.md` are the owner's to add. [C91]
- The private-values guard: the commit that replaces every number in the tracked files is not made; the push hook is not installed in the main checkout; the account-shaped string in the two reconnect test files waits for the owner's look. [C99]
- Stale markers: the comment in the exception arm of `Trader._run_order_intent` and the strict xfail in `tests/test_executor_raised_refusal_filing.py` still read "decision needed: new" although decisions 18 and 19 are taken; one strict xfail with an out-of-date reason stays in `tests/test_setup_subscriptions_wiring.py`; the docstring of `tests/invariants/test_stop_price_tick.py` still says "xfail: BUG-111". [the narrowing of the exception arm, D07, D110]

### Owed before the trunk is deployed

These are in the entries under "Checks owed on the paper account"; they are collected here because each can make a
healthy stack refuse something on its first day.

- Restart trader_service before strategy_service and before a newer host CLI is used: an older trader does not know `get_trading_identity` (every executor open refused) or the reduce-only close (every `mmr close` answers that it was not sent). [D23, D34]
- A live stack must STATE its mode: `trading_mode: live` in the file, or `TRADING_MODE=live` in the environment of every service. With neither, every process is paper, and trader_service on a live account refuses to start at its account pin. `start_mmr.sh` and the container entrypoint export the variable; a service started by hand has only what its file and environment say. [D20]
- Read `MMR_GAUNTLET_ENFORCE` in the running strategy_service's environment: anything other than nothing, `0` or `1` loads every strategy without a PASS DISARMED. Compare the services' environment with the configuration findings (the deployed `trader.yaml` was read: no finding); an `opening_quote_max_age_s` / `OPENING_QUOTE_MAX_AGE_S` stated anywhere must be a number from 1 to 86400. [D28, D27, D58]
- No entry of the live `strategy_runtime.yaml` may have a conId that is not an integer, and no script may pass `--config` to `start_mmr.sh` unawares; export `TRADER_CONFIG` absolute. [U11, U04]
- Read-only, in both trading databases: `SELECT strategy, conid, close_by_time FROM auto_exec_positions WHERE status='OPEN'`. [D71]
- Read the roster rows' `minTick`. [D110]
- Per sleeve: `python -m trader.rebalance reconcile --sleeve NAME --dry-run --json` - `working` and `unjournaled` must be empty, or the next `plan` refuses at once; `status NAME --json` must answer in steady state. A sleeve whose journal has rows needs the history database and its `corporate_splits` table readable where `plan` / `propose` / `status` run (`history_duckdb_path`), or they answer `SPLITS_UNREADABLE`. [U14, D123, D121, D125]
- Look once for the WARNING `could not read NetLiquidation` on a healthy account, and compare the currencies with a rate in `status` / `session` before and after. [U03, D130]
- Do not use `reservations settle` on a journal-only row before M-A2 is on record. [D05]
- On the host, look at what `backups/latest` names. [D128]
- Run `uv run python scripts/install_git_hooks.py` once after the merge. [C99]
