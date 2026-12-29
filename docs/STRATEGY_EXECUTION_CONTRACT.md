# Strategy execution contract

This is the execution contract as the code keeps it today. It was written for
the September 2026 remediation and has been revised through the December 2026
remediation, to the tree published on 2026-12-19. Validation and known limits
of the September work are recorded in [the remediation report](REMEDIATION_2026-09-08.md).
The [original review](ARCHITECTURE_REVIEW_2026-09-08.md) records the earlier
counterexamples. How the order path was verified in December 2026, and what
that verification does not cover, is in [the verification summary](VERIFICATION_2026-12.md).
The repairs, unit by unit, with the tests that hold each, what was seen on the
paper account and the limits that are still open, are in
[the December record](REMEDIATION_2026-12.md), and the end-to-end execution
model, which judges what reaches the broker by a specification of its own, has
[its manual](EXECUTION_MODEL.md). That evidence is bounded: tests, a modelled
broker and the paper account, and nothing measured on a live account. The
[human-owned invariants](../tests/invariants/README.md) remain authoritative.

The contract separates a signal, submission, broker acceptance and execution.
Only observed executions establish strategy inventory. Neither a successful RPC
nor a proposal marked `EXECUTED` promises a fill.

```mermaid
flowchart LR
    Feed[Market feeds] --> Bars[Completed bar buffer]
    Bars --> Worker[Strategy child process]
    Registry[Deployment generation] --> Worker
    Worker --> Queue[Bounded execution queue]
    Human[Human or model SDK] --> Execution[Trader execution service]
    Queue --> Intent[Durable strategy intent]
    Intent --> Execution
    Execution <--> Journal[SQLite intent and execution journal]
    Execution <--> Broker[IB]
    Journal --> Audit[DuckDB audit event store]
    Manager[Independent position manager] --> Execution
    Intent <--> Manager
```

## Identity and supported deployment

An instrument is identified by its exact conId. Symbol matching cannot authorize
an exit or transfer ownership. The trader pins its broker account and verifies
paper/live mode. The strategy executor asks the trader for that account and mode
before each opening and applies live rules unless both say paper. Quantities, security type, currency and multiplier are resolved
before the opening portion is authorized.

Native contract definitions retain the broker-supplied multiplier through
catalogue storage and contract conversion. Missing or invalid derivative
multipliers refuse notional sizing and opening valuation. Definitions stored
without a multiplier remain readable but require a catalogue refresh to obtain
that value; no derivative multiplier is inferred from the symbol or security
type. The existing multiplier-of-one default for stocks and forex is unchanged.
Within the requested catalogue scope, conflicting multipliers for the same
conId, security type and currency refuse resolution before a venue copy is
selected, including when one entry is missing the value. Numerically equal
positive values such as `100` and `100.0` agree. Fresh and cached lookups
consider the same complete candidate set and preserve its order; integer
conIds and numeric ticker strings remain distinct. Mutations through one
accessor serialize with its lookups and invalidate its cache. Writers using
another accessor or the object store directly must invalidate other readers
or restart them before relying on refreshed catalogue metadata.

A deployment has a fresh generation, source SHA-256, class, effective typed
parameters and effective-configuration hash. The same parameter conversion is
used in research and live execution. The hash covers the strategy source and
configuration; it does **not** attest installed dependency versions or an entire
container image. Gauntlet records match both source hash and class. CLI
deploy/enable requires a PASS. Direct YAML runtime enforcement requires
`MMR_GAUNTLET_ENFORCE` set to any value other than empty or `0` (write `1`; any
other such value also logs an ERROR); unset, empty and `0` remain warn-only.

Under runtime enforcement a deployment loaded disarmed for want of a PASS is
armed by a PASS recorded afterwards only when the operator runs `mmr strategies
enable NAME` or `mmr strategies reload`: either replaces it under a new
generation and subscribes it in the same call. The reconcile loop, a service
start and the reload behind a `strategies deploy` / `undeploy` never arm it.

`strategies deploy` writes YAML atomically, requests application, and checks the
runtime's applied configuration. A saved file with no runtime acknowledgment is
reported as application unconfirmed. Removal, replacement and disable revoke
opening authority when applied or observed by the runtime. Explicit control
requests apply this revocation synchronously; direct YAML or source edits await
the reconciliation loop, normally every 30 seconds. A queued BUY checks its
generation again when executed. Failed replacements cannot retain the
superseded opening authority. An entry of `strategy_runtime.yaml` the runtime
refuses for a missing field (`bar_size`, `module`, `class_name`) or a
`pyramid_max_adds` / `trade_amount` that is not a number is a failed
replacement in this sense: the deployment loaded under its name is retired,
every other entry of the file is applied, and the refused entry is named at
ERROR, in the reload answer's `warnings` and in the pulse. A file with no
`strategies` list is refused whole (nothing applied, nothing retired) and
offered again at every pass; neither refusal stops the service from starting. Source changes are checked even when the YAML
timestamp is unchanged.

When a runtime retires, it revokes opening authority before cleanup starts.
The worker rechecks that authority after sizing and again after the final
trader identity read. An approval already underway can still reach the broker.
The executor closes admission, drains accepted work and exits before the
supervisor starts another runtime on the same journal. A blocked broker call
delays replacement and produces a warning every five seconds.

A timeout waiting for an operator action leaves the outcome unknown. The
action can still run after the caller returns. Inspect holdings, orders and
`mmr strategies intents --all` before repeating it. A submission refused
because the executor is shutting down never entered its queue.


Live strategies must implement `on_prices`. Classes implementing only `on_bar`
or `on_panel`, and weekly/monthly live intervals, are rejected explicitly.
Panel research results do not imply live portfolio-rebalance support.

Strategy import, construction, installation and callbacks run in a spawned child
process. It receives a price-frame copy, context and read-only data facades, with
no supported trader/runtime mutation API. Default budgets are 60 seconds for
initialization, 5 seconds per callback, 32 MiB per serialized frame, and a
pending queue bounded by the number of instruments the strategy is subscribed
to (never fewer than 8). Timeout, process exit
or overflow puts that strategy into ERROR and revokes openings. Stateful
callbacks are not silently allowed to skip an overloaded bar.

A callback's result response is `{kind, signal}` and, only when the child has
something to report about the exit rule of a BUY signal, a third key `note` =
`{level, value, text}`: a close-by time that is empty or zero (read as no time
rule) or one whose named zone is dropped on the way. The parent logs it once
per instrument, level and value and never acts on it; a malformed note is
ignored, and one worker says at most 32 different notes. MMR does not refuse or
resize an entry for a malformed exit rule or probability: a rule that cannot be
kept is dropped with an ERROR (the holding has no time exit) and a probability
that is not a finite number is sized at full confidence. Validate both in the
strategy.

This process boundary limits failures; it is **not an OS security sandbox**.
Python has the service user's filesystem/network privileges. A per-process
memory limit is optional and Linux-only; the default does not impose one.
Only trusted code should run under the service account. There is no durable
checkpoint of arbitrary strategy Python state: restart reconstructs the
strategy and its declared historical context.

## Bars and callbacks

Intraday indices are UTC bar-start instants. Daily indices are midnight-UTC
**session-date labels**, not market-open instants. Daily live aggregation follows
the venue session, including sessions crossing midnight UTC. Historical venue
midnight and UTC date labels normalize to the same session identity.

Historical and live frames both exclude the forming interval and apply session
filtering to all rows. Known lunch breaks are excluded. Daily bars become
eligible after the session's configured close, including extended hours where
the calendar provides them. Unknown calendars and calendar lookup errors retain
the existing logged fail-open data policy. This is distinct from execution risk
inputs, which fail closed for new exposure.

History reads that fail are retried; downloaded history invalidates cached
frames. Declared historical lookback is respected. A completed read is not a
proof that every expected bar exists: a vendor can return gaps or an empty
range. Strategies must handle short/empty data. The runtime does not invent
missing bars.

One incremental bar buffer is shared per instrument/interval. Same-interval
quotes update scalars rather than repeatedly resampling retained history. Raw
health/sample ticks are capped at 2,048 after a buffer is established. Each
worker receives a copy, so its changes cannot alter another strategy's input.
Old ticks cannot rewrite already delivered bars, and dispatch watermarks are
monotonic within a runtime generation. A revision to an already dispatched
historical bar is not replayed as a fresh live decision.

Cumulative volume starts from the first observed value; subscribing midday
does not assign the entire day's volume to one minute. The first interval
contains observed data only, not reconstructed pre-subscription trades.
After an outage of the whole feed the first bar is handed over once with the
volume the counter shows: a BUY on it is dropped, an exit is not. Its volume is
corrected when the next bar completes.
The normalized OHLCV interface does not provide a complete trade-versus-quote
provenance or vendor-correction feed. Tick aggregation, historical vendor bars
and research fills are not promised to be numerically identical.

Stored bars pass required-schema and structural-quality checks. Invalid rows
cannot enter `tick_data`. Quarantine is auditable during normal storage
operation; a quarantine write failure is logged while valid bars can still be
committed. No claim is made that failed storage durably captures every rejection.

## Submission and reconciliation

| Observation | Meaning and caller obligation |
|---|---|
| Queue admission | Work entered bounded process memory. This is not a durable receipt. |
| Durable intent | A stable intent ID was committed before broker submission. Query/reuse that ID. |
| Rejected before broker submission | Validation or opening policy refused the request. Inspect the reason. |
| Submitted | Order IDs identify attempted orders; a placement receipt alone does not prove broker acceptance. |
| Broker accepted | An acknowledgment matched the exact physical order; requested quantity is not inventory. |
| Partial fill | Confirmed cumulative execution quantity is owned; the remainder can still fill. |
| Cancel requested | The order remains executable until terminal broker evidence. |
| Cancelled / broker rejected | Its unfilled remainder is terminal; earlier fills remain real. |
| Unknown | A side effect may have occurred. Reconcile the same intent; do not invent a replacement ID. |

These facts are not a single linear enum: a partially filled order can have a
pending cancellation or unknown remainder. `SuccessFail` remains the transport
compatibility wrapper. Its success result and proposal `EXECUTED` can follow a
placement receipt whose broker acknowledgment timed out. They establish an
attempted submission, not broker acceptance or a position. Reconcile using the
same durable intent ID and its matched lifecycle observations; proposal terminal
rows are not reused as a fill ledger.
A split close-and-flip response preserves the reduction's order IDs and a
separate opening result if that opening is rejected or unknown. The opening
part is unknown only when an order was reserved for it under the request and
its refusal says so; refused before any order of it was reserved, the request
is journaled `PARTIAL` whatever the refusal's words. When the opening part
raises after the closing part was placed, the reply (still `UNKNOWN: intent
...`) and the journal's outcome name the closing order and say whether an
order of the opening part was reserved. A reply of the trader's intent wrapper
states the journal status it has just written (`journal_status`), and SDK
approval reads that before the words of a refusal. A refusal replayed for a
repeated request id states the status its row holds: `REJECTED`, or
`RETRYABLE` when the re-claim of an exit refused while a connection's setup
was owed finished the row and could not then claim it (the same id is granted
at the next repeat). SDK approval answers both alike: never sent, the
proposal `FAILED`.

SDK approval saves a successful split outcome while the proposal is still
`APPROVED`, before committing `EXECUTED`; terminal rows remain immutable.
If receipt processing or persistence fails after placement begins, the
returned failure explicitly reports `UNKNOWN` - on every order path, the direct one included - retains the original error
and available observed IDs or partial outcome, and does not attempt a new
`FAILED` transition. A write may already have committed, so reconciliation
uses the actual durable state and the same intent ID.

The strategy executor persists an intent before proposing/approving. SDK
approval uses a stable proposal-derived intent ID. Standalone protection, resize
and emergency reductions also carry IDs. The trader claims the ID and records
broker order IDs before placement. Reusing an ID with a different account or
payload is an error. Broker `orderRef` carries the correlation ID while retaining
the strategy prefix used by the PnL ledger.

New native orders reserve a positive integer broker order ID before submission;
zero cannot be reserved because IB treats it as an instruction to allocate
another ID. Acceptance waits follow the returned Trade's account, client,
instrument, direction, reference and permanent identity. A reused numeric ID
from another order cannot supply its acceptance or rejection. Provisional
receipts require the actual observed Trade; ambiguous legacy numeric lookups
remain unknown.

RPC deadlines include lock acquisition, send and reply wait. A direct order (`buy`, `sell`, `close`) is answered `UNKNOWN` by the server when its placement has not ended 27 s after its handler was entered, and the placement runs on to its end (one line in trader_service's log then says what became of it: the order number, the exits it cancelled, and, when the reply has them, that the exit was sent smaller than asked and which reading a self-contradicting request got; the `UNKNOWN` answer itself names the intent id and not the exits the placement has already cancelled). The 27 s include the wait for the position picture before the order lock (up to 3 s) and were kept at 27 s by the owner's decision of 2026-12-19, when that wait went from 2 s to 3 s; `approve`, the emergency close and `protect` have no server deadline and answer when the placement ends. A timeout does not
cancel a dispatched server handler. A legacy caller that discards its returned
intent identity cannot safely implement retries by sending a new request. During an order-journal outage an intent id still deduplicates within one trader process: a repeat of an id under which that process already reserved an order is answered UNKNOWN. After a restart during the outage it does not.

Normal recovery uses SQLite WAL with FULL synchronous commits, alongside the
trading database as `<trading-db>.execution.sqlite3`. It is separate from
historical DuckDB contention. Broker callbacks snapshot primitive facts into a
bounded queue; an ingestion worker durably records progress/execution receipts
and an idempotent outbox retries DuckDB audit delivery. Overflow or ingestion
failure is visible and disables opening readiness until broker replay recovers
it. A replay that could not read one of the orders it was given is not a recovery. Order-attempt audit is committed to the outbox before broker send and awaited
off the broker loop so opening-rate and turnover checks do not race
fire-and-forget accounting. Unconfirmed attempts are charged conservatively;
a crash cannot refund a potentially submitted opening. A never-sent attempt
can therefore consume budget even though no broker fill exists.

Snapshots report position and order observations, execution-replay readiness,
and journal health separately. Reconnect replays IB execution history. `executions_complete`, and the completeness the reservation rules read, belong to the connection that replayed: a new connection reports them false until its own replay has completed, and nothing is released for absence before that. Missing
orders, an incomplete startup read (openings are refused until the current
connection's subscription setup has completed), or an unresolved older intent are not
evidence of no fill.

Numeric order lookups select the current broker client. An explicit intent
lookup retains its reserved client identities, and the global order snapshot
retains all observed physical orders, with one exception: the working row of
an order this client did not place is left out once a complete all-clients
open-order answer of the current connection has listed that order and the
latest one does not. While the trader's records hold such a working order of
the pinned account, and an all-clients answer of the connection would be
recorded, the snapshot's one open-order read is the all-clients form. A
finished row, a row under an intent reference, an order this client placed and
an order no recorded answer of this connection listed are always served; a
read that fails, and a connection on which a request was given up, change
nothing. An order another client placed since the last all-clients read is
seen from the next one on - a connect, a reconcile, a re-read at the point of
deferral, or a snapshot taken while another such order is on record - and
holds its shares from then. After a reconnect or a restart the row of an order
of another client that ended on an earlier connection is served again: no
all-clients answer of the new connection ever listed it. Adopted protective orders with distinct
proven native identities keep separate fill checkpoints when numeric IDs recur.
An aliasless legacy checkpoint still requires its exact historical identity;
permanent-ID enrichment alone cannot authorize a new adoption or recount.

The raw `executions` array contains diagnostic journal receipts, filtered only
by requested numeric order IDs. Without IDs it includes every receipt in the
journal, which can contain multiple accounts and broker clients. Receipts carry
account, permanent broker ID and numeric order ID; they omit client ID.
`executions_complete` reports broker-history replay readiness. Strategy
attribution uses the intent-matched cumulative fill evidence in `orders`.

An intent-scoped snapshot states `never_sent`: true exactly when the trader's durable journal answered, the claim for the intent ended REJECTED or RETRYABLE, and no claim row the trader can read lists a reserved order. No claim at all, an unfinished claim and a journal that cannot be read are not this. `intent_claim` carries the claim's `status` and `reserved_orders` (none when there is no claim or the journal did not answer). `retry_safe` keeps its meaning, and the two can differ: a close deferred while the journal could not take its claim is `retry_safe` and not `never_sent` while the journal stays unreachable. The executor reads `never_sent` and `intent_claim` (`AutoExecutor._traders_statement`): with the rows the snapshot lists for the intent they are the proof by which it retires a never-submitted OPEN and files a never-submitted CLOSE as a refusal that is retried under a new intent ("Operator release of a deferred state", below, has the rules: which claim status counts in the process that sent the order and which after a restart). From a trader that does not state `never_sent` it reads `retry_safe`, as before.

An intent-scoped snapshot accounts for every reserved physical order, including
both legs of a split. It waits for an in-flight parent placement to finish
extending that list; one completed leg cannot finish the whole intent. Broker
requests run after releasing the placement lock. A missing numeric order ID can
be associated through its exact reference and permanent ID only when the
single-order topology is unambiguous; no cancellation ID is invented.
IB's history window is bounded; separate broker requests are not an atomic
account snapshot. Unknown historical side effects remain unresolved when the
available broker evidence cannot establish their outcome. There is no
exactly-once delivery guarantee across SQLite, DuckDB, ZMQ and IB.
An unknown final fill quantity can still expose a confirmed lower bound of
owned shares. Broker terminal status proves that no remainder can execute;
it does not prove the final fill quantity. Those facts remain separate during
exit coordination. A recovered quantity without a proven fill price carries
unknown cost basis: affected realized PnL and incomplete unrealized totals are
reported unavailable. Later cumulative prices do not rewrite earlier audit
fills automatically.

A price attached to one execution
may value that execution's audit fill without establishing the average for all
shares filled so far. A cumulative average must match the cumulative quantity
used for ownership; a last-fill price can substitute only when that execution
covers the entire quantity. Otherwise owned cost stays unavailable even when
the latest audit fill has a known price. Later aligned cumulative evidence can
restore the basis without adding quantity or repeating audit fills. Previously
stored positive checkpoints from the faulty fallback still require
reconciliation; the correction does not identify them automatically.

Assigning a broker permanent ID does not create a new execution checkpoint.
The tracker retains the original durable identity across acknowledgment,
midnight and restart, preserving cumulative fills and audit idempotency.
Permanent IDs supplied in the order, order status and execution must agree.
On initial journal attachment, durable checkpoints and identity mappings are
loaded before buffered broker observations are interpreted in arrival order.
Both memory and persistence preserve already observed fill progress; a lower
or missing terminal quantity cannot erase a known partial fill or silently
resolve its final quantity. An older inconsistent snapshot recovers the durable
quantity as an UNKNOWN lower bound.
Ambiguous identity records are explicitly marked and cannot be added together
as ownership evidence. Previously duplicated audit history is retained for
review; it is not silently rewritten, and opening readiness remains blocked
until the ambiguity is reconciled.

## Ownership, exits and protection

The long-only executor attributes observed opening fill deltas, and subtracts
observed closing/protective fill deltas. It never adopts the requested quantity
or all shares in the broker account. A manual holding in the same conId does
not become strategy inventory. Attributed reductions are clamped to a finite,
fresh broker position.

Each continuous attributed holding has a unique `ownership_epoch`. Partial
opening fills and pyramid adds preserve it; an opening after flat creates a new
UUID, even if bar labels or clock values repeat. For a new journaled opening,
its recorded start comes from the original opening intent's immutable creation
time, before proposal and approval, rather than when a fill is processed.
The explicit `record_open` compatibility path uses the ownership declaration
time. Legacy opening origins can remain unknown.

| Identity | Lifetime and purpose |
|---|---|
| Holding ownership UUID | Identifies the inventory to which a physical reduction's fills belong. Preserved across adds. |
| Latest-BUY policy entry | Determines bar/time exits and changes on an add. It does not transfer an existing broker order to different inventory. |
| Exit request | Records the current entry and exact already-pending opening attempts it is authorized to close. It may need multiple physical attempts. |
| Physical reduction intent | Binds the final selected holding before first submission. Retries retain that identity and binding. |

Late closing or protective fills with established ownership advance their
original intent checkpoint. They cannot debit a later holding's inventory.
This check and the inventory update share one transaction. Cached emergency
accounting applies the same holding binding and subtracts only fills beyond
the captured checkpoint.

An existing legacy holding without an ownership epoch cannot receive a fresh
automated add. Entry preflight refuses before creating a new intent or proposal.
Confirmed fills from earlier submissions still reconcile; the refusal does not
discard executed shares or infer the missing ownership identity.

An automated BUY refuses an observed broker short in the same instrument.
This is an entry preflight check, not segregated custody for offsetting manual
and strategy positions. External trading after that observation can invalidate
the ownership assumptions. In particular, opposite-direction manual overlap
is unsupported: netting the broker position to zero can make the executor
recognize its remaining attribution as externally closed. Before a holding
is retired so, every stop the executor owns for the instrument is cancelled
and each cancel seen confirmed (on a complete account-wide order read; on an
incomplete one the tracked stop's cancel decides, as before); a resting close
order of that holding is not cancelled.

An accepted close remains pending until its executions/remainder reconcile.
Partial fills followed by cancellation preserve the filled inventory. Unknown
cancellation retains management and executable-order reservations. A protective
order is checked for quantity as well as identity; an acknowledged stop ID alone
is not evidence of adequate coverage.

Terminal broker status alone does not release a tracked protective reservation.
Matching intent-scoped replay must first apply its cumulative fills to the owned
inventory checkpoint. If that replay fails or remains uncertain, cancellation
completion and replacement stay deferred across executor restart. A global
broker balance can include manual shares and cannot replace this ownership
proof.

Protective replacement refreshes execution evidence after cancellation and
terminal probes, then reloads owned quantity, owned cost basis and broker quantity before
calculating a replacement. A fill during cancellation cannot leave a stale
larger replacement plan in use. If ownership is gone or refreshed inputs are
unreadable, repair defers without submitting the stale plan. If a new fill
makes owned cost unavailable while cancellation completes, the old stop can
already be terminal. Replacement then waits for adequate price evidence and
logs the owner, conId, ownership epoch and cause. This cancel-and-replace path
does not guarantee uninterrupted protection.

An adopted stop retains its local checkpoint ID while separately recording
its exact broker intent ID. A newly discovered order must identify a protective
order type; a generic SELL receipt does not establish that it is a stop.
Nor does the strategy's name on a stop: it is the strategy's only if the
trader's own client placed it. A working stop under the strategy's name that
another API client placed, or that was typed into TWS, is foreign - never
adopted, never counted as coverage, never asked to be cancelled.
First-time adoption requires immutable server-claim
provenance linked to the current holding before attributing any fills, including
when the stop remains live after a partial fill. A live remainder reserves
executable capacity; it does not prove ownership of the prior fills. Ambiguous
or prior-entry observations cannot be assigned to whichever position is open
now. The server supplies creation provenance only for an exact durable
account/reference/physical-order mapping; an observation timestamp is not a
creation timestamp.

For an already tracked stop, IB’s `ValidationError` is a validation warning,
not terminal evidence. Exact restored server-claim provenance can allow
reconciliation to recover that holding’s attribution and checkpoint confirmed
fills while the warning status remains. The warning alone establishes neither
broker acceptance nor adequate protective coverage.

An exit request has a lifetime separate from its broker order. A newer due
timer is retained while an older close is working or unknown, then handed to
one residual close after the earlier attempt reconciles. The retained timer
is bound to its entry epoch; it cannot close an unrelated later entry. An
explicit SELL records the owned entry and exact opening attempts already
pending when the request is processed. If a stale ownership cache is needed,
already-committed opening fills not yet published to that cache are also
covered at this point. That scope survives narrower timer
successors: a delayed fill from a captured add still belongs to the SELL,
even if it establishes a later entry epoch. Retries do not add new opening
attempts to that scope; a fresh explicit SELL can extend it. Timer-only requests
retain the later-BUY-wins rule.

If durable ownership matches a captured SELL but its published cache still
lags, the request remains pending until the view catches up. That check cannot
authorize a send from stale inventory or retain an old request against an
unrelated new holding.

A fully filled close can still owe a reduction when a covered opening later
reveals additional owned shares. The request retires once ownership is flat and
the covered openings' final quantities are resolved, so completed requests
cannot revive on a future position.
Historical filled orders without an active-request marker are not inferred to
be outstanding exits.
Overload and emergency recovery follow the same request lifetime. A strategy
close for which no proposal can be created is handed to the emergency close at
its second such failure for the holding - never with a proposal in hand,
never after approval began. If an
emergency attempt has no observed orders, handing its successor a new broker
identity requires authoritative evidence that the earlier attempt sent none.
Current emergency references carry the physical attempt's holding UUID as well
as a locator when an existing durable close request is available. The parent
must match uniquely by identity, strategy and conId. The parent establishes
request scope; the child UUID establishes where that attempt's fills belong.
A parent whose scope spans multiple openings does not transfer a submitted
child's ownership. A present parent locator that resolves to no unique matching
request cannot authorize further closes. A raw reference without a parent
locator can preserve only demand for a matching current holding; it does not
prove the original policy entry, recover a lost pending-add scope or authorize
closes of a different ownership epoch. A reference without an exact child
binding cannot prove physical ownership on cold recovery.

The trader serializes its order workflows and coordinates competing reductions
and protection. An exit may displace only working reductions that this trader's client placed under its own owner
class (a strategy is its own class; `mmr buy/sell`, `approve` and other
operator paths are one class): when the shares it needs are reserved by
orders owned elsewhere it is refused `DEFERRED` before any cancellation is
sent, naming those orders, and the foreign protection stays working. An order placed by anything else - by hand in TWS or the mobile app, by another API client, under whatever name - is owned elsewhere: MMR never cancels it, and an exit, a `protect` or a strategy's disaster stop is deferred or cut down around it. A manual sell order holds its shares against MMR's exits and stops: placed for a whole managed position, it leaves the strategy's own stop deferred until it is cancelled where it was placed. A partial
shortfall clamps the exit to the unreserved quantity. The reply of an exit
placed for less than was asked says so in its `cut` field: the size asked, the
size sent and the orders or unconfirmed sends that hold the rest. It is a
success, and the orders named are not touched. Standalone protective
orders remain exit-only and size-clamped. A stop and a target for the same shares may be one OCA group of type 2 (`protect --stop --take-profit`): they count once, and neither is cancelled to make room for the other. Nothing is cancelled for an order that can be refused in advance. When the broker rejects an order that displaced the caller's exits, they are put back on `protect`, on an operator's `approve` and on a direct `close` / `sell` (which waits up to 4 s for the broker's verdict when it displaced one), each no larger than the position read at that moment; the executor's close and the emergency close only report what they cancelled, and the executor re-places its own stop on its next pass. A put-back restores an exit whether or not a cancel of it had already been requested: a stop whose cancel the operator asked for and the broker has not yet confirmed still counts as a working exit, is displaced by an order sent in that moment, and is put back when the broker rejects that order - it has been placed again, and counts as put back when the broker accepts the re-placed order or gives no verdict on it inside the 4 s acceptance wait. Since 2026-12-16 the reply says so (the owner's answer B of that day, "Restore it and say so"; unit W2 of [the December 2026 record](REMEDIATION_2026-12.md)): after `Previous protective order(s) re-placed as [N].` the failure goes on `Order N replaces order M, whose cancellation had been asked for and not yet confirmed when this placement displaced it: cancel order N if that exit is still not wanted (`mmr cancel N`).`, once per such order, and the trader logs one WARNING per such order. What is put back is unchanged, on all three doors. The sentence is said only when the session's own record of the order read `PendingCancel` in the instant before reduction coordination wrote its own cancel; a cancel asked for before a reconnect built a new record is not named, and a cancel the broker refused is named as not yet confirmed until the broker's next status of the order. The sentence says nothing about the position and does not say that the re-placed order is working. The behaviour is pinned for `protect` ([the execution model's manual](EXECUTION_MODEL.md), section 10, FN-E) and for the other two (`tests/test_execution_reach.py`; [the December 2026 record](REMEDIATION_2026-12.md), "What the units made worse, and what became of each").
Protective-stop price correction uses a bounded search for the accepted finite
numeric domain. The price must remain below entry; if no cent price satisfies
that rule, management retries without placing an invalid stop. Where the
instrument's catalogue row states a minimum tick coarser than a cent, the price
is the largest multiple of that tick at or below the target and strictly below
entry, and no stop is placed when no such multiple exists; a tick of a cent
or finer is not used (IB's `minTick` is the smallest increment of the price
bands, not the increment at the stop's price). A stop of the
holding that is already working is left as it is meanwhile; when it covers
another quantity than the holding the executor reports covered and held once
at ERROR and changes nothing. This arithmetic
bound does not promise a particular broker or RPC latency.
Before broker submission, the server reserves the physical order identity and
its account, instrument, direction and quantity. Durably recorded reservations
survive restart; a missing acknowledgment or missing broker order does not
release their capacity. Once a send may have occurred, release requires exact
terminal evidence with known final fill quantity; logical intent completion
alone cannot release it. A definitely unsent preallocation can be discarded.
During a journal outage, reductions can use a process-local emergency
reservation; an order that opens exposure is never reserved there - the
opening half of a position-crossing order whose reduction fell back to it is
refused, and so is a retried request claimed there whose order has become an
opening. That fallback is logged and does not promise crash durability:
recovery after process loss depends on the available broker evidence.
In-place modifications retain their
verified physical identity so they are not counted as a second order.
An exit is classified once, against the position the server reads under the
account order lock, and that classification stands until the order is sent.
For an exit classified against the position (close, sell, approve, a
strategy's close, the reducing half of a position-crossing order) the
placement chokepoint looks at the position a second time; when the order no
longer reduces what it reads there - flat, the other side, or unreadable - it
logs `STALE exit claim` and does not refuse the order for it. A position that
is only smaller is not noticed there, and a bracket leg or a standalone
protective order is not looked at again. Reduction coordination reads the
position again only when another working order on the exit's side, or an
unconfirmed earlier send, competes for the shares; then the exit is sized from
the position as it reads after the caller's own orders have been cancelled -
cut to what is left, refused `UNKNOWN` when nothing is - and that reading is
not corrected by a fill those orders have just reported. So an exit whose
position shrinks between its classification and its send goes out at the size
it was asked for when nothing competes by the time coordination looks (its
own stop has just filled, a second close has just filled) and when its own
stop fills in answer to the cancel while the position feed still shows the
shares; the excess opens a position on the other side that has not faced the
opening gates. This is the owner's decision of 2026-12-13: an exit keeps the
size it was asked for, and no new reading of the position is brought in to cut
it down. The window is one placement long. `mmr close` is narrower in one
respect: it tells the server it may only reduce, so the server sends no
opening part of a close when it classifies the order under the lock. Resizing is server-coordinated and trims only a position
with NO working exits on that side in IB's answer to this client's open-orders
request at that moment. An exit of the operator's own that the answer does not
show is cancelled by the trim's placement; the reply names it and nothing is
put back. A protected position returns DEFERRED
before any order is changed: the handoff this document used to describe
(modifying a matching protective tranche into a reduce-with-block OCA group
with the trim) was validated on the paper gateway on 2026-11-15 and IB refuses
it — error 10327, "OCA group type revision is not allowed" — while the
rejected modification leaves the client library reporting a still-working stop
as cancelled. The operator cancels or replaces the protection explicitly
(`cancel` / `protect`) or uses `close`. Growth requires the reviewed opening
pipeline.

Time exits, pending-order reconciliation and protective repair are managed
independently of strategy callbacks, through a periodic manager and retained
position policies. Disabling/removing/erroring a strategy stops new openings
while its inventory stays managed. Bar-count and close-by-time rules use bar
timestamps, not a fabricated count of elapsed wall-clock bars. A rule that
cannot be recorded with the holding (a bar count the store cannot hold as a
whole number, a time of day that carries a timezone or is no time) is recorded
as none with one error line and the fill is applied: the holding loses that
time exit and keeps its stop, the strategy's SELL and `mmr close`. A signal's
`max_hold_bars` should be None or a positive whole number, its `close_by_time`
a naive `datetime.time`. Daily timestamps
remain session labels; a daily callback is not an intraday clock scheduler.
The observed-bar count persists per entry epoch, so frame eviction and service
restart do not reset a holding period. A later BUY starts the new policy epoch
and invalidates queued timers for the earlier entry. Under overload, owned
timer work coalesces with a count and watermark, independently of strategy
signals. Staged observations remain in memory until the management worker
commits them; queue admission is not a durable checkpoint. Only forward
observations count; missing bars are not invented and
late older data does not retroactively advance a timer.

Policy limits, proposal requirements and arming never refuse a genuine reduction.
This does not promise an immediate physical close: identity, inventory and
competing-order uncertainty can require reconciliation before a safe order can
be submitted. Where the trader knows that the position picture an order
would be judged on is incomplete or behind, the order waits for it before the
account order lock, 3 s at most, and is then judged afresh exactly as before
(since 2026-12-18; the owner's answer of 2026-12-16, "Wait 2 s, then as
today", and his decision of 2026-12-19, which raised the bound to 3 s after
the paper gateway's report of a first fill in a new name had come up to
1.95 s after the fill): after a fill of the trader's own order, until the
broker tells the size that fill explains; beside a position row that states
no size, until it
states one; and while a connection's positions are unread and the connection
itself has not listed the instrument, until they are read. The wait refuses,
defers and files nothing, and an order in none of those states does not wait.
After its wait an order is judged on the position there is, also where that is
smaller than the stale one: a reduce-only close sells what is held, a
protective order for more than is held is refused, an order that is then
through zero is split and its opening part gated, and a close displaces the
caller's own working stop as it does on a current picture. Two consequences
of that were accepted by the owner on 2026-12-19: an exit takes the place of
the caller's own working stop where the true position leaves it no room
beside that stop (60 held under the stop's working rest of 60 and an exit of
40: once the exit fills, 20 shares have no stop), and the reducing part of an
order that is through zero on the true position waits for its opening part's
quote - about 15 s where no quote is to be had; a reduce-only close is not
affected, it reads no quote.
Two known limits stand where that picture does not come inside the 3 s. One
ends in a refusal, not a deferral: a closing order whose position row states no size
when the server classifies it (the row the cache serves before a connection's
first positions sync) is in the opening branch; when its quote is one no
opening may use (halted, stale) and the row states its size only after the
wait, during the placement's waits, it is refused `no quote this opening can
be sized or valued on` and its request id is journaled `REJECTED`. A new
request made once the row states its size is a reduction and is placed
(`tests/test_close_beside_a_row_without_size_and_an_unusable_quote.py`).
Three entries do not look for such a row and answer at once, with nothing
sent: `mmr close` while `require_proposal_approval` is off and a standalone
protective order, which read no position before the order lock, and the
emergency close, whose own read at the service's door takes a row without a
size for no inventory. That is the row alone (the live read failed and the
cache answered). While the connection's set-up is also owed and its positions
are unread - the usual state in the first moments of a connection - these
entries wait for the positions read like every other, and once it has come
inside that wait they look at the rows as well. The second limit, found by the end-to-end
execution model, is in what "a genuine reduction" is judged on: the position as the
broker has reported it. Between a fill and the position report, execution
report or acknowledgement that reflects it, the next order is classified and
sized on the picture before the fill. A second close sent in that moment is
treated as a reduction, goes out ungated and opens a short; a genuine close
can be refused or cut as an opening; an exit beside its owner's resting exit
that the broker has not acknowledged can be deferred. Since a reduction waits
for no quote this is so with market data dark as well. The wait covers the
position report after a fill of the trader's own order (FN-A) where that
report comes inside the 3 s. A report later than that, a fill whose own
execution report or status is behind (FN-AB), an order the broker has not
acknowledged (FN-B) and a fill of an order MMR did not place are not covered:
no rule of this contract covers them and nothing repairs them
([the execution model's manual](EXECUTION_MODEL.md), section 10: FN-A, FN-AB,
FN-B; `tests/invariants/test_execution_path.py`). An order whose report has
not come when its wait ends is judged as an order asked at that moment was
judged before the wait existed, on the size the broker has told by then.
After two fills of the trader's own inside the 3 s whose reports come one by
one, the later report outside the 3 s, that is the report of the first fill
alone: an exit can then be sent for more than is held and can cancel the
caller's own working stop, exactly as the same request asked at that moment
did before the wait existed
(`tests/test_position_picture_exit_differential.py`, the picture
`entry-and-its-leg-both-never`). The owner accepted that case on 2026-12-19;
it has not been seen on a gateway. On the paper gateway the
old picture after a fill was measured for one kind of fill and for no other:
the first fill in a name the account's position list has no row for. In the
US regular session of 2026-12-19 (about forty fills) the list repeated the
old size about 12 ms after such a fill and told the true one 0.907 to
1.947 s after it, thirteen of thirteen, a short opened from flat among them
(in two thin sessions before that: 1.42 s and 1.50 s). Every other fill - an
add, a partial sale, a fill to flat, an opening in a name that has a row of
size zero - was reported 4 to 9 ms before its own status. The wait ran in
that session at its bound of 2 s: three orders asked right after such a
first fill waited 0.87, 1.10 and 1.80 s and were placed at their first
asking, and no wait ran out; on the report lags measured the owner raised
the bound to 3 s. A partial fill of one order, two fills of the trader's own inside the
report lag, a restart or a reconnect inside it, and the wait after a fill at
3 s have not been measured on a gateway: the tree with the bound at 3 s is on
the paper stack since 2026-12-19, deployed and verified, and nothing has
filled on it yet. At that bound the wait was seen on the paper gateway once,
on 2026-12-20 with every venue closed, for positions unread on a new
connection: an order of an instrument the connection had not listed, asked
at the moment the trader reconnected after a drop of its socket, waited
0.53 s for the connection's first read of the positions and was then judged
(it was refused, as it is without the wait), and an exit of a holding the
connection had listed was placed at its first asking while the set-up was
owed, with no wait. A first read that does not come inside the bound, and a
position row that states no size, have not been seen on a gateway.
On a currency pair the broker's position list
did not mirror a fill at all (the paper account, EUR.USD): the trader read
no position of the pair, the sale back was an opening, and an order on the
pair asked inside the bound of such a fill would wait the bound out. The
remediation record has the unit (its entries W1 and W1b), the session
("Checks on the paper account") and what is still open of both limits
("Open questions for the owner"). A journal outage refuses opens. An
already-owned exit can use a
broker-facing recovery path when cached confirmed ownership, fresh complete
broker positions and competing-order capacity remain evaluable. The server
can use a previously complete reservation census during a later outage, with
subsequent emergency reservations included. After a cold restart, an unreadable
reservation journal leaves reductions pending: a partial emergency cache cannot
prove that earlier executable orders are absent. In-memory emergency
state and broker correlation are used when durable writes fail. If neither
journal accepts a request and the process dies before broker submission, that
request cannot survive restart. Degraded durability and pending/unknown exits
are reported; they are not mislabeled successful fills. An emergency SELL is
sent beside the holding's working protective stop. Once it is seen filled and
the holding it was sent for is sold out, the executor cancels that holding's
stop by its recorded order number and repeats the cancel on every management
pass until it is confirmed; a SELL that ended with the holding still open
leaves the stop and is reported once.
A close claimed locally but never proposed or submitted does not block its
emergency fallback. Unknown, submitting and recovered working broker attempts
retain their reservations and still require reconciliation, including completed
history without a usable numeric order ID. If an intent-scoped history read
fails, that close remains pending before another proposal. A complete global
position snapshot cannot replace that evidence: an earlier partial fill must
be attributed before sizing the remaining close. A native close retired before submission
records that fact atomically; terminal status alone cannot prove an older
attempt was unsent. A crash before proposal allocation can resume the same
durable request without treating broker uncertainty as permission to retry.
The emergency inventory cache reads owned quantity, exit policy, protection
and the applied fill checkpoints in one DuckDB transaction. Intent-journal
acknowledgments may lag or reflect incomplete replay; they are not used as the
checkpoint for this cached inventory. Later confirmed fills adjust the cached
quantity only by their unapplied delta.

Legacy rows without immutable ownership/creation evidence remain unknown;
migration never substitutes deployment time or invents a holding UUID for them.
Existing working protection is retained while its attribution is unresolved.
Automatic replacement and close coordination defer with an actionable warning
until that attribution has been explicitly reviewed and reconciled. The
explicit act is `mmr strategies adopt NAME CONID --attest [--avg-cost X]`
(strategy_service RPC `adopt_legacy_holding`): it requires a complete broker
position read corroborating at least the attributed quantity, assigns the
ownership epoch, and records the declared cost basis as one priced opening
interval whose event id carries the attestation timestamp, so the audit shows
the basis was declared rather than observed. Without `--avg-cost` the basis is
the broker's average cost, which is used only for a contract that states no
multiplier other than 1; for a contract that states one (an option, a future)
the adoption asks for the cost per unit (the broker's figure is per contract)
and changes nothing until it is stated. It is single-shot per holding and
never runs automatically. Until it runs, the holding's time exits use the
loaded strategy's real interval and session; a holding with no recorded policy
and no loaded strategy has its time exits deferred with one error line per deferral
(not before the service's start-up load of strategy_runtime.yaml has returned,
again each time a strategy of that name stops being loaded, and one WARNING,
"time exits are no longer deferred", when it is loaded again while the holding
is still there), never
run under a default interval or zone. While a strategy is loaded under the
holding's name its interval and session are written into the holding's record
once; a later start of the service in which no strategy is loaded under that
name runs the holding's time exits on that record. The market-data feed a holding's time
exit is evaluated on is asked for the holding itself - its conId, by the exact
catalogue row; where the catalogue has no row for it, by IB's own definition
of exactly that conId (one INFO line, "the conId is in no universe; published
from IB's own definition of it"); where IB does not answer with that conId
either, not at all, with one error line per cause and another attempt at the
next pass - at the start of the strategy service and on
every reconcile pass, whether or not its strategy is loaded and also when the
configuration could not be reloaded. A holding has no history backfill of its
own: the bars of a downtime count towards a bar-count exit only where a loaded
strategy's backfill fetches them. Direct
server reductions can proceed against the live account position when the
server can independently establish available reduction capacity. Legacy
physical reservations with unknown instrument, direction or quantity keep
deferring until the current IB connection has completed its open-order and execution
replay; after that, an identity under this trader's own client id that no
observation matches is not working and is settled durably. An identity under
another client id can never be matched (IB reports such orders with orderId
0) and continues to require reconciliation; migration does not invent that
missing evidence. The
existing `mmr reconcile` command reports divergence; it does not attest or reset
ownership. No automatic legacy ownership-reset workflow is introduced here.

Run one authoritative trader service for an account. MMR cannot enforce
cross-client reservations against simultaneous manual/TWS orders or another
independent trader process: it counts the working orders it did not place
when it places an exit of its own, and nothing stops such an order from being
placed afterwards. Broker positions can change between observation
and submission. Automatic corporate-action ownership adjustment, execution
bust/correction accounting and arbitrary ownership transfers are not supported
by this contract. A working exit that such a change leaves larger than the position is reported in the trader pulse (`exits_over`); it is not cancelled or resized. Such discrepancies require operator reconciliation; do not
mix external trading on managed inventory while assuming strict exclusive
ownership or broker-wide oversell prevention.
An order that another client placed, and that coordination counts against an
MMR exit, counts only while IB's latest all-clients open-order answer lists
it: IB sends this client no status for such an order, so absence from a later
complete answer of the same connection is the only evidence that it ended.
That answer is read at connect, by `reconcile`, and once more at the point
where an exit would be deferred or cut down behind such an order, before
anything is cancelled. That read can last up to four seconds; the exit is
judged on the orders, their remaining quantities and the position as they are
after it, whether or not IB answered. A read that did not complete is said at
the end of the DEFERRED reply of an exit for which every share held is
reserved (`the open-order re-read did not complete; orders that have ended
may still be counted`). For an exit that is then cut down and placed it is
said only in trader_service's `reduction ... clamped` WARNING: the reply of
the placed exit does not carry it. The DEFERRED reply of an exit that waits at
its full size behind shares held for want of their release record ends with
the same sentence when the re-read of that pass did not complete. An answer is
recorded only on a connection on which no request
has been given up before its answer came (the own-orders and all-clients
requests share one request key and IB's answer names no request); from then
until the next connection an order of another client that ends keeps holding
its shares, and trader_service says so once at WARNING. An order this client
placed is never judged by absence.
Run one authoritative strategy executor for an attribution database as well.
The database is bound to the account its holdings were opened under, recorded
in both stores: started against a trader on another account while holdings or
unfinished intents remain, the executor acts on none of them and leaves their
working orders alone until the trader states that account again.
Intent metadata and inventory live in separate journals; the snapshot assumes
one executor writer. SQLite reservations do not establish safe inventory
coordination between overlapping strategy-service processes.

Protective prices use the strategy’s own quoted opening-fill cost, not the
account position’s average cost. Cost evidence and quantity progress commit
together and survive restart. Adds contribute their actual cost; reductions
remove cost proportionally in committed attribution-ledger order. This is not
exchange-time or tax-lot reconstruction. Evidence is bound to the ownership epoch, so late
receipts from an earlier holding cannot reprice a new one. Missing or
contradictory observed price evidence makes the basis unavailable rather than
substituting another account holding’s cost. Legacy holdings with no cost
history retain existing stops, while new price plans wait for owned evidence.
Unpriced current opening receipts may recover price-only evidence even after
their quantity is final. Finalized priced fills are not automatically reopened
for broker price corrections or execution busts.

### Operator release of a deferred state (2026-09-14)

Deferral has no natural end, so every state that holds a fail-closed block
has exactly one explicit release act. Each requires `--attest`, is available
to the operator role only, records an audit event with the stated reason, and
is never invoked automatically:

| Held state | Symptom | Read | Release |
|---|---|---|---|
| Unconfirmed-send reservation | `DEFERRED: ... reserved by ... unconfirmed earlier sends` | `mmr reservations` | `mmr reservations settle INTENT CLIENT_ID ORDER_ID --reason --attest`; refused while the broker has reported the identity on the current connection. A row known only from the journal (`observation.observedSinceReplay` false in `mmr reservations`) is released by the same command once this connection has replayed and re-read its open orders and nothing matches. The command is accepted while the order journal is unavailable: it then holds for this process only and is written when the journal answers (`durable: false` in the reply). A send that ib_async refused because the socket was not connected is not an unconfirmed send: its reservation is released at once and the reply says nothing was sent |
| Never-submitted or lost-reply intent | BUYs skipped as `unresolved execution intent reserves exposure`; a SELL stays WAITING | `mmr strategies intents` | `mmr strategies resolve-intent ID --reason --attest`; refused while the intent has an order with a non-terminal status or the intent-scoped snapshot matches an order - except a PROTECTIVE intent whose only matching rows are known from the journal and not reported by the broker on the current connection, released with `--stop-filled QTY`: the shares of that stop that filled while MMR was not listening (0 when it was cancelled unfilled), booked to the strategy's holding first, on top of what the holding already carries of that stop |
| Restore marker | every open `unevaluable:restored-state` | `mmr restore-ack --status` | `mmr restore-ack --reason --attest` |

The server settles one narrow class of reservation automatically: a claim
with full scope under this trader's own client id, reserved after this
process's execution replay completed in the current IB session, at least 30
seconds old, that neither the lifecycle tracker, the session's trades nor the
working-order set has ever observed. That send would have produced an order
status callback if it had reached IB. The automatic settlement writes the
same durable audit row as an operator settlement, marked as automatic, and
releases nothing without it: while the order journal cannot write that row the
claim stays reserved (`release_unrecorded`), and an exit or protective order
that does not fit beside those shares is `DEFERRED` at its full size, with no
working order cancelled, until the journal can write (repeat the request) or
the operator settles the reservation. An exit that fits beside them goes out.
The wait is decided before any cancel: once coordination has cancelled the
caller's own working reductions for an order, that order is sized as it always
was and a warning says so. Legacy
rows without a reservation time and emergency-cache rows are never settled
automatically.

The executor also resolves a never-submitted OPEN itself when that is
provable: no proposal carries its intent id, or the proposal is still PENDING
and is rejected (a swap that is lost is read again), or the trader's journal
states that the intent's claim ended with no reserved order (`never_sent`)
and the snapshot lists no order for it. In the process that sent the order
that proof is read once its submission call has returned, for a claim that
ended REJECTED; after a restart, for one that ended REJECTED or RETRYABLE. A
proposal that was claimed for approval elsewhere keeps the intent unresolved,
and a row that carries the recorded proposal number but was not created for
this intent is never rejected, adopted or taken as evidence. A never-submitted
CLOSE is ended by the same proof: when the trader's journal shows its claim
ended REJECTED with no reserved order, or, after a restart, when its proposal
never reached approval, the attempt is filed as a refusal and the close is
retried under a new intent, as after any refusal; a recorded proposal that
can no longer be resumed is filed so once the resume has been tried. An opening the executor itself abandons
between `propose` and `approve` rejects the proposal that attempt created
before its intent is filed, so the leftover cannot be approved later. A server `DEFERRED` verdict on a close is a
retryable deferral with backoff and one pending request, not a rejection and
not an unknown. The executor also defers a close on its own prediction of that
verdict, and the intent journal records which of the two a deferral is. A
deferral the trader issued is retried when due and only once the orders it
named are no longer observed working. A predicted one is examined again at
every due retry on a complete position read and order snapshot, and is
released to the trader once the foreign working orders the executor sees,
added up, no longer reserve the whole account position. While no single
foreign order covers the position and together they still reserve all of it,
the close waits as before for the order its deferral named. A close released
while the order its prediction named still works, and then deferred by the
trader, leaves no later than before: at the first pass that sees that order
not working, whatever the trader's verdict names. The prediction is made again
only for a close that still has shares to sell. An intent that has finished (FILLED, CANCELLED, REJECTED, RESOLVED) is never
made outstanding again by a later observation; late fills are still applied
to it. Non-terminal intents are reconciled with per-intent backoff, and one
that cannot be reconciled does not stop the pass for the others;
a CANCELLED intent leaves the reconciliation set once its fill checkpoint is
settled.

`SESSION_TZ` is a runtime-owned parameter: any class may receive it, it is
validated as an IANA zone, and it reaches the instance only when the class
declares it. Worker budgets are configuration: `strategy_isolate_callbacks`,
`strategy_callback_timeout_s`, `strategy_startup_timeout_s`,
`strategy_max_frame_bytes`, `strategy_memory_limit_bytes` in `trader.yaml`,
with the defaults stated above. A strategy whose load fails transiently is
retried on the next reconciliation up to three times before ERROR.

## Opening authorization and money units

Whole-share sizing floors the affordable quantity and refuses a budget below
one share. Rounding correction uses a bounded search for native finite float
inputs, including extreme amounts; it cannot stall policy evaluation in a
one-share-at-a-time loop. This arithmetic bound is not an RPC latency promise.

Every supported placement path reaches structural validation and the shared
opening checks. Quantity/amount resolution precedes classification. A flip is a
reduction plus a separately gated opening remainder. Pure closing parents do
not receive children that would recreate exposure. Raw expressive RPC calls
cannot use a caller assertion as evidence of an approved proposal.

Opening policy includes the filter, approval/approver tier, margin, risk inputs,
position concentration and applicable rate/turnover limits. Working opening
orders contribute to aggregate concentration. Unreadable, nonfinite or sentinel
prices, margin values, account values and FX conversions refuse opens. Monetary
comparisons use the named unit: account-base amounts for account limits and USD
for USD tiers, including the contract multiplier. Missing conversion is not
silently treated as rate 1. IB states a rate only for a currency the account holds: an opening in another is valued at IB's last price of that currency against the dollar, five days old at most, asked for before the order takes the account order lock, and is refused without one (the owner, 2026-12-25; not a currency pair, nor the opening part of an order through zero). A reduction never asks for it and is never valued by it. An opening that is sized or valued on a quote - an amount, a market order, a sell that opens a short, any opening while the approver tier is on, the budget match - is refused unless that quote is usable: its last tick arrived within `opening_quote_max_age_s` (60 s) and after any recorded market-data loss, the broker reports it as live data, and no halt is reported. Reductions are never judged. A quantity-specified order that only reduces requests no market data at all; an order with an opening part, or one sized from an amount, has its quote read before it takes the account order lock. An order sized from an amount in a currency whose rate row carries
no number is refused where it reduces, and where it opens unless the pair's price answers; when an account carries both
forms of a rate row, the one that is a number answers.

The daily-loss input comes from IB's account-level PnL subscription for the
exact configured account and empty model code. It requires a callback for the
current connection's exact request object. Per-position PnL, a flat book and
an empty local fill history do not establish the account's daily total. Missing,
invalid or sentinel values make this input unevaluable and refuse openings;
they do not refuse reductions.

What is judged is that figure without the amounts of this service's own currency trades (the owner, 2026-12-27;
`trader/trading/currency_day.py`). IBKR puts the whole amount of the first trade in a currency pair into it for a
while, a purchase as a loss and a sale as a gain, and never what the trade won or lost. An amount is taken out only
where `daily - realized - unrealized` moved within seconds of an own currency fill and by no more than its amount.
From the first own currency fill on, the day is also measured by the change of NetLiquidation since, and the worse of
the two is judged. What is known of the day's currency fills outlives a restart of the service, in a file beside the
trading database that is held against what IBKR tells next. An account with no currency fill that is known is judged by
IBKR's figure as it is.

Disconnect, reconnect and upstream-loss boundaries revoke the previous PnL
receipt before waiting or cleaning up. The replacement subscription must
receive its own callback, including when IB reports that data was maintained.
The daily period follows the broker's PnL reset convention; this is not an
independent ledger reset at local midnight. The per-position display feed
remains separate from this risk input.

Auto-execution additionally checks the current generation, running state,
paper restriction, live double-arm, manifest, cooldown and bar staleness at
execution time. These opening gates do not strand owned positions on disarm:
a strategy's own SELL of a holding the executor attributes to it is executed
whatever the strategy's running state and whether or not it is `paper_only`
under live rules. A retired deployment's SELL signal is not executed (its
time exits and stop remain). An automated entry is also refused on a position
read that says it is incomplete or lists a row with no readable size, and when
either the end of its signal bar or the instant it is sent lies outside the
listing venue's regular session (judged again just before approval); neither
rule is asked for a close. A short that appears after a complete read is not
seen: the entry is then an exit-class cover at the server.

The freshness check requires a finite bar age, a positive finite bar interval
and a positive finite age multiplier whose computed threshold is finite.
Missing or nonfinite age, an unavailable interval and an unrepresentable
threshold refuse BUY openings and additions with an explanation. The runtime
uses interval zero when conversion fails; that value cannot establish
freshness. Finite negative ages retain their existing session-label behavior,
positive sub-second intervals remain supported, and equality at the age
threshold passes this check. Freshness does not refuse SELL reductions.

`MMR_STALE_BAR_MULTIPLE` defaults to 3 when unset, empty, malformed, nonfinite
or nonpositive. A valid positive configured value is retained, including a
fractional value; if its product with the interval is nonfinite, the opening
is refused. Direct decision callers must supply a positive finite multiplier
themselves. The timestamp helper reports an unparseable or nonfinite age as
unavailable rather than treating it as evidence of freshness.

Manifest order limits count distinct opening attempts, including pyramid adds,
across durable submission and activity records. The daily limit uses a rolling
24-hour window and the hourly limit a rolling hour, including the lower boundary.
A lost reply still consumes capacity when its submission is in the window.
Repeated logs and a receipt for the same intent count once; distinct attempts
recorded in different journals count separately. Closing attempts do not consume
this opening budget.

A successful SDK submission response records its observed receipt time with the
order identifiers before the activity log is written. That timestamp is neither
a broker acknowledgment nor a fill. If the receipt update itself cannot be
persisted, the earlier uncertain submission remains; this is not a promise of
durability through failure of every write.

Older activity records have no exact intent identity. They are counted separately
until they leave the window, which can conservatively refuse openings while old
logs overlap submitted intents. Migration does not infer identity from symbols,
reason text or bar timestamps. Their timestamps retain the existing local-time
convention; historical timezone and clock-fold provenance are not reconstructed.
Stop old strategy workers before upgrading the activity table: old positional
writes are incompatible with its added identity column. Mixed-version writers
and simultaneous independent executors are outside the single-writer contract.

The global `MMR_AUTO_EXECUTE_DISABLED=1` switch has broader legacy semantics:
it suppresses BUY and SELL signals that arrive while it is set. Server
reduction APIs and independent pending-order/time-exit management remain
available: a close the executor accepted before the switch was set and that
is still waiting is sent all the same.
Profitability evaluation is separate from these execution guarantees.

## Backup and operational evidence

Backups include DuckDB plus SQLite's committed WAL state through the SQLite
backup API, per-file hashes and a snapshot interval manifest. They also hold the
sleeves' targets files and the configuration's `*.yaml` with their keys blanked
(`files` in the manifest); a restore writes a targets file only where there is
none and never writes configuration. Only complete
snapshots replace `latest` or remove a complete recovery point. Incomplete
automatic snapshots are bounded: a completing run removes the ones older by
name than its own, after `latest` has moved, and a failing run keeps the
newest `keep`, its own directory among them. A directory with no manifest is
left alone until the instant in its name is 60 minutes old (it may be a run
still copying), one whose manifest cannot be read is skipped with a warning,
and a named backup, the directory `latest` names and everything under `--keep
0` are never removed. The summary lists the removed names under
`pruned_incomplete` (`pruned` still means complete recovery points). A run
whose directory does not hold every database it copied once the manifest is
written is reported incomplete (exit status 1, one ERROR) and does not move
`latest`; its manifest on disk may still say `complete: true`, and whatever
reads a snapshot checks that the databases the manifest lists are there at the
size they were copied at, not the flag alone. The set is captured
over an interval, not by an atomic transaction across all databases. The
execution journal is copied before the trading database, so a restored journal
is never ahead of the restored inventory; the restore marker records when each
was copied and whether the journal's copy was first. A holding whose stop was
placed between the two copies restores attributed, with that stop on record
but not tied to it. After a restore only: `mmr strategies adopt NAME CONID
--attest` ties the recorded stop to the holding (refused if its size or
trigger do not fit; a stop that already filled is tied so that its fill is
booked); a full `mmr close` is sent without it, and one that cannot be sent at
once is retried on every management pass; a recorded stop cancelled at the
broker with a known fill has that fill booked and is replaced on the next
pass. Until the adoption the strategy's own close waits and the stop keeps
working.

Restore verifies the manifest/hashes, refuses a target that holds a database
file, the restore marker, or the log companion of a database it would publish
(`<name>-wal` or `<name>-journal` beside a `.sqlite3`, `<name>.wal` beside a
`.duckdb`) - by name, whatever the file holds, with nothing written - leaves
anything else in the target alone, and writes
`BROKER_RECONCILIATION_REQUIRED.json`. New exposure remains refused until an
operator reviews reconciliation and deliberately acknowledges the marker;
ordinary startup snapshots do not silently clear a possibly old restore gap.
Exits remain available. Docker automatic restore refuses legacy snapshots that
have no verifiable manifest; it does not delete those old backups.

Runtime status exposes deployment hashes/generations, worker health,
event-loop lag, bounded queue/durable-intent state and degraded execution
conditions. A responsive RPC, an IB connection, fresh market data and safe
opening readiness are separate observations. Consult the remediation report
for measured latency, fault regressions, paper coverage and final gate results.
