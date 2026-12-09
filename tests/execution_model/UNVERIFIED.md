# What the simulated gateway does that nobody has measured

`gateway.py` models TWS / IB Gateway and the broker behind it. A model that is
wrong about IBKR in the direction the code is wrong passes; one that is wrong
the other way reports defects that are not there. So every behaviour it has is
declared in `gateway.BEHAVIOURS`, in one of two states:

* **measured**: the entry cites a file in this repository and the words in it
  that record the observation (mostly `CLAUDE.md` and
  `docs/AUDIT_2026-11-14.md`, which were written from sessions against the
  paper gateway). `tests/test_execution_model_gateway.py` fails if the words
  are no longer there.
* **unverified**: no such record exists. Every one of those is a row below, and
  the same test fails if a row is missing or left over.

The gateway counts each behaviour it actually exercises
(`SimGateway.exercised`), and `SimGateway.unverified_exercised()` names the
rows of this file a run rested on. A verdict that depends on one of them is to
be tagged with it: it is a verdict about the model until the behaviour is
measured.

This file shrinks when a recorded paper-gateway session is replayed against
the gateway (the conformance component of the design): a behaviour the
recording covers moves to "measured" and its row is deleted here.

## Unverified behaviours

"Basis" is where the behaviour comes from: **client** = the real ib_async 3.1
client completes its request and decodes every frame (so the SHAPE is right for
the library; whether TWS sends exactly this is not known); **library** = a
statement in ib_async's own source about what TWS does; **docs** = IBKR's API
documentation as generally understood, not checked here; **design** = a choice
the harness design makes; **guess** = none of those.

| Behaviour | What the gateway does | Basis | If it is wrong |
|---|---|---|---|
| `session.start` | Answers StartApi with NextValidId and ManagedAccounts; the API is "ready" after both. | client | The connect would fail loudly, not quietly. |
| `sync.open-orders` | Lists every transmitted working order as OpenOrder + OrderStatus, then OpenOrdersEnd; only the asking client's orders for `reqOpenOrders`, everyone's for `reqAllOpenOrders`; a staged (untransmitted) order is not listed. | client, docs | A reconnect could learn more or fewer orders than a real one; anything judged after a drop or a restart. |
| `sync.completed-orders` | Lists filled and cancelled orders with `completedStatus` and the order's API order id; a rejected order is not listed. TWS may report order id 0 here: ib_async keys these by permId, and production has a recovery path for exactly that ("when IB completedOrder reports an orderId of zero", `trading_runtime.py`) which this model therefore never exercises. | client, guess | The start-up replay's matching of fills to orders after a restart. |
| `sync.executions` | Answers `reqExecutions` with every execution of the account (the filter is ignored) and its commission report, then the end marker. | client, docs | What a restarted process learns about fills it missed. |
| `sync.account` | Three account rows (NetLiquidation, TotalCashValue, AccountType) and AccountDataEnd; AccountUpdateMultiEnd with no rows. No portfolio rows, no account time. | client | Only NetLiquidation is read on the order path. |
| `positions.answer` | One Position row per position the broker SHOWS, PositionEnd, and from then on a row whenever what it shows changes. That an answer inside the lag after a fill shows the position as it was is measured (`positions.trail-executions`); that the lag of the answer is exactly the lag of the report (one "position service" behind both) is the model's reading of that one observation. With the position report HELD the answer therefore shows the old position until the report is released, across reconnects too. | client, docs, design | Position lag scenarios; what production's own fresh reads (`execution_snapshot`, resize) see. |
| `positions.nonzero-on-sync` | A positions answer lists only positions that are not zero: a position closed while nobody was connected is absent, never sent as zero. The 2026-11-14 audit records the consequence (a flat account read as long after a reconnect) as "likely", from review, not from a capture. IBKR is also said to list a zero row for an instrument traded since TWS started; that would make the positions-cache incident harmless, so this is the choice that can expose it. | design | S14 and every verdict after a reconnect or gateway restart with a position closed meanwhile. |
| `positions.zero-on-close` | Inside a session, a position that closes is reported as a row with position 0: when the broker shows it closed, to every session that follows positions; and in the answer to a positions request, to a session that was last told it holds the position and has not heard otherwise (it had sent `cancelPositions`). A session is never left holding a row the gateway has stopped standing behind. | docs, design | Whether the client's cache is corrected in-session. |
| `order.ack` | Acknowledges with OpenOrder + OrderStatus. Status is `Submitted`; `PreSubmitted` for a stop, for a leg whose entry has not filled, and for an order held for the open. | client, docs | Nothing on the order path distinguishes the two working statuses. |
| `order.warning-2109-timing` | Sends 2109 on receipt: before the acknowledgement (whatever its latency), and also for a staged order. | guess | FN-B: a MKT / STP order gets an observation at once, a LMT order only with its acknowledgement. |
| `order.held-399-details` | Sends 399 together with the acknowledgement, with a fixed text; holds a LIMIT order that lacks the outside-hours attribute the same way; marks a held order `PreSubmitted`. | guess | Session scenarios. |
| `order.staged-until-transmit` | An order with transmit off is kept, unseen by the market and unacknowledged, until an order of its family (its parent, or a child of the same parent) arrives with transmit on; then the whole family is transmitted. | docs | Bracket scenarios. |
| `order.validation-codes` | Refuses a bad side, size, order type or account with 321 and a missing price with 110. Production never sends these; the specification flags the frame itself. | guess | Only the code the client sees. |
| `order.unknown-contract-200` | Refuses an order, a quote or a details request for an unknown conId with 200. | docs | Not reachable from the catalogue's instruments. |
| `order.unknown-parent-135` | Refuses an attached order whose parent it does not hold with 135. | docs | A bracket whose entry was refused. |
| `order.duplicate-id-103` | Refuses a new order under the id of one that has ended with 103, as long as the gateway has not restarted since. After a restart the id is taken as a NEW order: that is measured (`ids.restart-reissues`), and it is the opposite of what the first version of this gateway did while citing the same incident. | docs | An order id reused within one gateway lifetime (MMR's ids only rise). |
| `order.rejected-on-arrival` | A rejection names the order with an error; orders attached to it get 202. It lands at once, not after the acknowledgement latency. | docs, design | Displaced-stop restoration (S8), FN-E. |
| `order.rejected-later` | An order that has been transmitted and not acknowledged can be rejected by an explicit event with 201, 321 or 10052. | design | The rejection family. |
| `modify.applied` | A PlaceOrder under the id of a working order, other than an OCA change, replaces quantity and prices and is echoed. A quantity at or below what has filled is refused (321). MMR modifies no order today. | docs | Nothing: the specification forbids the frame. |
| `modify.another-order-105` | A PlaceOrder under the id of a working order that names the other side or another instrument is refused with 105 ("Order being modified does not match original order") and changes nothing. The code is from IBKR's message list; ib_async treats it as a warning. Reachable only by a client that reuses the id of an order still working (the real client is told of it and keeps clear). | docs | Nothing on the order path; it keeps a wrong frame from rewriting the book. |
| `bracket.child-waits-for-parent` | An attached order can trade at most what its entry has filled, less what the other legs have traded. | docs | Attached legs on a partial fill (the design's section 13 names this). |
| `bracket.parent-cancel-takes-children` | Cancelling an entry cancels its attached orders, with a status and 202 each. | docs | FN-C, to-market of an entry with a stop leg. |
| `oca.explicit-group` | In an explicit OCA group a complete fill, or a cancel, of one member cancels the others whatever the OCA type; a partial fill changes nothing. A member that belongs to another client is that client's news (its status and a 202), not the news of the client whose order ended it. Production creates no OCA group. | docs | Only orders a test hands to ib_async directly. |
| `cancel.unknown-10147` | Refuses a cancel for an id it does not hold with 10147. | docs | Cancel-after-restart scenarios. |
| `cancel.staged-is-silent` | Cancelling an order that was never transmitted removes it and sends nothing (ib_async marks such a trade Cancelled locally and expects nothing). | library | Bracket rollback before the last leg. |
| `cancel.refused-while-working` | An explicit event refuses an outstanding cancel with 10148 ("state: Submitted"); the order keeps working and no status follows. ib_async's source lists 10148 among the codes that leave an order as it was. | library | The coordinator's wait for a terminal status. |
| `cancel.global` | `reqGlobalCancel` is a cancel request for every working order of the account: whichever client placed it, and whether or not that client is connected (each is cancelled when its request falls due; a connected client is told of its own orders only). | docs | cancel-all. |
| `status.pending-cancel` | A status built while a cancel is outstanding says `PendingCancel`. | docs | What a refresh shows mid-cancel. |
| `status.blank` | An explicit event sends an OrderStatus with a status and no `filled` / `remaining` / average price. | design | D6 and the "unreadable report" paths. |
| `fill.report` | A fill is ExecutionDetails + CommissionAndFeesReport (1.00 USD) + the order's OrderStatus, plus the status of every order the fill ended or woke. Exec ids are `0000e0d5.<n>.01.01`. The status is the order's status when the report is DELIVERED. A client that learned of a fill from an executions answer while its report was held is still owed the status, and gets it when the held reports are released. | client, docs, design | Ordering of status against execution. |
| `fill.price` | Fills at the instrument's fixed price, or at the order's limit / stop price where the market would have had to move to reach it. | design | Valuations only. |
| `fill.during-cancel` | An armed order fills 0.2 s after a cancel request; the pending confirmation then answers 10148 "state: Filled" (that message is measured, the timing is the design's). | design | D10b, S9. |
| `events.while-disconnected` | Fills and cancels with no session connected change the truth and are not replayed as events: the next session learns them from open orders, completed orders, executions and positions. That includes a cancel the broker had been ASKED for before the socket dropped: it is carried out when it falls due all the same. News that was on its way to a session when it dropped is lost with that session, and is not handed to the next one. | docs, design | Every drop and restart scenario. |
| `whatif.reply` | One OpenOrder with margins equal to a quarter of quantity x price and equity equal to NetLiquidation; or error 201; or nothing. ib_async's source says TWS first sends a reply without margins; that first reply is not sent. | client, library | Only whether the leverage check passes; the amounts are not judged. |
| `quote.snapshot` | bid = ask = last = close = the instrument's fixed price and a volume, in one burst, then the end marker for a snapshot. The measured staggering (last first, the rest seconds later) is not modelled. | client | The two-stage snapshot wait is not exercised. |
| `pnl.stream` | A PnL frame at subscription and on `publish_pnl()`; `daily_pnl = None` sends the frame without a daily figure. IBKR sends them about once a second; the gateway only when told. | client | Daily-loss scenarios. |
| `account.no-netliq` | `net_liquidation = None` leaves the NetLiquidation row out of the account stream. | design | The "NetLiquidation unreadable" world. |
| `time.current` | Answers `reqCurrentTime` with the broker's clock: a fixed instant (2026-12-08 15:00 New York) plus virtual time. Every request is answered; production notes that a gateway can suppress sub-second repeats. | client | The link probe. |
| `ids.request` | Answers `reqIds` with the next valid id. | client | Nothing on the order path asks. |
| `config.request` | Answers `reqConfig` with an empty ConfigResponse. | client | ib_async's start-up only. |
| `requests.unanswered` | `answers[kind] = False` leaves one kind of request unanswered while everything else works. The measured case is the whole link going silent. | design | The "positions / open orders unanswered" worlds. |
| `gateway.down` | While stopped, connections are refused; `restart()` drops every session, keeps every position and every transmitted order, forgets an order that was still staged (it lived only in the gateway), and starts the next order id at 1 again. That ids are issued a second time after a restart is measured; that the count restarts at exactly 1, and that the new gateway still knows a WORKING order under its old id (so that a PlaceOrder under it is a modification) and no ended one, are the model's. A cancel request for the id of an order that ended before the restart is therefore answered 10147, not 10148. | design | gateway-restart. |
| `latency.ack-and-execution` | A late acknowledgement and a late execution report take 0.3 s, the measured cancel confirmation time. | design | Which production wait a late answer lands in. |

## Not modelled at all

Absent, not approximated; a scenario that needs one of these cannot be
expressed against this gateway.

* Fragmented or coalesced frames, half-open sockets, a gateway that still holds
  a dead connection (326 persisting after a drop).
* Market data beyond one snapshot burst: streaming ticks, spreads, delayed data,
  10197, farm status messages (2103-2158), 1100 / 1101 / 1102.
* Portfolio rows (`updatePortfolio`), account time, per-position PnL
  (`reqPnLSingle` is accepted and never answered), `reqAutoOpenOrders`.
* Partial-fill handling inside an OCA group, OCA types 2 and 3, IBKR's own
  re-pricing or re-sizing of an order, order conditions, algos, GTD expiry, the
  end of a DAY order at the close.
* Pacing violations, duplicated or re-ordered frames, corrections to an
  execution, commission reports arriving apart from their execution.
* Any instrument that is not a US stock; currencies other than USD.
* More than one account.
