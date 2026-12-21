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
| `sync.completed-orders` | Lists every order of the ACCOUNT (whichever client placed it; the request's `apiOnly` flag is ignored) that reached the broker and has filled or been cancelled, with `completedStatus`, the order's API order id and the filled quantity in the order; a rejected order is not listed, and neither is one that was cancelled before it was ever transmitted (it never left the gateway). A row is not a status: it says how the order ended and nothing else. ib_async mirrors that end onto an order the session already holds and leaves its filled / remaining as they were; an order the session did not hold it files under the permId alone. TWS may report order id 0 here: ib_async keys these by permId, and production has a recovery path for exactly that ("when IB completedOrder reports an orderId of zero", `trading_runtime.py`) which this model therefore never exercises. | client, guess | The start-up replay's matching of fills to orders after a restart; what the replay's own completed-orders request leaves in a Trade. |
| `sync.executions` | Answers `reqExecutions` with every execution of the account, other clients' orders included (the filter is ignored), and its commission report, then the end marker. Only the client that owns an order counts as told of its fills. | client, docs | What a restarted process learns about fills it missed. |
| `sync.account` | Three account rows (NetLiquidation, TotalCashValue, AccountType) and AccountDataEnd; AccountUpdateMultiEnd with no rows. No portfolio rows, no account time. | client | Only NetLiquidation is read on the order path. |
| `positions.answer` | One Position row per position the broker SHOWS, PositionEnd, and from then on a row whenever what it shows changes. That an answer inside the lag after a fill shows the position as it was is measured (`positions.trail-executions`); that the lag of the answer is exactly the lag of the report (one "position service" behind both) is the model's reading of that one observation. With the position report HELD the answer therefore shows the old position until the report is released, across reconnects too. The lag is each fill's own: of two fills inside one lag the second is shown its own latency after its execution, not when the first one is; a fill that is shown shows every fill before it (a held one included); and what is shown never steps back to an earlier fill. | client, docs, design | Position lag scenarios; what production's own fresh reads (`execution_snapshot`, resize) see. |
| `positions.nonzero-on-sync` | A positions answer lists only positions that are not zero: a position closed while nobody was connected is absent, never sent as zero. The 2026-11-14 audit records the consequence (a flat account read as long after a reconnect) as "likely", from review, not from a capture. IBKR is also said to list a zero row for an instrument traded since TWS started; that would make the positions-cache incident harmless, so this is the choice that can expose it. | design | S14 and every verdict after a reconnect or gateway restart with a position closed meanwhile. |
| `positions.zero-on-close` | Inside a session, a position that closes is reported as a row with position 0: when the broker shows it closed, to every session that follows positions; and in the answer to a positions request, to a session that was last told it holds the position and has not heard otherwise (it had sent `cancelPositions`). A session is never left holding a row the gateway has stopped standing behind. | docs, design | Whether the client's cache is corrected in-session. |
| `order.ack` | Acknowledges with OpenOrder + OrderStatus. Status is `Submitted`; `PreSubmitted` for a stop, for a leg whose entry has not filled, and for an order held for the open. | client, docs | Nothing on the order path distinguishes the two working statuses. |
| `order.warning-2109-timing` | Sends 2109 on receipt: before the acknowledgement (whatever its latency), and also for a staged order. A LIMIT order is sent none, and neither is a stop-limit (`order.stop-limit`). One consequence is the library's and worth knowing: a staged order that has been sent a 2109 reads `ValidationError` at the client, and ib_async then makes the client's own cancel of it `PendingCancel`, which nothing the gateway sends ever resolves (`cancel.staged-is-silent`). | guess | FN-B: a MKT / STP order gets an observation at once, a LMT order only with its acknowledgement. A rollback of a staged MKT / STP entry: whether its Trade ever reaches a terminal status. |
| `order.held-399-details` | Sends 399 together with the acknowledgement, with a fixed text; holds a LIMIT order that lacks the outside-hours attribute the same way; marks a held order `PreSubmitted`. | guess | Session scenarios. |
| `order.staged-until-transmit` | An order with transmit off is kept, unseen by the market and unacknowledged, until an order of its family arrives with transmit on: an order attached to the same entry (the usual bracket), or the order itself sent again under its id. Then the whole family is transmitted. A staged order that is sent again is the same order: the new frame's terms replace the old ones (its OCA group included: at the broker the order does not exist yet), nothing is acknowledged while it stays staged, and a frame naming another side or instrument, or one TWS would refuse, changes nothing. Production sends no order twice. While it is staged the broker does not hold it, so it is in no OCA group there: its removal ends no other order (not the working legs of its entry, not the working members of the group it names), and the end of such an order leaves it staged. What takes it is the cancellation or the rejection of its own entry (`bracket.parent-cancel-takes-children`, `order.rejected-later`), and nothing is sent about that either; an entry that FILLS leaves it staged. Production never has a staged order beside a transmitted one of its family (`_place_expressive_order` sends the entry and the take-profit with transmit off and the last leg with it on, which transmits them all), so this decides nothing there; it is stated because the first versions had a staged order's cancel end the WORKING legs of its entry without a word to their client. | docs | Bracket scenarios. |
| `order.validation-codes` | Refuses a bad side, a size that is not a positive finite number, an unknown order type or another account with 321, and a missing, zero, negative or non-finite price with 110. Production never sends these; the specification flags the frame itself. | guess | Only the code the client sees. |
| `order.stop-limit` | A `STP LMT` order is treated as a stop in every respect but one: it needs both its limit and its trigger (110), reads `PreSubmitted`, does not trigger outside the regular session whatever its attribute, and fills at its trigger; and it draws no 2109. The measurements name STOP and TRAIL only; whether IBKR honours the outside-hours attribute on a stop-limit, or warns, is not known. Production places none. | guess | Only orders a test hands to ib_async directly. |
| `order.unknown-contract-200` | Refuses an order, a quote or a details request for an unknown conId with 200; the quote request ends there. A details request that carries no conId is resolved by symbol, and an unknown symbol is refused the same way. | docs | Not reachable from the catalogue's instruments. |
| `order.unknown-parent-135` | Refuses an attached order whose parent it does not hold as a LIVE order with 135: an id it has never seen, or an entry that has ended (cancelled, rejected or filled). Whether IBKR answers 135 in the second case is not known; what the model needs is that such an order is not accepted (attached to a cancelled entry it would work for ever and never be fillable). | docs | A bracket whose entry was refused or cancelled before its last leg arrived. |
| `order.duplicate-id-103` | Refuses a new order under the id of one that has ended with 103, as long as the gateway has not restarted since. After a restart the id is taken as a NEW order: that is measured (`ids.restart-reissues`), and it is the opposite of what the first version of this gateway did while citing the same incident. | docs | An order id reused within one gateway lifetime (MMR's ids only rise). |
| `order.rejected-on-arrival` | A rejection names the order with an error; orders attached to it get 202. It lands at once, not after the acknowledgement latency. A margin preview does not use it up. A cancel request for an order the broker rejected is answered 10148, "state: Cancelled". | docs, design | Displaced-stop restoration (S8), FN-E. |
| `order.rejected-later` | An order that has been transmitted, has not been acknowledged and has not traded can be rejected by an explicit event (201, 321 or 10052 with their texts; any other code, or a text of the test's own). The orders attached to it are cancelled with it, a 202 each, as when the rejection lands on arrival; one that was still staged goes in silence (`order.staged-until-transmit`). An order that has partly filled cannot be rejected: the event does not apply. | design | The rejection family. |
| `modify.applied` | A PlaceOrder under the id of a working order, other than an OCA change, replaces its quantity, order type, prices and outside-hours attribute and is echoed. A quantity at or below what has filled is refused (321), and so is a change TWS would refuse in a new order, with its code; the order then keeps its terms. MMR modifies no order today. | docs | Nothing: the specification forbids the frame. |
| `modify.another-order-105` | A PlaceOrder under the id of a working order that names the other side or another instrument is refused with 105 ("Order being modified does not match original order") and changes nothing. The code is from IBKR's message list; ib_async treats it as a warning. Reachable only by a client that reuses the id of an order still working (the real client is told of it and keeps clear). | docs | Nothing on the order path; it keeps a wrong frame from rewriting the book. |
| `bracket.child-waits-for-parent` | An attached order can trade at most what its entry has filled, less what the other legs have traded. | docs | Attached legs on a partial fill (the design's section 13 names this). |
| `bracket.parent-cancel-takes-children` | Cancelling an entry cancels its attached orders, with a status and 202 each. An attached order that was still staged goes with it in silence: it never left the gateway, and its client is told nothing. | docs | FN-C, to-market of an entry with a stop leg. |
| `oca.explicit-group` | In an explicit OCA group a complete fill, or a cancel, of one member cancels the others, whatever the OCA type and whatever instrument they are on (a group is the account's, by name); a partial fill changes nothing. Members of the same client that a FILL ended are reported with that fill, by their status; cancelled any other way they get a status and a 202 each. A member that belongs to another client is that client's news (its status and a 202), not the news of the client whose order ended it. Production creates no OCA group. | docs | Only orders a test hands to ib_async directly. |
| `cancel.unknown-10147` | Refuses a cancel for an id it does not hold with 10147. | docs | Cancel-after-restart scenarios. |
| `cancel.staged-is-silent` | Cancelling an order that was never transmitted removes it, and what is attached to it, and sends nothing. ib_async marks the trade it was asked to cancel Cancelled by itself, and expects nothing, when it has heard nothing about the order (a Trade still at `PendingSubmit`); one that drew a 2109 it leaves `PendingCancel` (`order.warning-2109-timing`). Of the attached orders the client is told nothing at all. The gateway's record says of none of them that its client was told how it ended: nothing was sent. A later cancel for an order that went this way is answered as one for any ended order is (10148, "state: Cancelled"); whether TWS still knows an id it never transmitted is not known. Nothing else ends with it: one-cancels-all is the broker's rule and the broker never held the order (`order.staged-until-transmit`). | library | Bracket rollback before the last leg. |
| `cancel.refused-while-working` | An explicit event refuses an outstanding cancel with 10148 ("state: Submitted"); the order keeps working and no status follows. ib_async's source lists 10148 among the codes that leave an order as it was. | library | The coordinator's wait for a terminal status. |
| `cancel.global` | `reqGlobalCancel` is a cancel request for every working order of the account: whichever client placed it, and whether or not that client is connected (each is cancelled when its request falls due; a connected client is told of its own orders only). An order that was never transmitted is removed in silence, with what is attached to it, and its client is told nothing. | docs | cancel-all. |
| `status.pending-cancel` | A status built while a cancel is outstanding says `PendingCancel`. | docs | What a refresh shows mid-cancel. |
| `status.blank` | An explicit event sends an OrderStatus with a status and no `filled` / `remaining` / average price. It applies to an order that has been transmitted, and only while its client is connected. | design | D6 and the "unreadable report" paths. |
| `fill.report` | A fill is ExecutionDetails + CommissionAndFeesReport (1.00 USD) + the order's OrderStatus, plus the status of every order the fill ended or woke. Exec ids are `0000e0d5.<n>.01.01`; an execution carries its order's reference. The status is the order's status when the report is DELIVERED. A session that holds the order as a live order (it placed it, or was sent it as an open order) and learned of a fill by ASKING while the report was held is still owed that status, and gets it, once, when the held reports are released. Asking means its executions, and equally its completed orders: neither answer is a status (production's replay asks for both, completed orders first). A session that first met the order among the completed ones is owed nothing: that row is all a broker says about a finished order, and an order status sent to such a session finds no Trade. | client, docs, design | Ordering of status against execution; what a replay leaves in a Trade. |
| `fill.price` | Fills at the instrument's fixed price, or at the order's limit / stop price where the market would have had to move to reach it. A TRAIL has no price of its own and fills at the instrument's. | design | Valuations only. |
| `fill.during-cancel` | An armed order fills 0.2 s after a cancel request (for that order, or for whichever order is cancelled next); the pending confirmation then answers 10148 "state: Filled" (that message is measured, the timing is the design's). The 10148 names the state in its text and nothing more: ib_async leaves the Trade as it was, and the gateway does not count it as the client having been told how the order ended. | design | D10b, S9. |
| `events.while-disconnected` | Fills and cancels with no session connected change the truth and are not replayed as events: the next session learns them from open orders, completed orders, executions and positions. That includes a cancel the broker had been ASKED for before the socket dropped: it is carried out when it falls due all the same. News that was on its way to a session when it dropped is lost with that session, and is not handed to the next one. | docs, design | Every drop and restart scenario. |
| `whatif.reply` | One OpenOrder with margins equal to a quarter of quantity x price and equity equal to NetLiquidation (1,000,000 where the account stream is set to carry no NetLiquidation row: the preview is the broker's own sum); or error 201; or nothing. A preview TWS would refuse as an order is refused with that code. ib_async's source says TWS first sends a reply without margins; that first reply is not sent. | client, library | Only whether the leverage check passes; the amounts are not judged. |
| `quote.snapshot` | The type of the data first (`marketDataType` 1, LIVE: ib_async's decoder writes it on the Ticker), then bid = ask = last = close = the instrument's fixed price and a volume, in one burst, then the end marker for a snapshot. The measured staggering (last first, the rest seconds later) is not modelled. That a quote is typed at all, and LIVE, is what the unit that asks for it reports of four paper sessions of 2026-12-15 (D60, its check M-D3: every one-time snapshot was typed LIVE with a receive time); no file of this repository holds that measurement. A frozen or a delayed type, a halt and a quote that is not typed are not modelled. | client | The two-stage snapshot wait is not exercised. No world has a quote an opening is refused for (owner decision 7): old, delayed, frozen, halted or untyped. |
| `pnl.stream` | A PnL frame at subscription and on `publish_pnl()`; `daily_pnl = None` sends the frame without a daily figure. IBKR sends them about once a second; the gateway only when told. | client | Daily-loss scenarios. |
| `account.no-netliq` | `net_liquidation = None` leaves the NetLiquidation row out of the account stream. | design | The "NetLiquidation unreadable" world. |
| `time.current` | Answers `reqCurrentTime` with the broker's clock: a fixed instant (2026-12-08 15:00 New York) plus virtual time. Every request is answered; production notes that a gateway can suppress sub-second repeats. | client | The link probe. |
| `ids.request` | Answers `reqIds` with the next valid id. | client | Nothing on the order path asks. |
| `config.request` | Answers `reqConfig` with an empty ConfigResponse. | client | ib_async's start-up only. |
| `requests.unanswered` | `answers[kind] = False` leaves one kind of request unanswered while everything else works. The measured case is the whole link going silent. | design | The "positions / open orders unanswered" worlds. |
| `gateway.down` | While stopped, connections are refused; `restart()` drops every session, keeps every position and every transmitted order, forgets an order that was still staged (it lived only in the gateway), and starts the next order id at 1 again. That ids are issued a second time after a restart is measured; that the count restarts at exactly 1, and that the new gateway still knows a WORKING order under its old id (so that a PlaceOrder under it is a modification) and no ended one, are the model's. A cancel request for the id of an order that ended before the restart is therefore answered 10147, not 10148. | design | gateway-restart. |
| `latency.ack-and-execution` | A late acknowledgement and a late execution report take 0.3 s, the measured cancel confirmation time. | design | Which production wait a late answer lands in. |

## Measured around a fill, and what the gateway still does there without a measurement

The order of the paper gateway's messages around a fill was measured on six fills of one
share (2026-12-14 to 2026-12-16; `fill.position-old-size-first` and
`fill.position-ahead-of-report` in `gateway.BEHAVIOURS` cite the record). After a fill that
OPENS a position from flat: a position message with the OLD size 16 ms after the fill's own
status, and the size that reflects the fill 1.42 s and 1.50 s after it. After a fill that
closes a position to flat, an add and a partial sale: the position message with the NEW
size 5 to 22 ms BEFORE the fill's own status, and again within 12 ms.

**Measured again on 2026-12-19, in the US regular session, on about forty fills of the
paper account** (times from the fill's own Filled status, read off the trader's log).
THE FIRST FILL IN A NAME THAT THE ACCOUNT'S POSITION LIST HAS NO ROW FOR, thirteen times of
thirteen: the list tells the OLD size (nothing) twice, about 5 ms before and about 12 ms
after the fill's status, and the size that reflects the fill 0.907, 1.146, 1.178, 1.188,
1.229, 1.239, 1.250, 1.752, 1.806, 1.901, 1.933, 1.934 and 1.947 s after it (twelve
names, one share each but one of two; one of the thirteen a SHORT opened from flat, SELL
1, reported 1.934 s after its fill). EVERY OTHER FILL, more than twenty-five of them: the
message with the NEW size 4 to 9 ms BEFORE the fill's own status. Among those are an add,
a partial sale, a close to flat, a cover to flat, 25 shares at the market in one fill, two
orders of one name working at one moment - and TWO OPENINGS FROM FLAT in a name that the
list still had a row of size zero for, left by a round trip earlier that day. So on that
gateway the late report is of the first fill in a NEW name, and of nothing else that was
measured; the two fills of 2026-12-14 and 2026-12-15 whose report was late (1.42 and
1.50 s) were first fills of the day in their names too. (It is why the unit's bound is
three seconds since 2026-12-19: four of the thirteen were within 100 ms of two.)

ONE broker of the gateway sends a fill's messages in that order, `POSITION_MEASURED`, and
it is none of the catalogue's nine: no scenario explores against it and no record is of
it. Sequences are staged against it by name (`tests/test_execution_reach.py`, "THE
GATEWAY'S MEASURED MESSAGE ORDER"). What the gateway does around a fill WITHOUT a
measurement, there and in the nine:

* **The nine brokers of the catalogue tell the position AFTER the fill's own report, for
  every fill, and tell it once** (`fill.execution-before-position`: at once, half a second
  later, or when a test delivers it). That order was measured for a fill that opens a
  position from flat. For a fill beside a position the OPPOSITE was measured (the new size
  arrives first), and after an opening fill the old size is told once more before the true
  one, which no broker of the catalogue does. So every record of the lag family
  (`position-late`, `position-held`), and every closure or pin that rests on one, is of a
  broker the paper gateway was not seen to be: beside a position it was not seen to leave
  the old size standing at all.
* **Which fill gets the late report: a KNOWN DIFFERENCE, and the broker was not changed.**
  `POSITION_MEASURED` tells the old size again, and the true one 1.45 s later, after EVERY
  fill that meets a FLAT position. The paper gateway did so only after the FIRST fill in a
  name that its position list had no row for (2026-12-19, above): a fill that opened a
  position from flat in a name with a row of size zero was reported like a fill beside a
  position, ahead of its own status, twice of twice. The simulated gateway has no such
  thing as a row of size zero that outlives a round trip, so against it an order asked
  right after a RE-OPENING from flat waits about 1.4 s for a report that the paper gateway
  was seen to send at once; and its one delay, 1.45 s, is inside the range that was
  measured (0.907 to 1.947 s) and not its far end. Every sequence staged against the broker
  opens a position once, from a start that never held it, which is the case that was
  measured late.
* **A short.** `POSITION_MEASURED` gives a fill that opens a SHORT from flat the order of a
  fill that opens a long, and a cover the order of a sale. Measured once each on
  2026-12-19 and as the broker has them: a short opened from flat in a new name (the true
  size 1.934 s after the fill) and a cover to flat (the new size ahead of the status).
* **A partial fill of one order, and fills in quick succession.** Not measured (on
  2026-12-19 neither: 25 shares at the market filled whole, in one fill).
  `POSITION_MEASURED` gives each fill the order of the position it met: a second fill inside
  the second and a half after an opening fill is "beside a position", its new size is told
  at once, and the true size of the fill before it is then never told by itself (the
  position service does not step back). Whether IBKR's position messages can overtake one
  another so is not known.
* **A fill through zero** (a flip). Not measured: it gets the order of a fill beside a
  position.
* **More than one share.** The six fills the order was taken from were of one share,
  outside the regular session; the gateway uses 0.016 s, 1.45 s, 0.01 s and 0.012 s. In
  the regular session an opening fill from flat and a fill to flat were measured first,
  one share each (2026-12-19; the record's paper checks, "Taken": the old size again
  0.026 s after the opening fill's status and the true size 0.907 s after it; the new size
  0.013 s before the status of the fill to flat), and then the forty fills above, in which
  one first fill was of two shares (late, like the others) and one fill of 25 shares in a
  name with a row was reported ahead of its status.
* **The status inside a fill's report runs ahead of late execution reports.** A status is
  the order's status when the report is DELIVERED (`fill.report`): where the execution
  reports are late and an order fills in parts, the first report already says how much has
  filled in all, while the position message beside it carries the first part alone. Since
  unit W1 production counts a fill by the order's cumulative filled quantity, so against
  `exec-late` an order can wait for position messages its order's status ran ahead of
  (one walk of the soak's fixed seed has it: a quarter of a second). Whether IBKR's status
  runs ahead of its execution reports is not measured.

## Seen on 2026-12-20 around reconnects and restarts, with no fill

One more session of the paper stack is on record, of 2026-12-20, with every venue closed
(`docs/REMEDIATION_2026-12.md`, the checks on the paper account, "Taken"): two drops of the
trader's API socket, a restart of trader_service and a restart of the gateway container,
with two GTC stops working throughout. Nothing filled, so it adds nothing to the
measurements around a fill above. What it showed of the gateway, read off the trader's log
and the replies of its commands:

* A new connection was told the account's positions by its own connect. The first exit of
  a holding asked after the socket had returned was placed at its first asking (answered
  in 0.18 s), 1.06 s before the connection's set-up completed. An order of an instrument
  that the connection had not listed waited 0.53 s for the set-up's own read of the
  positions: unit W1's third state, seen on a gateway for the first time, with the unit's
  bound at three seconds.
* Both working stops were listed after the second drop, after the restart of
  trader_service and after the restart of the gateway container.
* While the gateway container was starting, two reconnection attempts of the trader ended
  in `ConnectionError: Peer closed connection during the handshake`, and the third
  connected, 15 s after the drop.

It was the real stack on the paper gateway and not a recording: nothing was replayed
against the simulated gateway, no row above moves to "measured" by it, and none of the
model's sequences was played against a gateway. A read of the positions that does not
come inside the unit's bound, and a position row that states no size, were not seen. One
thing it showed that the simulated gateway does not do is the first line of the list
below.

## Not modelled at all

Absent, not approximated; a scenario that needs one of these cannot be
expressed against this gateway.

* A port that takes a connection while the gateway is starting and closes it during the
  handshake (the paper stack, 2026-12-20, above; the same two lines at the gateway's own
  nightly restart of 2026-12-19). Here a stopped gateway refuses the connection
  (`gateway.down`). Production counts either as a failed attempt and tries again.
* Fragmented or coalesced frames, half-open sockets, a gateway that still holds
  a dead connection (326 persisting after a drop).
* Market data beyond one snapshot burst: streaming ticks, spreads, delayed data,
  10197, farm status messages (2103-2158), 1100 / 1101 / 1102.
* Portfolio rows (`updatePortfolio`), account time, per-position PnL
  (`reqPnLSingle` is accepted and never answered), `reqAutoOpenOrders`.
* What a partial fill does to the other members of an OCA group (types 2 and 3
  reduce them; here every group behaves as type 1 and a partial fill changes
  nothing), IBKR's own re-pricing or re-sizing of an order, order conditions,
  algos, GTD expiry, the end of a DAY order at the close.
* The trailing of a TRAIL order: it is a stop with no trigger of its own, and
  trades when a test says so, at the instrument's price.
* A TRAIL order that states NO TRAIL (neither an amount nor a percentage): the
  simulated gateway takes it and holds it like any trailing stop. IB does not:
  measured on the paper gateway on 2026-12-21, it rejects the order (321, "You
  must enter a Trailing Amount for TRAIL Order"). Since 2026-12-22 production
  refuses such an order at the placement chokepoint, so no path of the model
  sends one to the gateway; only a frame sent AROUND the trader meets the
  difference (the chokepoint table's shape `trail-unset`), and no verdict
  rests on what the gateway does with it.
* Pacing violations, duplicated or re-ordered frames, corrections to an
  execution, commission reports arriving apart from their execution.
* Any instrument that is not a US stock; currencies other than USD.
* More than one account.
