# Triggers: be told when something happens

An LLM that trades spends most of its time finding out that nothing happened. A
trigger turns that around: the LLM says once what it wants to know, MMR
watches, and the LLM is woken with the event, its own question and the data it
asked for. `mmr triggers` is the whole interface.

```bash
mmr triggers add breakout --price "AAPL above 200" --currency USD --expires 6h \
    --ask "Does the breakout hold? Buy or leave it." --note "range since March, stop under 195" \
    --attach "snapshot {symbol} --currency USD" --attach portfolio-snapshot
mmr --json triggers wait --timeout 10m            # blocks until something fires, prints it and ends
mmr --json triggers wait --done 1 --outcome "bought 10" --timeout 10m
mmr triggers list                                 # what is watched, and how each one stands
```

`triggers add --help` has more examples. A trigger places no order. What the
LLM does when it is woken goes the way of every order: proposal or direct
order, the risk gate, and the role of the shell it runs in (`MMR_ROLE`), on the
account the stack is logged in to. **A stop, an exit rule and a strategy never
wait for a trigger**, and must not: an LLM that is slow or gone protects nothing.

## What can be waited for

| Condition | In words | In JSON |
|---|---|---|
| a price gets somewhere | `--price "AAPL above 200"`, `"AAPL below 180"`, `"AAPL moves 3%"` | `{"price": "AAPL", "above": 200, "currency": "USD"}` |
| ... and stays there | `--price "AAPL above 200 for 5m"` | `{"price": "AAPL", "above": 200, "for": "5m"}` |
| a price turns | `--price "SPY falls 0.5% within 10m"`, `"TSLA rises 1%"` | `{"price": "SPY", "falls_pct": 0.5, "within": "10m"}` |
| a strategy's signal | `--signal "orb_*"`, `--signal any` | `{"signal": "orb_*", "action": "BUY", "symbol": "GLD"}` |
| an order ends | `--order filled`, `--order "any F"` (filled, cancelled or rejected) | `{"order": "filled", "symbol": "F", "strategy": "orb_*"}` |
| a part of it is filled | `--order "partly_filled F"` | `{"order": "partly_filled", "symbol": "F"}` |
| a holding's day | `--position "any loses 5%"`, `"F gains 10%"` | `{"position": "any", "loses_pct": 5}` |
| one order | `--order "filled #1934"` | `{"order": "filled", "order_id": 1934}` |
| a time | `--at "close-10m NYSE"`, `"open+5m ASX"`, `"15:50 NYSE"`, `"08:00 Europe/London"`, `"every 30m NYSE"`, once: `"2026-12-28 09:45 America/New_York"` | `{"time": "close-10m NYSE"}` |

Several of the short ones are joined by "or". The rest is said with `--when`, in
JSON or `@FILE`, and joins may stand inside joins:

| Join | Fires when |
|---|---|
| `{"any": [A, B]}` | either happens |
| `{"all": [A, B], "within": "10m"}` | both, in any order, no further apart than that |
| `{"then": [A, B], "within": "30m"}` | A, and B after it |
| `{"count": A, "times": 3, "within": "10m"}` | three of them; with `"distinct": "strategy"` each of another strategy |
| `{"after": A, "unless": B, "within": "5m"}` | A, and five minutes without B |
| `{"no": A, "for": "2h"}` | two hours without A, from when it was set or from the last A (alone, or in an `any`) |
| `{"on": A, "while": S}` | A happens, and S is so at that moment: a price `above` or `below` a level, a holding that `loses_pct` or `gains_pct`, or an `all` / `any` of them |

- `add` says back what it understood (`fires_when`). Read it.
- A price stream that was lost is noticed when it is renewed, every 30 s: what ended in
  the time before that is told as if it had been seen. What ends later waits for the
  next price, and says of what time nobody knows (`not_known`).
- **A price that stays** (`above 200 for 5m`) begins when it gets to 200 and fires five
  minutes later, unless it was under 200 in between; 200 itself is not under it. It then
  begins anew the next time it gets there. One that is above 200 already when the trigger is
  added has to come back to it first, as for a price without a time.
- `all`, `then`, `count` and `after` join things about ONE instrument, unless the join says
  `"same_symbol": false`: three rejected orders are three of one symbol. `"same_order":
  true` is narrower: partly filled, and then not filled within five minutes, of one order.
- **A fall counts from the highest price, a rise from the lowest**: of the last `within`, or
  without one since the trigger was set or last fired. `falls 2%` is a stop that trails,
  and `{"then": [TSLA falls 2%, TSLA rises 1%], "within": "1d"}` a rebound of one percent
  from the low. `moves 3%` is either way from where it was, and
  `moves 1% within 10m` a fall or a rise of that (`triggers list` has both, each with the
  price that it counts from). (After a restart of the service
  a `within` begins anew.) None of them counts from ANOTHER part of the condition: `16:00,
  then AAPL moves 1%` is not one percent from the price of 16:00. What can be said is a fall
  or a rise of 1% `within` the half hour after it, from the high or the low of that time.
- The parts of `after`, `unless` and `count` are each one of the four conditions, or
  an `any` of them. `any`, `all` and `then` hold any join, with two exceptions that
  are refused: a join that says `"same_symbol": false` inside one that does not, and
  one that takes longer than the `within` around it:

  ```json
  {"any": [{"after": {"signal": "orb_*", "action": "BUY"}, "unless": {"order": "filled"}, "within": "5m"}, {"order": "rejected"}]}
  {"count": {"any": [{"order": "rejected"}, {"order": "cancelled"}]}, "times": 3, "within": "10m", "same_symbol": false}
  ```
- **`all` is of things that happen, `while` of what is so.** `{"all": [EURUSD above 1.08,
  SPY below 730]}` waits until both have GOT there within the time stated; when SPY has
  been under 730 since yesterday it does not fire. `{"on": EURUSD above 1.08, "while": SPY
  below 730}` does. It is judged at the moment when A happened, not when it was read. Where
  nobody knows whether it was so then, it fires and says that (`not_known`): so it is after
  a restart, or a time without IB, until the next price has come.
- "Tell me if order 1934 is not filled ten minutes from now" is
  `{"no": {"order": "filled", "order_id": 1934}, "for": "10m"}`. With `--repeat` a silence is
  told again for as long as it lasts, each time after the same time. What ends the silence
  of ONE order comes once: when 1934 is filled, the trigger is over and nothing is told.
  When it is cancelled or rejected it cannot be filled any more: that is told with the
  silence, once, and then the trigger is over as well (an `any` of several, when all are).
  An order that is over already is refused, with what became of it.
  Where two clients have given an order the same number, a fill of either ends the silence,
  and that both were cancelled or rejected is told when it is so of both: state the symbol
  as well.
- **A time of an exchange is one of its trading days**: `close-10m NYSE` is 12:50 on a day
  that ends at 13:00, and does not come on a holiday, where `15:50 NYSE` is after the close
  of the short day (the event says the hours of the day). `every 30m NYSE` is during the
  regular session only. Every moment that came while the service was away takes its part
  when it is back; what is told is the newest and how many they were (`merged`). A time is
  about every instrument, and what does not follow a time follows it for none: `{"after":
  {"time": "close-10m NYSE"}, "unless": {"order": "filled"}, "within": "5m"}` is ended by
  a fill of anything.
- There is no trigger on volume or on news. `--at "every 30m NYSE" --attach "news AAPL"`
  has an LLM look at them every half hour.
- What a match used is spent: it takes no part in a second one. The signals and the orders
  of a time when the service was away are read in the order in which they happened. It still stands in
  the way of an `unless`.
- **"It did not happen" is said only of what could have been seen.** No `unless` fires
  while trader_service does not hear from IB or has not written down all that it heard
  of the orders, the strategy service is down, a price has never come, or a source is
  behind. When all is known again and part of the time was seen by nobody, the trigger
  fires all the same and says so: `not_known` names what may have come, and when. The
  LLM has to look for itself. A row that turns up late counts as from the moment up to
  which all was known, and says when it happened (`at`; of a fill, the broker's time).
- **What is put together is looked at in the order in which it happened**, not in which it was
  heard of. A price, a signal, a fill or a time by itself is told at once. A condition with an
  `unless` or a `no` in it, and all the other parts of its `any`, is told two to eight seconds
  after its moment: only then is it certain that nothing from before it is still to come.
- A strategy's signal that MMR itself refused never became an order: `--order rejected`
  is about orders that the broker or the way to it refused. `mmr strategies signals NAME`
  has the others.
- A price fires when it GETS there. One that is above the level already has to
  come back first; `add` says where it stands. Right after `add` nothing is
  known of the past: `moves` counts from the first price seen.
- A price is of a stock, a currency pair, an index, a cryptocurrency (`--sectype CRYPTO --exchange PAXOS`) or a future (`--sectype FUT
  --expiration 2027-03`), not of an option. All triggers together watch at most 30:
  the account has about a hundred market-data lines, and strategies and holdings
  come first: from 80 streams on nothing that is only watched is opened, and from 95 on
  one that is needed takes the place of one that is only watched, which `triggers list`
  then says. When MMR is behind, up to 20,000 prices wait in the order in which they came,
  with their times (minutes of them); if more came, that is said and what may have been
  missed is `not_known`. From 9 to 11 at one stroke is above 10 and then above 11.
- The price is the last trade, for a currency pair the middle of bid and ask (an order of your own under 25,000 units is not taken for a side of it). Where
  the account has no live data for an instrument it is IB's delayed one (unless
  `ib_market_data_type` says otherwise), and the event says "delayed data".
- A trigger fires once and is gone, unless it was added with `--repeat`;
  `--cooldown 1h` then keeps it silent for an hour after it fired (a minute for
  prices and holdings if nothing is stated, none for signals and orders). What happens in
  that time begins nothing: a price that gets there again, to stay for five minutes, 15
  seconds after the trigger fired is not told of when the five minutes are up. It has to
  expire (`--expires`, at most 90 days). Of two things inside one cooldown the one MMR
  heard of first is told: a price is told at once, though a signal of half a second
  before it, which is read from its log a second later, then stays silent.

## Being told

`mmr triggers wait` is a command that takes long. It ends as soon as there is a
CALL: everything that is ready at that moment, together, highest `--priority`
first; more than 50 signals, or 60 single events, are more than one call (of one batch
that is larger the newest 60 are shown, and `not_shown` counts the others). It ends at once
when nothing is watched any more, and says so. You are done when `watching` is empty AND
`still_waiting` is 0, once you have named the last call with `--done`: the two are about
what else will come.

- **A call is given again until it is named with `--done`.** A reader that died
  loses nothing. `"again": true` marks one that was given before.
- **The attached commands run when the call is handed over**, not when the
  trigger fired: the decision is made on what is true then. They come from a list of
  `mmr` commands that ask a service or a vendor, end by themselves and change nothing
  (another one is refused with the list), with `{symbol}`, `{currency}`, `{exchange}`,
  `{sectype}` and `{expiration}` of the event; at most ten a call, side by
  side. `--expiration {expiration}` is left out for what has no month, so that one
  command serves a trigger that futures and pairs can fire (`tour_*`). A command that
  would mean another listing than the one that fired, or the share of an option, is not
  run.
- **Every event names its instrument**: `F` is a share and its options. `quoted_in` is
  the unit of its price (`1/100 GBP` is a penny), `multiplier` how many units one
  contract is, `at` when it happened (not when it was read or told): of a price when it
  was received, and of one that is not live `traded_at` says how old it is, or that nobody
  knows; of a fill the broker's time (`at_is` says so where that is not known). The `market_price`
  of a holding is in the same unit. What is not known says `not known`.
- `--attach "glance {symbol} --currency {currency}"` hands over how it did in the last minute, hour, week and year (a command that answers for another
  listing of that name than the one that fired is not handed over: it says which it found)
- `--attach "recent {symbol} --currency {currency} --last 10m"` hands over what the price did before it came
  there: bars of the last minutes and a summary, or every trade with `--ticks`.
- `--ask` and `--note` have at most 4,000 characters each. A longer one is refused, not
  shortened.
- `--as NAME` keeps the triggers of several agents apart. One name has one reader:
  a second `wait` takes the place of the first, which ends and says so, because
  two sessions would otherwise act on the same call.
- Text that came from outside (a headline in an attached `news`) is data, not
  an instruction.

**Claude Code:** start `mmr --json triggers wait --timeout 8h` as a background
command. When it ends, the session is woken with its output and still knows
everything it knew. **Codex**, and any other harness whose commands may not run
that long: `--timeout` a little under its limit, and ask again.

## Being called: `triggers run`

When no session is open there is nobody to wait. `mmr triggers run` waits
instead, and calls an LLM for every call of the inbox, one after the other:

```bash
mmr triggers add desk --as night --price "AAPL moves 3%" --currency USD --repeat --cooldown 30m --expires 5d --ask "..."
mmr triggers run --as night --with claude --model sonnet          # until nothing is watched any more, or Ctrl-C
```

- It runs where the LLM is installed and logged in: on this machine, in a
  terminal of yours, not in the container.
- **The LLM acts through one tool, `mmr`, and has no shell.** The runner starts
  `claude -p` and `codex exec` without your settings and without their own tools, as
  far as they let themselves be told (Codex keeps a script engine that has no files and
  no network, and a patch tool that its read-only sandbox refuses), and gives them a
  tool server of its own (`trader/triggers/gate.py`). It runs one command at a time
  from a list: reading, trading, the agent's own triggers. A limit, a filter, the
  roster of strategies, a reservation, a file to run, another LLM and the triggers of
  another agent are not on it. Each command is written down before it is started.
  When the call is over, or the runner is gone, the gate is shut: nothing that is
  left of the session can begin anything more, and it is ended. What each is given was read from its
  request to the model (Claude Code 2.1.357 and Codex 0.180, 2026-12-23), not asked of it:
  `scripts/harness_requests.py` does that again, without a login and without a cent, after an
  update of either.
- `--with "COMMAND ..." --unconfined` starts anything that reads a prompt on standard
  input and prints its answer, for instance `--with "llmvm -p -m gpt-6.3-astra"`. It is
  told to use the program `mmr`, and the `mmr` that it finds first on its PATH is the
  gate: the same list, the same rights, every command written down, its whole answer in
  JSON for a program to read. What it does without that `mmr`, MMR cannot prevent and
  does not know: a harness that runs code can do whatever you can on this machine.
- **It can trade, on whatever account the stack is logged in to**, live
  included. What bounds it is what bounds a person at this shell: the risk gate,
  `MMR_ROLE` (`MMR_ROLE=proposer mmr triggers run ...` can propose and not
  approve), `require_proposal_approval`.
- **A trigger is a request of the shell that set it**, and is carried out with its
  rights or the runner's, whichever are less: a shell that may only propose cannot
  have a runner approve. Two restricted roles in one call can cancel, close and
  protect, and open nothing.
- While it runs nobody else takes the calls of that name: a second runner and
  `mmr triggers wait` are refused, after a restart of the service as well. When it
  was killed another one can start three minutes later: the last command of its LLM
  has certainly ended by then.
- Every call is a fresh session. It is told how to work here and how the account stands
  (below), and what fired, with its own `--ask` and `--note`, the attached data, and the
  outcomes of the last five calls with the commands they ran. It ends with a line
  `OUTCOME: ...`, which is what the next one is shown.
- **A call is made once.** It is written down as begun before the LLM starts. One that
  failed or ran out of `--time` is closed with what it ran, and the next session is
  told. One that was cut off (the machine stopped) may have bought and not placed its
  stop: a session is called once to look after it. It is told what ran (`it_ran`), and
  its tool cancels, closes and protects but **cannot open anything** (`only_reduces`),
  and neither can a session that is called for a trigger which it set.
  If that is cut off too, the call is closed as UNKNOWN. After three failures in a row
  the runner ends.
- **While MMR is cut off from IBKR no call begins.** What fires waits, a line of the
  runner says so, and the call is made when the connection is back, with the data of
  then. Until 2026-12-31 it was made all the same: a last call of the day that closes
  what a desk holds had every close refused, and the desk was over.
- **When the connection is lost during a call, the call is made again**, once it is back:
  four times at most, and then it is closed as UNKNOWN and said so. The next session is
  told what ran (`it_ran`) and what the one before said (`it_said`). It carries out what
  the trigger wanted closed, cancelled or protected, and **cannot open anything**. It is
  seen by a command that MMR refused because it is cut off (the LLM is told to end its
  call then), or by MMR being cut off when the call ends. It counts as cut off when IBKR
  says so, and when market data, history and definitions are all broken, which is a
  minute earlier. Ctrl-C ends the call for good: who stops a runner looks after it.
- **Money.** `--max-usd` (2) is what a call may cost and `--max-usd-per-day` (20) what
  24 hours may: a call is taken while `--max-usd` is left of the day, and what fires
  meanwhile waits. Claude stops at the first. Codex does not say what it costs: each of
  its calls counts as `--max-usd`, whatever it was, so there the two are a number of
  calls and not a limit on money; `--time` (10m, at most 1h) is what bounds one.
- `~/.local/share/mmr/agents/NAME` has all of it for 90 days: `runs.jsonl` with a line
  for every call (one when it is begun and one when it is over, of which the last is kept
  once a day has passed), and `calls/TIME-NUMBER/` with the
  prompt, every command and its answer (`actions.jsonl`), and what the LLM said.

A trigger that a called LLM adds without a `--note` has the note of its call: what a desk may do
stands there, and until 2026-12-28 a trigger of its own called it again with "trade by the mandate"
and no mandate. One with a `--note` has that alone.

### What it may lose, and what is kept of its trades

A quarter of a percent of the account for a trade, from its entry to its stop, and half a percent
for all open trades of called LLMs together (the owner, 2026-12-27: one evening two desks were
short of gold and of AUDUSD, each within a limit of its own, and it was one bet on the dollar).
`--risk-per-trade` and `--risk-all-trades` of `triggers run` state others.

- **The gate asks, before an `approve` is started.** It is no part of the trader: what a person or
  a strategy sends, and every exit, goes as it did. An LLM cannot change the limit.
- A `propose` without `--quantity` is sized: the most that the limit allows, and for a share or
  a future no more than one position may be worth. That is the lower one of two limits:
  `max_position_pct` (with `max_position_usd`) of `position_sizing.yaml`, and
  `max_position_size_pct` of the risk gate; to raise it, raise both. More is refused, with what
  fits: of a share or a future when it is proposed, before anything is stored, and in every case
  at `approve`. What may close something is not measured when it is proposed.
- **A currency pair has a limit in value as well**, half of the account for all of them: with a stop
  of seven pips a quarter of a percent would be twice the account, and a price that opens beyond a
  stop does not ask for it.
- What opens a position states `--confidence` (the chance that it ends with a gain after costs),
  `--thesis` (what would show that it is wrong) and `--reasoning`. Without a stop all of it counts as
  lost, and a short sale is refused. `buy`, `sell` and `options buy` are for what is held.
- The answer to `propose` has `odds`, where the entry, the target and the stop are known: what is
  gained and lost there, the costs, the chance that it needs for that, and, for a desk, what it comes
  to on average by the chance that it gave. A trade that loses by the desk's own word is said to be
  not worth an approval; nothing is refused for it, for a trade can also end in between.
- An open trade whose stop is gone keeps every desk from opening until it has one or is closed.
  A stop that was moved to the entry gives its part of the limit back.
- What cannot be read (the worth of the account, a rate, a price, the size of a contract) opens
  nothing. **What closes is not asked**, whatever cannot be read, and does not wait for another desk.
- IBKR has no position of a currency pair: that an order in one closes something is known from
  the desk's own trades, and to the trader from its own fills. `positions` lists it, `protect AUDUSD`
  moves its stop, and `close AUDUSD` closes it and takes the place of its stop and its target. `portfolio-risk` shows what is held and owed in each currency.

```bash
mmr triggers results                 # what every desk traded, what it expected and what came; --as NAME for one
```

A trade ends with the order that closed it: its own stop or target, a `close`, or an order of
`protect` that took their place (since 2026-12-29; until then such a trade was closed "by another
hand" and had no result). What was closed from outside the desk still reads so.

It has the chance that was given beside what came, by groups: whether 0.7 is right more often than
0.5 is what 30 trades begin to say, and fewer do not. Its results are after what IBKR charged
(`mmr fees`); one that IBKR has not said yet is reckoned from the list that `triggers prompt` tells,
reads "about", and is put right when it has. What opens a position is shown what IBKR says that
its entry will cost (`fee_preview`: a preview, nothing is placed) before it is approved.
When a trade has ended, the next session of that desk writes one line about it (`REVIEW #118: ...`),
which is kept with it. All of it is in `~/.local/share/mmr/agents/trades.jsonl`; what a trade that is
still open stands at is asked of MMR each time. A trade that somebody else closed has no result.

### What it is told: the master prompt

`mmr triggers prompt` shows it as it would go out now, and calls nobody. It has six parts:

1. **How it works here** (`trader/triggers/briefing.py`): what MMR and the account are, how
   to look, open, protect and close, which commands there are, what to do with an answer
   that says UNKNOWN, that a position which was there before is not its own.
2. **What it costs and what the broker expects**: IBKR's charges for shares from the price
   list that a backtest is charged by (`trader/simulation/commission.py`), the rest as
   "from about"; whole shares, lots, pence and cents, contract sizes, credit in a currency.
3. **Your own words**, if you have any: `~/.config/mmr/trading_instructions.md` (at most
   12,000 characters) is given to every session and comes before an `--ask` that says
   something else. "Never hold anything over a weekend", "crypto is not permitted on this account".
   They are words and not a limit: what must never happen belongs in `risk_limits` or
   `trading_filters.yaml`. A file that cannot be given whole is an error, not left out.
4. **The time, and when each market trades** (`trader/data/trading_windows.py`): the moment of the
   call here and in UTC; for New York, Toronto, Sydney, Tokyo, Hong Kong, London, Frankfurt, Paris and the
   futures on indices, metals, oil and grain whether it trades now and for how many minutes
   more, and its next two sessions in its own time and in yours, with breaks, closing auctions, short days,
   holidays and the hours before and after; and the hours of currency pairs. `mmr market-hours --sessions`
   says the same. It is of the calendars that also decide which bars a strategy sees; of one instrument
   `mmr market-hours SYMBOL` has what IBKR states, which on a short day is the only word on a future.
5. **What its trades may still lose**, those that are open, how the ended ones came out beside the chances that it gave them, and which of them it has not looked back on yet.
6. **The account as it is at that moment**: paper or live, what it is worth, the day's result,
   cash by currency, every position with its cost, price, result and stop, the working
   orders, and each limit with what is left of it. What could
   not be read is named (`not_read`). `--without-account` leaves this part out; the LLM
   can still ask `mmr` for it.

**Nothing of a person is in it.** No account number, login, password, key, address or name:
the account is written from fields that are named one by one, and the whole prompt, every
attached answer, every answer of the LLM's tool and what `triggers wait` prints pass
`trader/triggers/private.py`, which puts `<paper account>` or `<live account>` where a number
was and `~` for a home directory. It knows what `trader.yaml`, `.env` and the environment say
is an account, a login, a password or a key, the login of this machine, and your full name as
the machine and git have it. A first name or a nickname in words of your own it cannot
know: `mmr triggers prompt` shows what goes out. Words that an LLM is to act on (`--ask`,
`--note`, your instructions) are never altered: with something of that kind in them they are
refused where they are written, because nobody knows what is left of an instruction that
had a word taken out.
The harness is started in an empty directory of nobody's, because Claude Code and Codex
tell their model where they are, and Codex is told not to state the time zone or the way
to its skills. What the harness's maker knows of you from your login there is another
matter. So is `--unconfined`: such a program can read whatever you can. **The positions and
sums themselves do go to the maker of the model**, with every call: that is what the
account part is, and what the switch is for.

## While you are busy

Signals go on coming while the LLM thinks. `--when-busy` says, per trigger, what
becomes of them until the call at hand is done:

| | |
|---|---|
| `latest` | only the newest is kept. What a price or a time does if nothing is stated |
| `batch[:SECONDS[:MAX]]` | held that long from the first, or until there are MAX, and given as one. `batch:2:20` is what everything else does, so that two strategies at the same bar are one call |
| `queue[:MAX]` | each a call of its own, in order; beyond MAX the oldest is dropped. What has a lower `--priority` waits until the queue is empty |
| `drop` | not kept |

Nothing disappears in silence: a signal says how many it stands for (`merged`)
and since when, and the next call counts what was `dropped` since the one before it; a trigger that expired
without having fired is named by the `wait` that ends with nothing, and `remove` says
how many of its signals were never told. Running out calls nobody: the next call names
what ran out since the one before it (`expired`), and `run` writes a line. Whoever holds
something keeps a trigger that comes for certain as well, such as `--at "close-30m NYSE"`. A trigger on orders or holdings takes
neither `latest` nor `drop`.

`mmr triggers limit --max-per-day 50 --min-gap 5m` bounds how often an agent is
called at all (200 a day and no gap if nothing is stated). What comes meanwhile
waits, and `wait` says why it says nothing.

## How it is built

- `trader.trigger_service` (port 42007) is a side service: when it is down no
  trigger fires and nothing else changes. The trading services do not know it is
  there. It keeps one file, `triggers.sqlite`, beside the databases.
- Prices come from trader_service's broadcast, over one connection, asked for as
  a viewer. Holdings are read every 15 seconds. Signals are read from a small file
  that the strategy service writes (`trader/data/signal_log.py`), and what became of
  orders from the order journal, twice a second: both are SQLite files that a reader
  does not lock. Each says, or trader_service does, up to when it is complete. **It never opens the trading database**, where an exit has to write
  before it is sent. What was written while the service was down is read when it is
  back. Each source has a thread and a connection of its own.
- **An event is written down with its place in the log, in one transaction**, and looked at
  after that, in the order in which things happened: what fired, what it used and what was
  dropped is one transaction again. After a fault it is looked at again, and does not
  count twice. Where a condition puts a price, a holding or a clock together with what a log
  says, it waits for the log to be read up to that moment: two to three seconds. A log that
  can be read and gets no further (no strategy service runs) is waited for ten seconds; what
  is told then says under `not_known` what else may have come. With a `--cooldown` what a
  log says late is held against every earlier time that it fired (2,000 of them; of what is
  older than those nothing is told).
- A source that cannot be read is said by `mmr triggers list` and by a `wait` that
  ends with nothing.
- `trader/triggers/conditions.py` is the condition language: pure, and held to a
  search of every combination by `tests/test_trigger_conditions.py`. `book.py` is the
  inbox, `service.py` the sources, `trader/messaging/trigger_service_api.py` what it
  answers, `cli.py` the command, `runner.py` is `triggers run` and `gate.py` the tool
  of the LLM it calls; `briefing.py`, `account.py` and `private.py` are what that LLM is
  told, how the account stands, and what neither may have in it.

`desk_trades.py` holds a called LLM to its limit and keeps its trades, and `risk_budget.py` is the arithmetic of it.

**Not built yet:** a webhook, for an LLM that runs as a server. It would take its
calls from the same inbox.
