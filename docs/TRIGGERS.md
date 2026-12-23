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
mmr triggers                                      # what is watched, and how each one stands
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
| a strategy's signal | `--signal "orb_*"`, `--signal any` | `{"signal": "orb_*", "action": "BUY", "symbol": "GLD"}` |
| an order ends | `--order filled`, `--order "any F"` | `{"order": "filled", "symbol": "F", "strategy": "orb_*"}` |
| a holding's day | `--position "any loses 5%"`, `"F gains 10%"` | `{"position": "any", "loses_pct": 5}` |

Several of the short ones are joined by "or". The rest is said with `--when`, in
JSON or `@FILE`, and joins may stand inside joins:

| Join | Fires when |
|---|---|
| `{"any": [A, B]}` | either happens |
| `{"all": [A, B], "within": "10m"}` | both, in any order, no further apart than that |
| `{"then": [A, B], "within": "30m"}` | A, and B after it |
| `{"count": A, "times": 3, "within": "10m"}` | three of them |
| `{"after": A, "unless": B, "within": "5m"}` | A, and five minutes without B |

- All but `any` join things about ONE instrument, unless the join says
  `"same_symbol": false`.
- What a match used is spent: it takes no part in a second one.
- A price fires when it GETS there. One that is above the level already has to
  come back first; `add` says where it stands. Right after `add` nothing is
  known of the past: `moves` counts from the first price seen.
- The price is the last trade, for a currency pair the middle of bid and ask.
- A trigger fires once and is gone, unless it was added with `--repeat`;
  `--cooldown 1h` then keeps it silent for an hour after it fired (a minute for
  prices and holdings if nothing is stated, none for signals and orders). It has to
  expire (`--expires`, at most 90 days).

## Being told

`mmr triggers wait` is a command that takes long. It ends as soon as there is a
CALL: everything that is ready at that moment, together, highest `--priority`
first. It ends at once when nothing is watched any more, and says so.

- **A call is given again until it is named with `--done`.** A reader that died
  loses nothing. `"again": true` marks one that was given before.
- **The attached commands run when the call is handed over**, not when the
  trigger fired: the decision is made on what is true then. They are `mmr`
  commands that only read, with `{symbol}` and `{conid}` of the event; at most
  ten a call, side by side.
- `--as NAME` keeps the triggers of several agents apart.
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
- `--with claude` starts `claude -p`, allowed to run `mmr` commands and nothing
  else. `--with codex` starts `codex exec` in its sandbox with the network open,
  because the services answer on the loopback. `--with "COMMAND ..."` starts
  anything that reads a prompt on standard input and prints its answer.
- **It can trade, on whatever account the stack is logged in to**, live
  included. What bounds it is what bounds a person at this shell: the risk gate,
  `MMR_ROLE` (`MMR_ROLE=proposer mmr triggers run ...` can propose and not
  approve), `require_proposal_approval`.
- Every call is a fresh session. It is told how to work, what fired, its own
  `--ask` and `--note`, the attached data, and the outcomes of the last five
  calls. It ends with a line `OUTCOME: ...`, which is what the next one is shown.
- **A call is made once.** One that failed or ran out of `--time` may have traded
  before it did: it is closed as FAILED or UNKNOWN, and the next session is told.
  After three failures in a row the runner ends.
- `--max-usd` (2) bounds a call and `--max-usd-per-day` (20) a day, for a harness
  that says what it costs (claude does). `runs.jsonl` in
  `~/.local/share/mmr/agents/NAME` has a line for every call.

## While you are busy

Signals go on coming while the LLM thinks. `--when-busy` says, per trigger, what
becomes of them until the call at hand is done:

| | |
|---|---|
| `latest` | only the newest is kept. What a price does if nothing is stated |
| `batch[:SECONDS[:MAX]]` | held that long from the first, or until there are MAX, and given as one. `batch:2:20` is what everything else does, so that two strategies at the same bar are one call |
| `queue[:MAX]` | each a call of its own, in order; beyond MAX the oldest is dropped |
| `drop` | not kept |

Nothing disappears in silence: a signal says how many it stands for (`merged`)
and since when, and the next call names what was `dropped`. A trigger on orders
or holdings takes neither `latest` nor `drop`.

`mmr triggers limit --max-per-day 50 --min-gap 5m` bounds how often an agent is
called at all (200 a day and no gap if nothing is stated). What comes meanwhile
waits, and `wait` says why it says nothing.

## How it is built

- `trader.trigger_service` (port 42007) is a side service: when it is down no
  trigger fires and nothing else changes. The trading services do not know it is
  there. It keeps one file, `triggers.sqlite`, beside the databases.
- Prices come from trader_service's broadcast, over one connection, asked for as
  a viewer. Signals and orders are read from the event log once a second, only
  while a trigger asks for them; what was written while the service was down is
  read when it is back. Holdings are read every 15 seconds.
- `trader/triggers/conditions.py` is the condition language: pure, and held to a
  search of every combination by `tests/test_trigger_conditions.py`.
  `book.py` is the inbox, `service.py` the sources and the RPC, `cli.py` the
  command.
- A source that cannot be read is said by `mmr triggers` and by a `wait` that
  ends with nothing.

- `runner.py` is `triggers run`.

**Not built yet:** a webhook, for an LLM that runs as a server. It would take its
calls from the same inbox.
