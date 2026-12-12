"""The harness of the execution model: a sequence-level check of the order-placement path.

The shape of the whole thing: the real order path, unmodified, runs above an
in-memory socket; on the far side a simulated IB gateway speaks ib_async's own
protobuf frames and holds the broker's truth; one virtual clock per world makes
every wait cost nothing and every race a matter of values; and a pure
specification, which imports nothing from the code it judges, says what the
broker may be sent and what a caller must never be denied.

This package is the HARNESS half and may change as often as the code under
test does. What is here so far, from the socket up.

BELOW the socket:

    vloop.py       the virtual-time event loop (deadline order, ties in scheduling
                   order, threads never lose to virtual time, every way of being
                   stuck has a name) and the two clocks that stand in for ``time``
    wire.py        framing, message ids, the in-memory transport, and ONE order
                   frame exactly as the socket carried it
    gateway.py     SimGateway: orders, executions, positions and what has been
                   delivered of them; TWS's side of the protocol; latencies that
                   are enumerated, never drawn
    UNVERIFIED.md  every broker behaviour modelled without a measurement

None of these imports ``trader``. Their own tests are
``tests/test_execution_model_loop.py`` and ``tests/test_execution_model_gateway.py``
(a bare, real ``ib_async.IB`` against the gateway).

ABOVE the socket:

    runtime.py     everything a World replaces of the production process, declared
                   as data and installed by one context manager; the sentry that
                   keeps a World off the operator's files, the network and other
                   processes; the inventory of every clock the order path reads
    world.py       World: the production trader_service booted by its own
                   ``Trader.connect()`` on the gateway, restarted by its own
                   ``Trader.shutdown()``, on files of its own

Their tests are ``tests/test_execution_model_world.py``.

BETWEEN the world and the specification (``tests/invariants/execution_spec.py``,
which imports nothing of the code it judges and is never handed one of its objects):

    observe.py     the ONLY module that knows what a production object looks like:
                   the gateway's records, a reply, a journal row and the taps on the
                   risk gate become the specification's own dataclasses
    judge.py       the step protocol: a caller arrives, the call runs to its answer,
                   every fill is told, the specification judges; a step is always run
    findings.py    pinned findings: where the unmodified code is known to leave the
                   specification, each matched by an exact predicate on the structured
                   record, counted, under a recorded ceiling

Their tests are ``tests/test_execution_model_judge.py``.

THE CALLER'S OWN PROGRAMS, which are not one request but several, with decisions between:

    bridge.py      production's ``trader.sdk.MMR`` (``to_market``, ``approve``), run as its
                   caller runs it: on the driver thread, between runs of the loop. Every
                   request it makes is served by the world through the codec both ways; its
                   sleeps and its deadline are on the world's clock (and nobody else's
                   are); its proposals are in production's own store; a request the
                   service left unanswered is never the SDK's to swallow; one method of
                   it is bounded in the world's time, as one request is; a request the
                   service answers only after production's client would have given up
                   on it is refused by name (what the client does at its deadline is
                   not modelled); and a fault of the bridge itself is never taken for
                   the answer of a call

Its tests are ``tests/test_execution_model_bridge.py``. The caller actions that go through
it (a conversion to market; an approval under each proposal row the service can find) are
symbols of the catalogue like any other, and are in its families. (One thing a caller can
do through it is a symbol of no family: a conversion asked AGAIN, of an order that has
ended. The specification has no word for it. What production does then is pinned in the
bridge's tests, as finding FN-AJ.)

WHAT IS DONE TO A WORLD, defined once and by name:

    catalogue.py   the ONE catalogue: the caller actions of the alphabet (each through the
                   entry point a real caller uses), the environments (the nominal world and
                   one thing wrong at a time, each realised with real inputs), the starting
                   inventories, and a Scene that runs a symbol in a world and has it judged;
                   and what the chokepoint table is made of, with the one way a cell of it
                   is run

Its tests are ``tests/test_execution_model_table.py`` (the single-step product: every
caller action in every world from every start) and
``tests/invariants/test_execution_chokepoint_table.py`` (the chokepoint decision table:
every combination of its six columns through the real placement chokepoint, against the
rule restated in the specification, and what the broker then received against the order
that was handed over; what the columns leave out is said there).

SEQUENCES, every one of them:

    catalogue.py   (again) the broker's events, time and the life of the process, as
                   symbols like the caller actions; the caller actions that only a sequence
                   has (a request made again whatever came after it, a cancel included);
                   the FAMILIES (an alphabet, and what is given before its first symbol)
                   and the SCENARIOS each is explored in
    explore.py     the explorer: every sequence over a scenario's alphabet to its depth,
                   shortest first, each in a world of its own, each step judged; a prefix
                   that ends in a symbol that does not apply is dead, and so is everything
                   that extends it; what a scenario comes to is counted and digested
    explored.py    what the exploration found that the findings' own register has no
                   predicate for: further shapes of pinned findings, and findings of its own
    expected_counts.json
                   the record: per scenario, the counts and the digest it is held to

Their tests are ``tests/test_execution_model.py``: one test per scenario. Tier 1 (the default
suite) is depth 2 where nothing is wrong and depth 1 under each world that refuses new
exposure; tier 2 (``MMR_EXEC_MODEL_TIER=2``, in shards with ``MMR_EXEC_MODEL_SHARD=i/n``) is
depth 3 wherever opening is allowed (with ONE declared exception: the four scenarios that
complete the pair matrix, ``catalogue.PAIR_MATRIX``, are 2 deep there) and depth 2 under
each world that refuses it, on production's own event table; tier 3
(``MMR_EXEC_MODEL_TIER=3``, the nightly run) is tier 2 and the exit families one symbol
deeper under each world that refuses.

WHAT SHOWS THAT ANY OF IT HAS TEETH:

    seeds.py       the seeded defects of the design's acceptance benchmark, as data: a defect
                   that happened, or that somebody made to see whether a harness would see it,
                   is an edit to production's source (a file, the exact text that is there,
                   the text the defect puts in its place); and for each, the tests in which
                   the harness has to go red and the verdict it has to say FIRST there. And
                   the recorder that writes down, inside a run, what the judges said

``scripts/execution_kill_matrix.py`` runs it: every seed, one at a time, in a COPY of the
tree (nothing is ever applied to the working tree, which is clean before and the same tree
after), and fails if a defect that is declared killed survives or is named by another rule
first, or if an anchor is no longer in the tree. It is in no suite: it is eighty-one rows and
ninety-one runs, an hour and a half with four of them at a time, and is run when the harness,
the specification or the order path changes.
``tests/test_execution_kill_matrix_wiring.py`` holds, in the default suite, what can go
wrong with it without anybody running it: every anchor is in the tree, every row of the
benchmark has its seed, every test a row names is one, and one seed is put back into a
copy and seen to be named.

A RUN OF A TIER, as one command and as evidence:

    tally.py       what a tier is (which test files, given to which process of a run), the
                   recorder that writes down inside each process what its tests judged, and
                   the one function that puts the processes' parts together and says what
                   the run is: green, red, or evidence of nothing

``scripts/run_execution_model.sh`` is the command (tier 2 in four processes, with the tally of
the run; its second command is the kill matrix), and ``.pre-commit-config.yaml`` has it as a
manual-stage hook. Its tests are ``tests/test_execution_model_tally.py``. What all of this
claims, what it cannot show, how a verdict is read, what to do when one stands and the list
of pinned findings are in ``docs/EXECUTION_MODEL.md``, which
``tests/test_execution_model_docs.py`` holds to the tree.

Tests import the modules as ``execution_model.<module>``: ``tests/`` is on
``sys.path`` under pytest, as it is for ``ib3_harness``.
"""
