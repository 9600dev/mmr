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

Tests import the modules as ``execution_model.<module>``: ``tests/`` is on
``sys.path`` under pytest, as it is for ``ib3_harness``.
"""
