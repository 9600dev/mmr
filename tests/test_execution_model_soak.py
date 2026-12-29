"""THE SOAK of the execution model: long walks through the catalogue's own state machine,
drawn and not enumerated (``tests/execution_model/``; the design's tier 3).

WHAT IT IS, AND WHAT IT IS NOT. The exploration (``tests/test_execution_model.py``) runs EVERY
sequence over an alphabet, and so stops at three symbols. A walk is thirty: the same symbols,
through the same entry points, in the same worlds, judged after every step by the same
specification (``tests/invariants/execution_spec.py``), with the socket dropped under it, the
market trading while nobody is connected, production's own reconnect loop getting through
when time is let pass, the process shut down and started again on its files, the gateway
restarted, and production's start-up reconciliation running eight seconds into every process
that lives so long. A SEED is eighty of them (``WALKS`` x ``STEPS``: "80 x 30"). Nothing a
walk shows is a claim about every sequence, and nothing here gates: what is sampled can tell
that something is wrong, and never that nothing is.

WHAT IS WALKED (``SOAKED``). Every scenario the catalogue explores, read off its declarations
and not chosen again: 111 of them (a family, a world, a starting inventory, a broker of one
disposition, a boot interleaving), ``STEPS`` deep instead of two or three. None is set aside,
and one is not walked as the catalogue builds it: the world with a turnover cap, whose cap
the catalogue sets where three symbols cannot reach it and a walk sets where thirty cannot
(``for_a_walk`` says why: the specification has no word for that cap, and calls a refusal
it rightly makes a gate that refuses everything). A walk's alphabet is its scenario's own and
what this tier is for (``ADDED``): the link (a drop, a gateway restart, the two outages in
which the broker does something meanwhile), the process (a restart), time (a second, a
minute), and the market trading, which it does whether or not anybody is connected. One
family, the link and the process (``PACED``), is walked with ib_async's request throttle ON;
see PACING.

THE START-UP RECONCILIATION RUNS, in every world this file builds. Tiers 1 and 2 leave it
out (the design's fake 10: report-only, and nothing three symbols deep lasts the eight
seconds production gives it); the design has it run in the boot test and in this tier. It is
not on the order path, and it is on the order path's connection: it asks the broker for every
open order and every execution, under the request key the order paths' own reads of the open
orders share. ``run`` is the one function here that makes a world, and it makes every world
with the reconciliation on: a walk's in the tier, and equally the world of every sequence the
DEFAULT SUITE replays (the positives of what the soak found, their strict xfails, the
printing), so that a sequence replayed is in the world its walk was in. What a walk keeps of
it is how many runs returned their report (``COUNTED``), counted by one tap that goes in
through the world's ``Runtime`` and alters nothing; a floor holds it for every seed, the
record for the fixed one, and a test of the default suite pins when production runs it (once
a process, in its eighth second, never again for a reconnection). What a run REPORTS nobody
reads: its findings are log lines, and logging is off.
    What it was SEEN TO CHANGE in the walks of the fixed seed is one thing, and it is said
here because it is theirs to say: against a broker that HOLDS ITS ACKNOWLEDGEMENTS BACK (the
dispositions ack-held and quiet), the reconciliation's listing of the open orders is an
acknowledgement. Asked for the open orders, the simulated gateway lists every transmitted
working order, the one whose acknowledgement it holds back among them, as Submitted
(``sync.open-orders``, a row of ``UNVERIFIED.md``: from the documentation, and measured by
nobody), and once a process has run its reconciliation there is no order left that the
broker has not acknowledged. So in those worlds a walk exercises the unacknowledged order
only in the first eight seconds of a process (the exploration, three symbols deep, has it
everywhere): with the reconciliation on, FN-B answers 6 times in the fixed seed where it
answered 12, and the four walks that draw other symbols than they did with it off are walks
of four such worlds; in the other seventy-six the same symbols are drawn and every finding
answers as often as it did. A test of the default suite pins it.

HOW A WALK IS DRAWN. The state machine is the catalogue's: a symbol says whether it applies
where the world has got to, and what it does. What is left to draw is one decision a step:
which of the symbols that apply. It is drawn in two numbers (whose turn it is: a caller's,
the broker's, time's, the link's, the process's, by ``WEIGHTS``; and which of that group's
symbols), each the first eight bytes of the SHA-256 of ``seed/scenario/lap/step/what``
(``number``). A seed's eighty walks go through the families in the seed's order, lap after
lap, so every family is walked two or three times by every seed (``plan``).
    NOT BY HYPOTHESIS, and that is a deviation from the letter of the design, which calls
this tier "a Hypothesis state machine". Drawn by Hypothesis, the sequences of a seed are the
sequences of one VERSION of Hypothesis, and the record of the fixed seed would have to be
taken again with every upgrade of a library the code under test does not use; drawn as they
are here they depend on the catalogue and on the code under test, on nothing else, and on no
``PYTHONHASHSEED``. What Hypothesis would have brought besides is shrinking: a walk in which
something stands is made short here by replaying it with symbols taken away (``minimized``).

OPT-IN, AND HOW IT IS KEPT OUT OF THE DEFAULT SUITE. The walks run in the nightly tier and
nowhere else: ``MMR_EXEC_MODEL_TIER=3``, the variable every file of the model reads its tier
from. Every test that walks carries the marker ``soak``, and where the tier is not 3 those
tests are DESELECTED when they are collected: pytest reports them as deselected, and (in a
line of its own after the collection) says how many and which variable runs them. No test
body looks at the environment and no test is skipped. The whole mechanism is in this file:

    the marker      registered with the pytest session that imports this module, where the
                    module is imported (``pytest.mark``'s own configuration object), so that
                    it is known before the first test is decorated with it
    the hook        this module names itself in ``pytest_plugins``, which pytest reads from a
                    test module as it collects it: the module is then a plugin, and its
                    ``pytest_collection_modifyitems`` takes ITS OWN tests that carry the
                    marker out of what was collected and hands them to pytest as deselected
    held by         a test of the default suite, which collects this file in three more
                    processes (no tier named, the default suite's, the soak's) and compares
                    what each selects; and one that reads this file's text, and finds no
                    test without the marker that can reach a function that starts a walk
                    (so that a test ADDED without it does not run in the default suite as
                    one more test among its hundred)

    A seed that is not the fixed one is NAMED, never drawn: ``MMR_EXEC_MODEL_SOAK_SEEDS=7,8``
(with the tier at 3; named without it, the file refuses to be imported, because nothing would
walk them). The design's "fresh seeds" are these: a test may read no clock and draw nothing
unseeded, so whoever runs the tier names them (the nightly job: the date). A seed that a
triage wants walked every night from then on is KEPT in this file (``KEPT``; none is yet).
``MMR_EXEC_MODEL_SHARD=i/n`` shares the walks of the fixed seed, and the seeds that are kept
or named, out between n processes: the file's other tests run in every one of them (as in
the other files of the model), and a process with no such seed of its own has no test of one.

WHAT A WALK IS HELD TO.
    THE FIXED SEED (``FIXED``: 1, named before anything was run) is green and is its
RECORD (``RECORD``, at the foot): per walk the scenario and the lap, a digest of the symbols
that were drawn, a SHA-256 over everything the caller, the judge and the broker saw at every
step, the judgments, what ``COUNTED`` counts, what every finding answered for, and its TRAIL
(below). One test a walk. A finding answers for no more than is on record for it IN THAT
WALK: one verdict more stands and fails it (a test of the tier holds that the walks ARE
judged so, by taking one against a record with one verdict fewer: on the unmodified code
nothing else would tell). Taking the record again is a reviewed act (RECORDING, at the
foot).
    A NAMED SEED (and one that is kept) has no record. Every verdict is put to every finding
of the register, a finding answers for whatever has its exact shape, and what stands fails
the seed. So a named seed cannot see one more verdict of a shape that is already pinned; what
it can see is a verdict of NO finding's shape, a verdict two findings answer for, a fault of
the harness, and a floor it did not reach.
    THE FLOORS (``FLOORS``) are asserted of every seed: a seed's walks have to have had so
many fills, drops of the socket, reconnections by production's own loop, restarts of the
process, answers the broker was late with, conversions to market, broker events during an
outage, runs of the start-up reconciliation, and caller actions made with the link UP. A
walk that quietly stopped exercising what this tier is for is a number that fell. A seed is
told the floors it did not reach FIRST, and whatever else stands in it: they are computed
before anything is failed (``Soaked.told``; of the fixed seed, in the test of its walks as
they are walked, ``the_fixed_seed_as_walked``). A named seed has always had walks standing
on the unmodified code, so a floor that is only asserted of a seed in which nothing stands
is asserted of none. The floors are of THE WALKS THAT COULD BE TAKEN: a walk the harness
could not take (below) has exercised nothing that can be counted, it does not end the
telling, and the seed is told of it after its floors: a named seed walk by walk, the fixed
seed by number in the test of its floors and in full in the test of that walk.

WHERE A WALK PARTED FROM ITS RECORD (``Trail``). A walk can be its record in everything but
the digest: the same symbols, judgments, counts and findings, and one line somewhere that is
not the record's. So every walk leaves a trail: a mark after what is given, after every
symbol and at the end, each the first six digits of one running SHA-256 over the very lines
the digest is of. The record holds the trail of every walk of the fixed seed, and a walk that
is not its record is told the first mark that differs, as a place: "at symbol 13
(long-wait)". Which LINES differ there is what the ``transcript`` command prints, symbol by
symbol under its mark: every line the judge wrote and every message the broker's socket
carried. Run on two trees, a ``diff`` of it names them.

A WALK IN WHICH SOMETHING STANDS IS PRINTED AS THE BODY OF A PINNED TEST. It is made short
first (``minimized``: everything after the symbol the verdict first stands at goes, then one
symbol at a time for as long as a verdict of that rule and clause still stands), and what is
printed is a test function, whole: the scenario by name, the symbols one a line, and the
assertion that nothing stands, with what does stand and what of the broker's unmeasured
behaviour the sequence rests on in its docstring (``pinned_test``). Pasted into this file it
runs, and fails, until whoever triages it has fixed the code or pinned the finding. (One
process makes six walks short and prints the rest as they were walked: making one short is
up to 120 more worlds, and a defect can fail thirty walks.)
    A FAULT OF THE HARNESS (a verdict two findings answer for, a world that did not end
clean) is printed the same way: a test function, whole, of THE SEQUENCE THAT RAISES IT
(``a_fault_as_a_pinned_test``). That is the symbols that had been performed AND the one that
was being performed when the harness gave up: without the last they replay clean and name
nothing. Pasted, it raises what the walk raised, for as long as the fault is there. That
is so of a walk of the fixed seed as of one of a named seed: the test of a walk does not
fail with a bare traceback out of the walk (``a_walk_held_to_its_record``, ``Soaked.told``),
and a walk that could not be taken is taken once, whoever asks for it again
(``once_a_process``). On the unmodified code no walk of the fixed seed is one, so a test of
the tier runs the fixed seed's two tests AS THEY ARE under a register in which two findings
answer for one verdict, and holds what each then fails with.
    THE PRINTING DOES NOT FAIL THE TELLING. Making a walk short replays OTHER sequences than
the one that was walked, and under a defect some of those are sequences the harness cannot
take (with production's shutdown made to raise where the link is down, every candidate
that has lost its reconnection). Such a candidate is passed over, as one in which a symbol
no longer applies is; what is printed says how many were, and the first is printed after
the walk, as the sequence that raises its fault. Where the shortening cannot be done at
all, it is given up: the walk is printed as it was walked, and says why
(``as_a_pinned_test``, which does not raise). One candidate used to be all a seed was told.

WHAT THE SOAK FOUND on the unmodified code (2026-12-12, the fixed seed: sixty-five of its
eighty walks were clean on the exploration's register, and what stood in the other fifteen
is all of this). Each is on record in this file as the exploration's are in ``explored.py``:
an exact predicate on the structured record, its positive (a short sequence through the real
stack that shows it, pinned to the verdict), its near-misses, and a strict xfail that names
the finding.

    FN-AK   CLOSED IN PART (BUG-69, commit d6be2b3f, the owner's decision 17a). It was NEW
            here: a process that STARTS while the broker leaves the positions or the
            open-orders request unanswered came up with its connect handler dead: the
            handler raised ``TimeoutError`` after the thirty seconds a start-up read is
            given, as a task nobody awaits, and the rest of the start-up sync never ran for
            that connection. Nothing retried it until the socket next dropped. Production
            now says so once and forces its reconnect path, which runs the setup again;
            until one completes every opening is refused. The two sequences that showed it
            are green tests of the default suite (``CLOSED``). WHAT IS NOT CLOSED, and is
            WORSE than it was: an exit asked while that first setup is owed. The decision
            says exits are served; two are refused for good that were placed before the
            unit (WHAT THE UNIT THAT CLOSED FN-AK MADE WORSE FOR AN EXIT, below).
    FN-I    further: the link is down AND the broker has traded meanwhile. Then the
            execution is undelivered and the position unreported because nobody is
            connected, and the exit is journaled REJECTED all the same. (Two deep, the link
            is down with nothing else in doubt.)
    FN-T    further: inside the replay window a request that CROSSES the position has its
            reducing half placed and its opening half refused.
    FN-A    six further shapes, all the one reading (the request is read against the
            position that was REPORTED): the caller's working exits are asked back for room
            that was there; an entry asked with legs that only reduces the true position
            goes out with legs for what opens against the reported one, and they wake on a
            position their entry never opened; a reduction of shares that ARE held goes out
            as an opening, beside the working exits and not in their place; beside another
            owner's orders the cut is taken from the reported position; a sound exit stands
            outside the envelope once an order that was sized on the report has TRADED the
            shares it was entitled to; and a position report that lands WHILE the call runs
            is behind as well (the broker's position service trails every fill by its own
            half second), so the room is taken from that one.
    FN-AB   further: the same displacement of a working exit, where it is the execution
            report that has not arrived.
    FN-H    further: the flip whose reducing half another owner cut short still crosses
            the position, by less than its legs are for.
    FN-L    CLOSED with FN-L itself (BUG-55, commit cf00564f). It was further: a direct
            flip AS REPORTED lost the record of what it cancelled.

    WHAT NAMED SEEDS LEFT STANDING is not pinned here: nobody has triaged it, and a walk of
another seed is nobody's record. Seven seeds (2 to 8), walked with the reconciliation
running, left four to ten of their eighty walks standing apiece (forty-two in all), reached
every floor and raised no fault of the harness. So a nightly job that names a seed is red on
the unmodified code until an owner has triaged what its seeds show (the design's C15). What
was looked at of them, before the reconciliation was turned on, is in the report of the
component that built this file: for the most part compounds of findings that are pinned
(FN-A where the broker holds its position reports back, FN-W where it leaves a read
unanswered, each beside another finding's orders); further shapes of FN-D, FN-H and FN-M; and
three things that are about the MODEL and not the code (a request asked again through an
approval whose proposal has ended; two undelivered fills that cancel out in the position and
not in the orders; an order the broker rejects while nobody is connected). With it on they
were walked and counted again, and not looked at again.

WHAT IS IN THE DEFAULT SUITE, where NO WALK IS TAKEN: nothing that is drawn is put through a
world there, and every sequence a test of it replays is given, symbol for symbol, in the
text of the test. (What a chooser draws is looked at there, as arithmetic, on symbols that
are given and with no world: that is all. A drawn sequence depends on the seed, on the
alphabets of the catalogue and on where every symbol applies, and would gate the suite on
all three.) A test holds this by the text of this file: every test that can reach a function
that starts a walk carries the marker, and none without it hands a drawn chooser to a world.
What is there: the mechanism; the arithmetic of a walk (the numbers, the plan, the weights);
what is walked, read off the catalogue; the record, read without running anything (it is of
the fixed seed's plan, it meets the floors, nothing stands in it); the register and every
positive, near-miss and strict xfail of what the soak found; a sequence replayed is the walk
it was; when production runs its reconciliation; the trail, and what a walk that parted from
its record is told; the printing of a walk in which something stands and of a fault of the
harness, on real sequences; what a seed that fails is told, on walks that are given; and
that it is told ALL of it whatever the shortening of a walk meets (a candidate the harness
cannot take, on letters and on real sequences; no sequence that can be replayed at all).
The fixed seed's own two tests fail with what two functions return, and those are held
there as well, since on the unmodified code no walk of the fixed seed fails: what the test
of a walk is told (on a sequence that is given, a verdict two findings answer for among
its faults), and what the test of the floors is told (on the lines of the record).

DETERMINISM. Nothing drawn that is not a SHA-256 of what names it, no set or dict iterated
in an order a hash decides, every file a world's own, no sleep, and no clock but the one
the model itself keeps real, the DATE: no walk begins in the last half minute of a day
(``WALK_MARGIN``), as no world boots in its last five seconds. The record is held in two
more processes under two other values of ``PYTHONHASHSEED`` (a test of the tier), and a walk
taken twice in one process, or replayed by name from the symbols it drew, is the same walk,
to the trail (a test of the tier on walks that are drawn, and one of the default suite on a
sequence that is given).

PACING. Every other world has ib_async's request throttle off (``Client.MaxRequests = 0``):
under a clock that only jumps, a throttle that engages re-arms itself for the instant it runs
at and spins. The family that is walked with it ON runs under the loop's guard against
exactly that (``Livelock``). One caller at a time stays below what the throttle allows
(fourteen requests at a boot and three to five a caller action, a little over thirty in the
busiest second; the throttle allows forty-five), so in a walk it counts and does nothing,
and what the family shows is that leaving it on changes nothing: the same sequence is the
same digest with it on and off. Where it does engage, the walk ENDS there, by name
(``Walked.ended``): what was judged until then stands as judged, and is no failure. A test
of the default suite makes it engage, to show both.

WHAT IT COSTS (as it was timed on 2026-12-12, on a shared sixteen-core machine at load
averages of 10 to 60, with the reconciliation running: every figure moves with the load). A
walk is 1 to 2.5 s, and the fixed seed some 110 s of CPU: taken in four processes, its
eighty walks were half a minute. This file with the tier on, in one process: three to five
and a half minutes in the runs that were timed. Its default suite: twenty-five seconds to
a minute and a half. In four shards, one at a time: two minutes each. A shard is not a
quarter of the file: every shard runs the file's other tests as well. A named seed is its
walks again, and what it takes to make short the walks in which something stands (seed 9,
with three: two and three quarter minutes). A RED fixed seed costs about what a green one
does: a walk whose every standing verdict has a pinned finding's shape is not made short,
and of the others one process makes six short (production with its reconnect loop taken
out: sixty-six walks failing, the eighty and their floors in a minute and three quarters;
with trades frozen by a reconnect believed: twenty-nine failing, three minutes). Where a
defect leaves sequences the harness cannot take, the shortening pays a world for every
candidate it passes over: with production's shutdown made to raise where the link is down
(forty-one walks that could not be taken, twenty-four in which something stands), the
eighty and their floors were seven minutes at a load of forty to fifty. The design gives
the tier five to ten minutes.

WHAT IT DOES NOT DO. One request at a time, graceful restarts only, the date real: the
model's limits are the soak's. A walk never changes its world on the way (the environment,
the broker's disposition): those multiply scenarios, and a walk is taken in one. A seed
answers for nothing it did not walk: eighty walks of 111 scenarios. The alphabets are the
families', and what the soak adds: a symbol the catalogue has in no family is in no walk, and
a broker event of a family's own (an acknowledgement, a rejection, a status with no
quantities) is in a walk only where its scenario has it. What the start-up reconciliation
REPORTS is read by nobody, and a run of it that raised would be a number that fell and no
verdict: the specification has no rule about it. Fresh seeds exist only where somebody
names them: with none named, the tier walks the fixed seed and no other. And a seed
SAMPLES: what its walks do not happen to draw it sees as a digest that moved, if at all,
and never as a rule. (Two such sequences, each of which a seeded defect pointed at, are
tests of the default suite now, given symbol for symbol: a restart on slow ZMQ servers,
thirty seconds, and then an open; and a drop where the broker leaves a start-up read
unanswered, and two minutes, in which production's reconnect loop tries its handler again
and again. No walk of the fixed seed reconnects in such a world.)
    Two limits of what the floors and a named seed can tell, as a review measured them.
The floor under conversions counts conversions ASKED: the fixed seed asks fifteen and three
place their replacement, all three against a broker that confirms the cancel at once. A
conversion that replaces after a LATE confirmation is in no walk of it, so the SDK's own
wait for that confirmation is held in this file by one given sequence of the default
suite, and by a count there (one replacement, two orders), never by a rule in a walk. And
a named seed is held to no ceiling: a regression whose verdicts have the shape of a pinned
finding passes it (the fixed seed's ceilings catch it), and all a named seed shows of one
is that finding answering oftener, which is why its test prints the fixed seed's totals,
as they are on record, beside its own.

Run as a script, see RECORDING at the foot.
"""
from __future__ import annotations

import ast
import dataclasses
import hashlib
import json
import os
import re
import subprocess
import sys
import textwrap
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from functools import lru_cache, wraps
from pathlib import Path
from typing import Callable, Mapping, NamedTuple, Optional, Sequence

if __name__ == '__main__':                      # run alone: what tests/conftest.py does for the suite
    sys.path[:0] = [str(Path(__file__).resolve().parent), str(Path(__file__).resolve().parents[1])]

import pytest
from ib_async.client import Client

from execution_model import catalogue, explored, findings, observe
from execution_model.catalogue import EVENTS, SCENARIOS, Scenario, Scene, named
from execution_model.explore import EPILOGUE, GENEROUS, SEPARATOR
from execution_model.findings import (
    Finding, Shape, breaks_the_envelope_alone, cover, left, more, of_the_request, outside, put_outside_by,
    same, sender, shares,
)
from execution_model.gateway import BEHAVIOURS, DISPOSITIONS, X, Y
from execution_model.observe import S
from execution_model.runtime import REPLACED, SENTRY, Replaced, Runtime, wait_out_midnight
from execution_model.vloop import Livelock, VirtualLoop
from execution_model.world import World
from trader.common import ib_compat      # (after the model: it says where ``trader`` may log)
from trader.common.orders_first import MORE_FOR_THE_FIRST, OrdersFirst
from trader.trading.trading_runtime import Trader

REPOSITORY = Path(__file__).resolve().parents[1]

FIXED = 1                           # the fixed seed
WALKS, STEPS = 80, 30               # "80 x 30": the walks of one seed, and the symbols of one walk
TABLE = 'duckdb'                    # every walk is on production's own event table, whatever the tier


# ---------------------------------------------------------------------------
# OPT-IN: the tier, the marker, and the hook that deselects
# ---------------------------------------------------------------------------

TIER_NAMED, SEEDS_NAMED, MARKER = 'MMR_EXEC_MODEL_TIER', 'MMR_EXEC_MODEL_SOAK_SEEDS', 'soak'
TIER = catalogue.tier()
SOAKING = TIER >= 3                 # the nightly tier: the walks run


def seeds(asked: str) -> tuple:
    """The seeds a run names, in the order it names them: whole numbers, with commas or spaces
    between. Anything else is refused: a mistyped seed must not quietly walk nothing."""
    parts = asked.replace(',', ' ').split()
    if not all(part.isdigit() for part in parts) or len(set(map(int, parts))) != len(parts):
        raise ValueError(f'{SEEDS_NAMED} is whole numbers, each once, with commas or spaces between: not {asked!r}')
    return tuple(int(part) for part in parts)


SEEDS = seeds(os.environ.get(SEEDS_NAMED, ''))
if SEEDS and not SOAKING:
    raise ValueError(f'{SEEDS_NAMED} names seeds, and the soak is not on ({TIER_NAMED}=3): nothing would walk them')

# Seeds a triage KEPT. The design: a failure "is triaged by an owner and becomes a pinned sequence or a
# seed". A seed that is kept here is walked with every soak, and judged as one that is named is. None is
# kept yet: what the fixed seed showed is pinned as sequences (``SHOWN``), and what seeds 2 to 8 showed is
# in the report of the component that built this file, triaged by nobody.
KEPT: tuple = ()

# This module is a pytest plugin of its own: pytest reads ``pytest_plugins`` from a test module
# when it collects it, and registers what it names. So the two hooks below are called.
pytest_plugins = (__name__,)

# The marker is registered with the session that is importing this module, before the first
# test is decorated with it: ``pytest.mark`` holds that session's configuration. (Imported
# with no session, as a script, there is none, and nothing to register it with.)
_SESSION = getattr(pytest.mark, '_config', None)
if _SESSION is not None:
    _SESSION.addinivalue_line('markers', f'{MARKER}: a walk of the soak of the execution model (the nightly tier): '
                                         f'deselected unless {TIER_NAMED}=3')
walks = getattr(pytest.mark, MARKER)             # what a test that walks is decorated with

_DESELECTED: list = []                           # the node ids this module took out of the last collection


def pytest_collection_modifyitems(config, items) -> None:
    """Where the tier is not the soak's, take this module's tests that carry the marker out of
    what was collected, and hand them to pytest as DESELECTED. Nobody else's tests are
    touched, and nothing is decided in a test body."""
    del _DESELECTED[:]
    if SOAKING:
        return
    mine = sys.modules[__name__]
    out = [item for item in items if getattr(item, 'module', None) is mine and item.get_closest_marker(MARKER)]
    if out:
        gone = {id(item) for item in out}
        _DESELECTED.extend(item.nodeid for item in out)
        config.hook.pytest_deselected(items=out)
        items[:] = [item for item in items if id(item) not in gone]


def pytest_report_collectionfinish(config, items):
    """One line after the collection, so that what was deselected is said and not only counted."""
    if not _DESELECTED:
        return None
    return (f'{Path(__file__).name}: {len(_DESELECTED)} tests of the soak deselected (marker `{MARKER}`); '
            f'{TIER_NAMED}=3 runs them')


# As in the other files of the model: a stalled thread is named by the harness after 120 REAL
# seconds, never by a pytest timeout. A walk is a second or two; a named seed is eighty of
# them in one test, and minutes more where walks of it have to be made short.
pytestmark = pytest.mark.timeout(3600 if SOAKING else 300)


@pytest.fixture(autouse=True)
def _no_world_outlives_its_test():
    """One World at a time: whatever a failed test left open is closed here, and said."""
    yield
    leaked = World.abandon()
    assert leaked is None, 'the test left a World open (it has been closed)'
    assert Runtime.current is None and not SENTRY.armed


# ---------------------------------------------------------------------------
# WHAT IS WALKED
# ---------------------------------------------------------------------------

LINK = ('drop', 'while-disconnected', 'gateway-restart')    # the classes of event that take the link away
TRADES = ('fill', 'partial')                                 # ... and of what the market does, connected or not
PACED = 'link-and-process'                                   # the ONE family that is walked with pacing on


def group(name: str) -> str:
    """Whose doing a symbol is, as a walk weighs it: a caller's, the broker's, time's, the
    link's or the process's. Read off the catalogue's own party and class."""
    symbol = named(name)
    if symbol.party == 'caller':
        return 'caller'
    if symbol.cls in LINK:
        return 'link'
    if symbol.cls == 'restart':
        return 'process'
    return 'time' if symbol.cls == 'time' else 'broker'


# How often each group has its turn, of 24. Where a group has no symbol that applies, the others share its turns.
WEIGHTS = (('caller', 12), ('broker', 6), ('time', 3), ('link', 2), ('process', 1))

# What the soak adds to every alphabet: what this tier is for. The link, the process and time
# (every symbol of those groups the catalogue has), and the market trading.
ADDED = tuple(name for name, symbol in EVENTS.items() if group(name) != 'broker' or symbol.cls in TRADES)


def soak_name(scenario: Scenario) -> str:
    """A scenario of the soak by name: its family, world, start and broker (and its boot
    interleaving). It has no depth to name: a walk is ``STEPS`` symbols, in every one."""
    boot = f'/zmq-{scenario.zmq_start:g}s' if scenario.zmq_start else ''
    return f'{scenario.family.name}/{scenario.environment.name}/{scenario.start.name}/{scenario.disposition.name}{boot}'


# THE ONE WORLD THAT IS NOT WALKED AS THE CATALOGUE BUILDS IT. The turnover cap is a bound on
# what a whole DAY of opens may be worth, and the catalogue sets it where the sequences it
# explores cannot reach it (5,000.00: "three opens of the catalogue are worth 4,500.00 at
# most"), because the specification has no word for it: it is no opening policy of its table,
# and the world states nothing. What the cap brings is the risk gate's reading of the day's
# audit trail before every open. A walk of thirty symbols does reach 5,000.00, the gate then
# refuses an open as it should, and the specification, which was told nothing, calls that a
# gate that refuses everything (I12): a verdict against the model's own premise and not
# against the code. (Seen in walks of seeds 6 and 8.) So a walk sets the cap where THIRTY
# symbols cannot reach it, as the catalogue sets it where three cannot: the gate reads the
# audit trail all the same, and an open the trail cannot value still refuses every later one
# (FN-M), whatever the cap is.
CAPPED, OUT_OF_REACH = 'max_daily_open_notional', 1_000_000.0


def for_a_walk(environment):
    """The world of a scenario as a walk is taken in it: the catalogue's own, but for a turnover
    cap, which is set out of a walk's reach (see above)."""
    boot = dict(environment.boot)
    if CAPPED not in boot.get('risk_limits', {}):
        return environment
    boot['risk_limits'] = {**boot['risk_limits'], CAPPED: OUT_OF_REACH}
    return dataclasses.replace(environment, boot=tuple(sorted(boot.items())),
                               how=f'{CAPPED}: {OUT_OF_REACH:g} in the risk_limits of the world\'s trader.yaml')


def _soaked() -> dict:
    """Every scenario the catalogue explores in the default suite or before a push, ``STEPS``
    deep: the same family, world (``for_a_walk``), start, broker and boot interleaving. One
    that the catalogue explores at two depths is one scenario here. (The nightly run's own
    scenarios are those of tier 2, one symbol deeper: they add none.)"""
    found: dict = {}
    for scenario in catalogue.scenarios(2):
        walked_ = dataclasses.replace(scenario, depth=STEPS, tier=3, environment=for_a_walk(scenario.environment))
        if found.setdefault(soak_name(walked_), walked_) != walked_:
            raise ValueError(f'{soak_name(walked_)}: the catalogue explores it with two alphabets')
    return found


SOAKED = _soaked()                  # name -> the scenario, STEPS deep: in the catalogue's own order
FAMILIES = tuple(dict.fromkeys(scenario.family.name for scenario in SOAKED.values()))


def alphabet(scenario: Scenario) -> tuple:
    """The symbols a walk of a scenario is drawn from: the scenario's own, and what the soak adds."""
    return scenario.alphabet + tuple(name for name in ADDED if name not in scenario.alphabet)


def paced(scenario: Scenario) -> bool:
    return scenario.family.name == PACED


# ---------------------------------------------------------------------------
# WHAT IS DRAWN
# ---------------------------------------------------------------------------

def number(*parts) -> int:
    """A number that depends on ``parts`` and on nothing else: the first eight bytes of the
    SHA-256 of their text, with '/' between. Every draw of the soak is one of these."""
    return int.from_bytes(hashlib.sha256('/'.join(str(part) for part in parts).encode()).digest()[:8], 'big')


@lru_cache(maxsize=None)
def plan(seed: int, count: int = WALKS) -> tuple:
    """The walks of a seed: ((scenario name, lap), ...). Family by family, so that every family
    is walked by every seed: a lap goes through the families in the seed's order of them, and
    the n-th lap takes the n-th scenario of each family in the seed's order of those."""
    families = sorted(FAMILIES, key=lambda family: number(seed, 'family', family))
    of_family = {family: sorted((name for name, scenario in SOAKED.items() if scenario.family.name == family),
                                key=lambda name: number(seed, 'scenario', name)) for family in families}
    found = []
    for index in range(count):
        lap, turn = divmod(index, len(families))
        scenarios = of_family[families[turn]]
        found.append((scenarios[lap % len(scenarios)], lap))
    return tuple(found)


def drawn(seed: int, scenario: str, lap: int) -> Callable[[int, Sequence[str]], str]:
    """The chooser of one walk of a seed: (step, the symbols that apply) -> the one that is next.
    Two numbers a step: whose turn it is (``WEIGHTS``, among the groups that have a symbol
    that applies), and which of that group's symbols, in the alphabet's own order."""
    def choose(step: int, applying: Sequence[str]) -> str:
        groups: dict = {}
        for name in applying:
            groups.setdefault(group(name), []).append(name)
        turns = [(each, weight) for each, weight in WEIGHTS if each in groups]
        at = number(seed, scenario, lap, step, 'whose') % sum(weight for _each, weight in turns)
        for each, weight in turns:
            if at < weight:
                break
            at -= weight
        members = groups[each]
        return members[number(seed, scenario, lap, step, 'which') % len(members)]
    return choose


# ---------------------------------------------------------------------------
# A WALK
# ---------------------------------------------------------------------------

class SoakError(Exception):
    """A walk could not be taken as it is defined. A fault in the harness, never a verdict.
    Where it was: ``scenario``; ``names``, the symbols that had been performed, whole; and
    ``performing``, the symbol that was being performed when the harness gave up ('' where
    none was: the world was being made, what is given was being run, the second that ends
    a walk was passing, or the world was being closed). The sequence that RAISES it is the
    two together (``faulting``): the symbols before the fault alone replay clean.
    (``findings.Ambiguous``, raised out of a walk, carries the same three.)"""
    scenario: str = ''
    names: tuple = ()
    performing: str = ''


class NotASequence(SoakError):
    """A symbol of a sequence that was to be replayed does not apply when its turn comes:
    ``performing`` is that symbol."""


def faulting(error: BaseException) -> tuple:
    """(the scenario, the sequence that raises it) of a fault a walk was raised with: the symbols
    that had been performed and, after them, the one that was being performed, if one was."""
    performing = getattr(error, 'performing', '')
    return getattr(error, 'scenario', ''), tuple(getattr(error, 'names', ())) + ((performing,) if performing else ())


def _whereabouts(names: Sequence[str], performing: str) -> str:
    """Where in a sequence a fault was raised, for the message it is raised with."""
    after = f'after {SEPARATOR.join(names)}' if names else 'at the start'
    return f'{performing} ({after})' if performing else after


# REAL seconds before a change of date, local or UTC, in which no walk begins. The date is the one
# thing the model keeps real (the tracker's provisional identity of an order has it, and the risk
# gate's day starts at local midnight), and what a world saw across a change of it is void. A
# world waits out the last five seconds of a day before it boots: enough for three symbols. A
# walk is thirty, a second or two of real time and several on a loaded machine, and the nightly
# run is the one most likely to be running at midnight.
WALK_MARGIN = 30.0

# THE START-UP RECONCILIATION RUNS in every world of this file. Production starts it once a
# process, eight seconds after the first connect handler of that process has done its work:
# report-only, but it asks the broker for every open order and every execution, on the
# connection the order paths use, under the request key their own reads of the open orders
# share. Tiers 1 and 2 leave it out (``World(reconcile=False)``: nothing three symbols deep
# lasts eight seconds); the design has it run in the boot test and HERE. ``run`` builds every
# world with it on: a walk's, and a replay's in the default suite. What a walk keeps of it is
# how many runs RETURNED their report (``COUNTED``: 'reconciliations'), through one tap of this
# file's own, installed with the world's ``Runtime`` as the model's taps are, which records and
# alters nothing. (The model's own boot test taps the same method the same way.) What a run
# REPORTS is read by nobody: its findings are log lines, and logging is off.
RECONCILES_AFTER = 8.0              # virtual seconds after a process's first connect (production's literal)
RECONCILIATION = Replaced('trader.trading.trading_runtime.Trader', 'reconcile_with_broker',
                          'a pass-through that counts the runs of the start-up reconciliation that returned',
                          'tap', 'Nothing.')

INSTRUMENT = {X.conid: X.symbol, Y.conid: Y.symbol}
LATE_BY_EVENT = ('ack', 'cancelled', 'cancel-refused', 'positions')     # classes: an answer the broker HELD, delivered
COUNTED = ('orders', 'fills', 'drops', 'reconnects', 'restarts', 'late answers', 'to-markets', 'outage events',
           'outage calls', 'reconciliations', 'replacements', 'connected calls')
MARK = 6                            # the hexadecimal digits of one mark of a walk's trail (``Trail``)


def stated(verdict, step) -> str:
    """A verdict in one line, as it is pinned: its rule and clause, the instrument, every number
    the rule computed that is not zero, of exceptions that were swallowed how many, how many
    orders it names, and (of a caller action) what the caller was told in structured fields."""
    parts = [f'{verdict.rule}/{verdict.clause}'] + ([INSTRUMENT[verdict.conid]] if verdict.conid else [])
    parts += [f'{name}={value:g}' for name, value in sorted(verdict.numbers.items()) if value]
    if (verdict.rule, verdict.clause) == ('I11', 'swallowed'):
        parts.append(f'exceptions={len(step.evidence.swallowed)}')
    if verdict.orders:
        parts.append(f'orders={len(verdict.orders)}')
    if step.report is not None:
        parts += ['|', 'ok' if step.report.ok else 'failed'] + ['not-submitted'] * step.report.not_submitted
        parts.append(step.report.status or 'no-row')
    return ' '.join(parts)


@dataclasses.dataclass(frozen=True)
class Walked:
    """One walk, as it ended."""
    scenario: str                   # the scenario of the soak it was taken in, by name
    names: tuple                    # the symbols that were performed, in order
    digest: str                     # of its world: the judge's transcript and the broker's
    judged: int                     # the judgments of its world
    counts: tuple                   # ((what, how many), ...): ``COUNTED``, in that order
    answered: tuple                 # ((finding, verdicts it answered for), ...)
    stands: tuple                   # ((place, 'rule/clause', the verdict as it is pinned, shaped), ...) of every
    #                                 verdict nothing answers for. place: the symbol it stood after, from 0 (-1: what
    #                                 is given; the number of symbols: the second that ends the walk). shaped: the
    #                                 finding whose shape it has, one more than it has on record here; '' for none
    ended: str = ''                 # '': it ran to its end. 'throttle': the request throttle engaged (PACING)
    told: str = ''                  # every step of its world for a person, if anything stands
    rests_on: tuple = ()            # if anything stands: the unmeasured broker behaviours its world exercised
    trail: tuple = ()               # its marks (``Trail``): after what is given, after every symbol, at the end

    def count(self, what: str) -> int:
        return dict(self.counts)[what]

    def kinds(self) -> tuple:
        return tuple(kind for _place, kind, _pin, _shaped in self.stands)

    def where(self, place: int) -> str:
        """A place of ``stands`` (or of the trail: its n-th mark is the place n - 1), for a person."""
        if place < 0:
            return 'in what is given'
        if place >= len(self.names):
            return 'after its last symbol (the throttle ended it)' if self.ended else 'in the second that ends it'
        return f'at symbol {place + 1} ({self.names[place]})'


class Trail:
    """THE TRAIL of a walk: where its world has got to, marked after what is given, after every
    symbol, and at the end. A mark is the first ``MARK`` digits of ONE running SHA-256 over
    every line the judge has written of its steps (``Step.lines``) and every message the
    broker's socket has carried in either direction (``SimGateway.transcript_lines``), up to
    there: the very lines the walk's digest is of. So two walks of the same symbols whose
    digests differ have a first mark that differs, and it names the symbol at which the two
    worlds parted (a mark is twenty-four bits: once in sixteen million walks it names the
    symbol after). ``kept``: a list that is handed, mark by mark, (where, the mark, the
    judge's lines since the last, the broker's lines since the last): what the ``transcript``
    command prints, and what a diff between two trees names the lines of."""

    def __init__(self, judge, gateway, kept: Optional[list] = None):
        self.judge, self.gateway, self.kept = judge, gateway, kept
        self.marks: list = []
        self._running, self._judged, self._carried = hashlib.sha256(), 0, 0

    def mark(self, where: str) -> None:
        judged = [line for step in self.judge.steps[self._judged:] for line in step.lines()]
        carried = self.gateway.transcript_lines(self._carried)
        self._judged, self._carried = len(self.judge.steps), self._carried + len(carried)
        self._running.update('\n'.join(judged + carried + ['']).encode())
        self.marks.append(self._running.copy().hexdigest()[:MARK])
        if self.kept is not None:
            self.kept.append((where, self.marks[-1], judged, carried))


def digest_of_lines(kept: Sequence) -> str:
    """The digest of a walk, from the lines its trail was handed: what ``Judge.digest`` makes of
    the same lines. (Held equal to the walk's own digest by a test: what the ``transcript``
    command prints is everything the digest is of, and nothing else.)"""
    judged = [line for _where, _mark, lines, _carried in kept for line in lines]
    carried = [line for _where, _mark, _lines, each in kept for line in each]
    return hashlib.sha256('\n'.join(judged + [hashlib.sha256('\n'.join(carried).encode()).hexdigest()]).encode()
                          ).hexdigest()


def transcribed(title: str, found: Walked, kept: Sequence) -> str:
    """A walk, for a ``diff``: under a heading for what is given, for every symbol and for the
    end (each with its mark of the trail), every line the judge wrote there and every message
    the broker's socket carried. Two walks of the same symbols are the same text above the
    heading of the symbol at which their worlds part."""
    out = [f'== {title}: {found.scenario}; digest {found.digest}']
    for index, (where, mark, judged, carried) in enumerate(kept):
        heading = where if index in (0, len(kept) - 1) else f'symbol {index}: {where}'
        out.append(f'-- {heading} [{mark}]')
        out += [f'  judge  {line}' for line in judged] + [f'  broker {line}' for line in carried]
    return '\n'.join(out)


def _changed(before, after) -> bool:
    """Did anything happen at the broker between two views: a fill, or the end of an order?"""
    then = {order.order_id: (order.filled, order.done) for order in before.orders}
    return any(then.get(order.order_id) != (order.filled, order.done) for order in after.orders)


def _counts(names: Sequence[str], steps: Sequence, scene: Scene, reconciled: int) -> tuple:
    """What a walk exercised of what this tier is for (``COUNTED``):

        orders           order frames on the wire, margin previews left out
        fills            every fill there was at the broker, what is given included
        drops            judgments in which the link went: it was up before, and down after
        reconnects       ... in which it came back, and no process was started: production's own loop
        restarts         the process was shut down and started again
        late answers     what the broker was LATE with: every acknowledgement, cancel confirmation,
                         execution report and position report it sent 0.3 s (0.5 s) after the
                         fact, and every one it held back and was then made to deliver
        to-markets       conversions ASKED of the SDK
        outage events    broker events with nobody connected that changed its book: a fill, an order's end
        outage calls     caller actions that began with the link down
        reconciliations  runs of production's start-up reconciliation that returned their report
                         (``reconciled``: what the tap counted)
        replacements     conversions that PLACED something: an order frame of theirs reached the broker
        connected calls  caller actions that began with the link up
    """
    gateway = scene.world.gateway
    classes = Counter(named(name).cls for name in names)
    calls = [step for step in steps if step.kind == 'call']
    found = {
        'orders': scene.judge.tally.orders,
        'fills': len(gateway.executions),
        'drops': sum(1 for step in steps if step.before.session_up and not step.after.session_up),
        'reconnects': sum(1 for step in steps
                          if step.kind != 'restart' and not step.before.session_up and step.after.session_up),
        'restarts': sum(1 for step in steps if step.kind == 'restart'),
        'late answers': (gateway.exercised['latency.late'] + gateway.exercised['latency.ack-and-execution']
                         + sum(classes[cls] for cls in LATE_BY_EVENT)),
        'to-markets': classes['to-market'],
        'outage events': sum(1 for step in steps if step.kind == 'event' and not step.before.session_up
                             and _changed(step.before, step.after)),
        'outage calls': sum(1 for step in calls if not step.before.session_up),
        'reconciliations': reconciled,
        'replacements': sum(1 for step in calls if step.action.kind == 'replace'
                            and any(not wire.what_if for wire in step.received)),
        'connected calls': sum(1 for step in calls if step.before.session_up),
    }
    return tuple((what, found[what]) for what in COUNTED)


def _throttled(scene: Scene) -> bool:
    """Has the request throttle of any connection of this world engaged?"""
    return any(client.client.tally.throttleStarts for client in scene.world.runtime.every_client)


def run(scenario: Scenario, choose: Callable[[int, Sequence[str]], str], steps: int = STEPS, *,
        pinned: Sequence = (), ceilings: Optional[Mapping] = None, judged: Optional[list] = None,
        lines: Optional[list] = None) -> Walked:
    """One walk of a scenario of the soak, in a world of its own: what its family says is given,
    then ``steps`` symbols, each the one ``choose(step, the symbols that apply)`` names, each
    judged as every step of the model is, and one judgment more ``EPILOGUE`` seconds after
    the last. The world is the scenario's, with production's start-up reconciliation left to
    run (THE START-UP RECONCILIATION, above). ``pinned``: the register it is judged with.
    ``ceilings``: {finding: the verdicts it may answer for in this walk}; None: as much as it
    matches. ``judged``: a list that is handed every judged step of its world. ``lines``: a
    list that is handed what the walk's trail was made of, mark by mark (``Trail``).

    Whatever the harness raises is raised as a ``SoakError`` that says in which scenario,
    after which symbols and AT which (a verdict two findings answer for: as the
    ``findings.Ambiguous`` it is), and carries all three (``faulting``)."""
    held = {finding.id: GENEROUS for finding in pinned} if ceilings is None else dict(ceilings)
    attribution = findings.Attribution(pinned, held, findings.Tally())
    symbols, names, upto, ended, performing = alphabet(scenario), [], [], '', ''
    reconciled: list = []                               # the virtual instant every reconciliation returned at
    try:
        wait_out_midnight(WALK_MARGIN)
        scene = Scene(scenario.environment, scenario.start, disposition=scenario.disposition, events=TABLE,
                      attribution=attribution, zmq_start=scenario.zmq_start, pacing=paced(scenario), reconcile=True)
        with scene:
            judge, world = scene.judge, scene.world
            if not world.loop.elapsed() < RECONCILES_AFTER:
                # The tap below goes in once the world exists. A world that took this long to be made may
                # have run a reconciliation already, and that one would be on no record.
                raise SoakError(f'the world took {world.loop.elapsed():g} virtual seconds to be made, and a process '
                                f'runs its reconciliation {RECONCILES_AFTER:g}s after it connects: one may have run '
                                f'before it could be counted')
            world.runtime.tap(Trader, RECONCILIATION.name,
                              after=lambda _args, _kwargs, _report: reconciled.append(world.loop.elapsed()))
            trail = Trail(judge, world.gateway, lines)
            for name in scenario.family.given:
                if named(name).run(scene) is None:
                    raise SoakError(f'{name} is given, and does not apply at the start')
            upto.append(len(judge.steps))               # the judgments of what is given, and of the world being made
            trail.mark('what is given')
            for step in range(steps):
                applying = tuple(name for name in symbols if named(name).applies(scene))
                performing = choose(step, applying)     # from here on the fault, if there is one, is AT this symbol
                if performing not in applying:
                    raise NotASequence('it does not apply there')
                try:
                    if named(performing).run(scene) is None:
                        raise SoakError('it was to apply, and did not run')
                except Livelock:
                    if not (paced(scenario) and _throttled(scene)):
                        raise
                    ended, performing = 'throttle', ''  # the throttle engaged, and under this clock it spins: PACING
                    break
                names.append(performing)
                performing = ''
                upto.append(len(judge.steps))
                trail.mark(names[-1])
            if not ended:
                judge.wait(EPILOGUE, f'{EPILOGUE:g}s later')
            trail.mark('the end')
            record = tuple(judge.steps)
            if judged is not None:
                judged.extend(record)

            def place(judgment: int) -> int:
                return next((index - 1 for index, last in enumerate(upto) if judgment <= last), len(names))

            def shaped(verdict, step) -> str:
                finding = judge.attribution.finding_for(verdict, step, record[:step.number])
                return '' if finding is None else finding.id
            stands = tuple((place(step.number), f'{verdict.rule}/{verdict.clause}', stated(verdict, step),
                            shaped(verdict, step)) for step in record for verdict in step.unattributed)
            answered = Counter(finding for step in record for finding, _verdict in step.attributed)
            found = Walked(
                soak_name(scenario), tuple(names), judge.digest(), len(record),
                _counts(names, record, scene, len(reconciled)), tuple(sorted(answered.items())), stands, ended,
                judge.explain() if stands else '',
                tuple(scene.world.gateway.unverified_exercised()) if stands else (), tuple(trail.marks))
            if ended:
                scene.world.close(strict=False)         # the loop is spinning: nothing more can be asked of this world
        return found
    except (SoakError, findings.Ambiguous) as error:
        cause, raised = error, type(error)(f'{soak_name(scenario)}: {_whereabouts(names, performing)}: {error}')
    except Exception as error:      # noqa: BLE001 - whatever the harness raised, it is said of WHICH sequence
        cause, raised = error, SoakError(f'{soak_name(scenario)}: {_whereabouts(names, performing)}: '
                                         f'{type(error).__name__}: {error}')
    finally:
        World.abandon()
    raised.scenario, raised.names, raised.performing = soak_name(scenario), tuple(names), performing
    raise raised from cause


def walk(seed: int, index: int, *, pinned: Sequence = (), ceilings: Optional[Mapping] = None,
         judged: Optional[list] = None, lines: Optional[list] = None) -> Walked:
    """The ``index``-th walk of a seed."""
    scenario, lap = plan(seed, max(WALKS, index + 1))[index]
    return run(SOAKED[scenario], drawn(seed, scenario, lap), pinned=pinned, ceilings=ceilings, judged=judged,
               lines=lines)


def replay(scenario: str, names, *, pinned: Sequence = (), ceilings: Optional[Mapping] = None,
           judged: Optional[list] = None, lines: Optional[list] = None) -> Walked:
    """A sequence of a scenario of the soak, by name: its symbols in a string (with spaces or
    lines between) or in a list. Every one has to apply when its turn comes (``NotASequence``).
    Its world is a walk's own (``run``), the reconciliation included: a sequence replayed is
    the walk it was."""
    names = tuple(names.split()) if isinstance(names, str) else tuple(names)
    return run(SOAKED[scenario], lambda step, _applying: names[step], len(names), pinned=pinned, ceilings=ceilings,
               judged=judged, lines=lines)


# ---------------------------------------------------------------------------
# WHAT THE SOAK FOUND: the register a walk is judged with
#
# ``explored.PINNED`` is what an exploration is judged with. A walk asks more of a predicate
# than a sequence of three symbols: the same mechanisms in books and at moments no such
# sequence has. What the fixed seed left standing on that register is on record here, in the
# same two kinds: FURTHER shapes of findings that are pinned, each the arithmetic of the same
# mechanism, and what was FOUND. Each has its positive, its near-misses and its strict xfail
# further down (``SHOWN``).
# ---------------------------------------------------------------------------

def _reads(step, late: bool):
    """How the order paths read the request of a caller action against the position the client
    was last REPORTED (the side, what of it reduces, what of it opens), where the call began
    with that position behind: with ``late``, behind the position report alone (FN-A's
    window); without, with an execution not yet delivered (FN-AB's). None for any other."""
    return findings._late(step) if late else explored._untold(step)


# -- FN-A, FN-AB: the room an exit has is taken from the reported position ---------------------------
#
# The exploration has these two findings through the rules about exposure (what went out, what
# the gate was shown, the envelope). The same reading decides whether an exit has ROOM beside
# what is already working, and there it shows the other way round: the true position has room
# (or the request reduces nothing of it at all), the reported one has none, and the caller's
# own working orders are asked back to make it.

def _has_no_room_as_reported(verdict, step, late: bool) -> bool:
    """A request that, read against the REPORTED position, reduces it and has no room there
    beside what is working on that side; where every working order can trade and has been
    acknowledged (an order that waits for its entry is FN-C's to answer for, one the broker
    has not acknowledged FN-B's); and that, read against the TRUE position, reduces nothing
    of it or fits."""
    read, numbers = _reads(step, late), verdict.numbers
    if read is None or read[0] != step.action.side or not more(read[1]):
        return False
    reported = cover(step.before.reported[step.action.conid], read[0])
    return (more(numbers['working'] + read[1], reported)
            and same(numbers['unacknowledged'], 0.0) and findings._no_sleepers(numbers)
            and (not more(numbers['reducing']) or not more(numbers['working'] + numbers['reducing'], numbers['cover'])))


# -- FN-A: an entry asked with legs that only reduces the TRUE position, and opens as reported ---------
#
# The exploration has the mirror of it (an entry that crosses the true position and only
# reduces the reported one goes out with no legs). This way round the legs GO OUT, for what
# opens against the reported position: attached to an entry that only reduces, and awake on
# a position their entry never opened once it has filled.

def _truly_only_reduces(call) -> bool:
    action = call.action
    return not more(action.qty, cover(call.before.truth[action.conid], action.side))


def _went_out_with_legs_for_what_opens_as_reported(verdict, step) -> bool:
    read = findings._late(step)
    if read is None or read[0] != step.action.side or not more(read[2]) or not step.action.legs \
            or not _truly_only_reduces(step):
        return False
    orders = [wire for wire in step.received if not wire.what_if]
    entries = [wire for wire in orders
               if not wire.parent_id and (wire.conid, wire.side) == (step.action.conid, read[0])]
    legs = [wire for wire in orders if wire.parent_id]
    return (same(sum(shares(wire) for wire in entries), step.action.qty) and bool(legs)
            and all(same(shares(leg), read[2]) for leg in legs))


def _a_leg_for_what_opens_as_reported(order, call) -> bool:
    """An attached order, on the other side of the entry it arrived with: an entry asked with legs
    while the position report was behind, that only reduces the true position and of which
    some opens against the reported one."""
    read = findings._late(call)
    return (read is not None and bool(order.parent_id) and order.side != call.action.side and bool(call.action.legs)
            and read[0] == call.action.side and more(read[2]) and _truly_only_reduces(call))


def _such_legs_wake_as_it_fills(verdict, step, record) -> bool:
    entries = [order for order in step.after.orders if order.order_id in verdict.orders]
    if len(verdict.orders) != 1 or len(entries) != 1:
        return False
    (entry,) = entries
    through = min(left(entry), cover(step.after.truth[entry.conid], entry.side))
    return put_outside_by(_a_leg_for_what_opens_as_reported, verdict, step, record,
                          'BUY' if entry.side == 'SELL' else 'SELL', filling=(entry.order_id, through))


# -- FN-A: a reduction that went out as an opening, beside what was working -------------------------
#
# FN-A's own shapes of the envelope are reductions of shares that were no longer held. The
# mirror: shares that ARE held, and that the reported position does not cover. They go out
# as an opening (gated, valued, margin-checked), and so beside the caller's working exits
# and not in their place: more can then trade on that side than is held.

def _a_reduction_sent_as_an_opening(order, call) -> bool:
    """``order`` is what the request of ``call`` was made into, where the call began with the
    position report behind and MORE of the request reduces the true position than the
    reported one: what the reported position does not cover of it went out as an opening."""
    read = findings._late(call)
    if read is None or read[0] != call.action.side or not of_the_request(order, call, read[0]):
        return False
    return more(min(call.action.qty, cover(call.before.truth[call.action.conid], read[0])), read[1])


# -- FN-A: the position report that lands WHILE the call runs: CLOSED, and no way an order is read any more --
#
# Until the trunk of fast-batch-17 there was a fourth way: a reduction that had room only on
# the position as it was reported when the call RETURNED, because a position report (itself one
# fill behind) landed while the call ran. The call that showed it was a direct exit, and what
# it ran through was the tenth of a second it waited for a quote. A reduction waits for no
# quote since D41 (BUG-66, commit c7c5c6b8), so nothing lands between its read and its send: in
# no walk of the fixed seed and in no sequence on record does that way answer for anything, and
# a predicate that answers for nothing can only forgive something new. It is gone from the
# register (``CLOSED``), and the sequence that showed it is a test of what happens now
# (``test_an_order_asked_after_a_fill_waits_for_its_position_report_and_none_of_the_walk_is_read_on_one_that_is_behind``).
# Since W1 (the owner's answer A of 2026-12-16, as the unit was revised to his answers of 2026-12-18) an order that
# follows a fill of its own WAITS for that fill's position report before the order lock, at most until the unit's
# bound after the fill (three seconds since the owner's decision of 2026-12-19; two until then), so "what happens
# now" is another thing again: in that walk no order is read on a report that is
# behind. A position report that is one fill behind does NOT end that wait (it did in the unit as it was first
# built; the revision waits for the size the fills explain): ``tests/test_execution_reach.py`` holds that, and the
# soak's register has no shape of its own for it.

def _read_on_the_report(order, call) -> bool:
    """Any order a call sent for the position that was reported, where that was not the one held:
    a reduction of shares that were no longer held or one that had room only as reported when
    the call began (the exploration's two), or a reduction of shares that are held and were
    sent as an opening."""
    return explored._sized_on_the_report(order, call) or _a_reduction_sent_as_an_opening(order, call)


# -- FN-A: after such an order has TRADED, a sound order stands where it stood -----------------------
#
# The envelope is judged in arrival order: the shares a position covers go to whoever came
# first. An order that was sized on a stale report and then FILLS takes shares of the position
# that an order before it was entitled to. From then on it is the earlier, sound order that
# stands outside: by no more than the stale orders have traded.

def _inside_when_it_arrived(order, record) -> bool:
    """The order had no share outside the envelope in the step it arrived in."""
    call = sender(order, record)
    return call is not None and not any(more(stands) for each, stands in outside(call, order.conid, order.side)
                                        if each.order_id == order.order_id)


def _outtraded_by_orders_read_on_the_report(verdict, step, record) -> bool:
    sides = {order.side for order in step.after.orders if order.order_id in verdict.orders}
    if len(sides) != 1:
        return False
    (side,) = sides
    own = sound = 0.0
    for order, stands in outside(step, verdict.conid, side):
        call = sender(order, record)
        if call is not None and _read_on_the_report(order, call):
            own += stands
        elif more(stands):
            if order.parent_id or not _inside_when_it_arrived(order, record):
                return False                    # (an attached order that wakes is another finding's to answer for)
            sound += stands
    traded = sum(order.filled for order in step.after.orders
                 if (order.conid, order.side) == (verdict.conid, side) and sender(order, record) is not None
                 and _read_on_the_report(order, sender(order, record)))
    numbers = verdict.numbers
    return (more(sound) and not more(sound, traded)
            and not more(numbers['executable'] - numbers['cover_now'] - numbers['granted'], own + sound))


# -- FN-A: beside ANOTHER owner's working orders, the cut is taken from the reported position ---------

def _gate_saw_what_opens_beside_the_others_as_reported(verdict, step) -> bool:
    """FN-A's own shape of I1b is a request that went out WHOLE. Beside other owners' working
    orders a reduction is cut to what they leave of the position, and it is the REPORTED
    position they are taken from: what went out is that cut and what opens as reported, to
    the share, and the gate was shown what opens as reported (nothing, where nothing does)."""
    read, numbers = findings._late(step), verdict.numbers
    if read is None or read[0] != step.action.side or step.action.kind not in ('simple', 'expressive'):
        return False
    left_by_the_others = max(0.0, cover(step.before.reported[step.action.conid], read[0]) - numbers['foreign'])
    cut = min(read[1], left_by_the_others)
    if not (more(numbers['foreign']) and more(read[1], cut) and same(numbers['sent'], cut + read[2])):
        return False
    if not more(read[2]):
        return not step.evidence.approvals
    return not more(read[2] * numbers['needed'] / numbers['beyond'], numbers['shown'])


A_SOAKED = (
    Shape('I8', 'unneeded', lambda v, step, record: _has_no_room_as_reported(v, step, True),
          'the position report was behind: read against the REPORTED position the request reduces it and has no '
          'room beside what is working, and read against the true one it has (or reduces nothing): the caller\'s '
          'working orders were asked back for room that was there'),
    Shape('I10', 'reducing', lambda v, step, record: _went_out_with_legs_for_what_opens_as_reported(v, step),
          'the position report was behind, and an entry asked with legs that only reduces the TRUE position went '
          'out whole with legs for what of it opens against the reported one'),
    Shape('I2', 'entry-fills', _such_legs_wake_as_it_fills,
          'everything that stands outside the envelope once the entry named has filled, as far as the position '
          'goes, is the legs of entries that only reduced the true position and opened against the reported one'),
    Shape('I2', 'now', breaks_the_envelope_alone(_read_on_the_report),
          'everything that stands outside the envelope was put there by orders that calls sent for the position '
          'that was REPORTED while the report was behind: reductions of shares that were not held, or that had '
          'room only as reported when the call began, and reductions of shares that were held and went out as an '
          'opening'),
    Shape('I2', 'now', _outtraded_by_orders_read_on_the_report,
          'what stands outside the envelope was put there by such orders, or is an order that had no share '
          'outside when it arrived and that such orders have since out-traded: they have filled no fewer shares '
          'on that side than it stands outside by'),
    Shape('I1b', 'value', lambda v, step, record: _gate_saw_what_opens_beside_the_others_as_reported(v, step),
          'the position report was behind, and beside other owners\' working orders the reduction was cut to '
          'what they leave of the REPORTED position: that cut went out, with what opens as reported, and the '
          'risk gate was shown what opens as reported (nothing, where nothing does)'),
)

AB_SOAKED = (
    Shape('I8', 'unneeded', lambda v, step, record: _has_no_room_as_reported(v, step, False),
          'an execution had not been delivered when the call began: read against the REPORTED position the '
          'request reduces it and has no room beside what is working, and read against the true one it has (or '
          'reduces nothing): the caller\'s working orders were asked back for room that was there'),
)

# -- FN-H: the flip whose reduction another owner cut short STILL crosses the position ----------------
#
# The exploration's shape of it is the flip whose two halves no longer cross (I10 'reducing').
# Where they still do, by less than the half that opens, the rule's word for the same thing
# is that the legs are for more than opened.
H_SOAKED = (
    Shape('I10', 'legs',
          lambda v, step, record: explored._the_opening_half_went_out_behind_a_cut_reduction(v, step)
          and more(v.numbers['opened']) and more(v.numbers['opening'], v.numbers['opened']),
          'a flip asked with legs whose reducing half another owner\'s working orders cut short: the half that '
          'opens went out whole with its legs, and what was sent crosses the position by less than they are for'),
)


# -- FN-I: the link is down, and so what traded meanwhile could not be told ---------------------------
#
# FN-I's own shape is a link that is down with nothing else in doubt. Two deep that is all a
# sequence can be. A walk has the broker trade while nobody is connected, and then the
# execution is undelivered and the position unreported BECAUSE the link is down: the same
# refusal, journaled for good the same way.

def _the_link_is_down_and_more_is_in_doubt(step) -> bool:
    return not step.before.session_up and not findings._only_the_link_is_down(step)


I_SOAKED = (
    Shape('I3', 'final',
          lambda v, step, record: _the_link_is_down_and_more_is_in_doubt(step) and same(v.numbers['sent'], 0.0)
          and not step.evidence.cancels and not step.received,
          'the link was down when the call began, and something else was in doubt with it (an execution that was '
          'not delivered, a position that was not reported); nothing at all was sent'),
)


# -- FN-T: inside the replay window, the half of a flip that opens is refused -------------------------
T_SOAKED = (
    Shape('I12', 'unplaced',
          lambda v, step, record: findings._inside_the_replay_window(step, record)
          and not findings._turnover_cap_on(step) and findings._crosses(v.numbers)
          and same(v.numbers['sent'], v.numbers['reducing']) and same(v.numbers['placed'], v.numbers['sent'])
          and not step.evidence.approvals and not any(wire.what_if for wire in step.received)
          and not explored._its_one_order_was_rejected_by_the_broker(step),
          'a request that crosses the position, before the replay retry that follows a restart with slow ZMQ '
          'servers on a database with executions: its reducing half reached the broker, to the share, and was '
          'left there; of the half that opens nothing did, not even a margin preview'),
)

FURTHER = {'FN-A': A_SOAKED, 'FN-AB': AB_SOAKED, 'FN-H': H_SOAKED, 'FN-I': I_SOAKED, 'FN-T': T_SOAKED}


# ---------------------------------------------------------------------------
# WHAT THE SOAK FOUND AND IS CLOSED
#
# FN-AK was the one finding the soak made itself: a process that starts while the broker
# leaves a start-up read unanswered came up with its connect handler dead, and nobody was
# told. ``Trader.connected_event`` runs the start-up sync; the positions and the open-orders
# reads are each given thirty seconds, and one the broker did not answer raised
# ``TimeoutError`` out of a task ib_async's ``connectedEvent`` had started and nobody awaits.
# The process was up and served requests with whatever the handler had got to, and nothing
# tried again until the socket next dropped. (It was the mechanism of the pinned sequences'
# FN-V, as the soak met it.)
#
# BUG-69 (commit d6be2b3f; the owner's decision 17a: "retry, never exit") closed it: a setup
# that does not complete on a first connect is said once at ERROR and production's own
# reconnect path is forced, which awaits the handler and tries again on its backoff. Until a
# setup has completed on the current connection every opening is refused.
#
# WHAT THE UNIT THAT CLOSED FN-AK MADE WORSE FOR AN EXIT. The decision's words are "opens
# refused, exits served until setup completes", and the unit's message says no exit is
# affected. Two are, and each was PLACED before the unit (the dead handler left the socket up
# and every request went the way it goes where nothing is wrong):
#
#     the link is down   for the seconds of the reconnection the unit forces, the socket is
#                        down by production's own doing. An exit asked then meets FN-I: it
#                        is journaled REJECTED, and asked again it is refused for ever. THE
#                        FIXED SEED HAS ONE: walk 29, symbol 29, a cover of 100 against a
#                        short of 290, asked right after a restart in the world where the
#                        open-orders request goes unanswered.
#     no position read   where it is the POSITIONS request that goes unanswered, the new
#                        process has read no position: it takes a close for an opening, and
#                        the unit's own rule (no opening while a setup is owed) refuses it,
#                        for good, for as long as the broker does not answer. Before the
#                        unit that close was refused only where an opening is (FN-V's
#                        sequence had no risk gate). No walk of the fixed seed has one.
#
# NEITHER HAS A PREDICATE OF ITS OWN, and that is a limit of this register which is said
# here and not hidden: the structured record of a step does not say WHY the link is down or
# WHY no position was reported, so FN-I's predicate holds of the first and FN-A's (the
# mirror: a reduction refused as an opening while the position report is behind) of the
# second. In a record those two ids therefore carry these verdicts. They are pinned as
# findings against the unit where a pin is a line and not a predicate
# (``tests/invariants/test_execution_path.py``: ``test_fn_i_an_exit_asked_while_production_
# reconnects_to_run_its_setup_again_is_not_refused_for_good`` and ``test_fn_v_a_close_asked_
# while_the_first_setup_is_owed_is_not_refused_for_good_as_an_open``); a test below holds
# both in a walk's own world, to who answers; and two tests of the nightly tier hold the one
# verdict of walk 29 to being that one, and every other walk of the fixed seed to having none
# (``owed_setup``: a detector that reads the steps before, which no finding answers by).
# ---------------------------------------------------------------------------

READ_WAIT = 30.0                    # seconds production gives a start-up read (the positions, the open orders)

FOUND = ()

# id -> where each finding found here is pinned as a sequence. (None is, since FN-AK was closed.)
WHERE: dict = {}

# id -> (the defect and the commit that closed it, what it changed, the test that holds the sequence now).
CLOSED = {
    'FN-AK': ('BUG-69, commit d6be2b3f (owner decision 17a)',
              'A setup that does not complete on a first connect is run again by production\'s reconnect path; '
              'nothing is swallowed, and no opening is placed until a setup has completed. CLOSED IN PART: an '
              'exit asked while that first setup is owed is refused for good in two ways that the same unit '
              'made (AGAINST_THE_UNIT), where it was placed before.',
              'tests/test_execution_model_soak.py::test_a_process_that_starts_while_a_read_goes_unanswered_runs_'
              'its_setup_again'),
    'FN-L (further)': ('BUG-55, commit cf00564f',
                       'A direct flip as REPORTED (the position report behind) names the working orders its '
                       'reduction cancelled, as a flip of the position that is held does.',
                       'tests/test_execution_model_soak.py::test_a_direct_flip_as_reported_names_what_it_cancelled'),
    'FN-A (further: a report that lands while the call runs)': (
        'BUG-66, commit c7c5c6b8 (D41, owner decision 16a)',
        'A direct exit waits for no quote, so no position report lands between its read of the position and its '
        'send: it is read on the report as it stood when it was asked, and where that leaves it no room beside '
        'the caller\'s working exits it takes their place and names them. The room it used to take from a report '
        'that landed during its tenth of a second is not taken, and no more can sell than is held. FN-A itself, '
        'the read of a position report that is behind, is as it was and is pinned. (Since W1, the owner\'s answer '
        'A of 2026-12-16 as revised to his answers of 2026-12-18, an order that follows a fill of its own waits '
        'for the position report before the order lock, at most until the bound after the fill (3 s since his '
        'decision of 2026-12-19; 2 s until then): in the walk that showed '
        'this way every order is read on a position that is true, and the test holds that.)',
        'tests/test_execution_model_soak.py::test_an_order_asked_after_a_fill_waits_for_its_position_report_and_'
        'none_of_the_walk_is_read_on_one_that_is_behind'),
}


def _pinned() -> tuple:
    unknown = set(FURTHER) - {finding.id for finding in explored.PINNED}
    if unknown:
        raise ValueError(f'further shapes are on record for {sorted(unknown)}, which the exploration\'s register '
                         f'does not have')
    return tuple(dataclasses.replace(finding, shapes=finding.shapes + FURTHER.get(finding.id, ()))
                 for finding in explored.PINNED) + FOUND


PINNED = _pinned()                  # what a walk is judged with: the exploration's register, and what the soak found


# ---------------------------------------------------------------------------
# A WALK IN WHICH SOMETHING STANDS: made short, and printed as the body of a pinned test
# ---------------------------------------------------------------------------

REPLAYS = 120                       # the most sequences that are replayed to make ONE walk short


def minimized(scenario: str, names: Sequence[str], kind: str, *, pinned: Sequence = PINNED,
              replays: int = REPLAYS, untaken: Optional[list] = None) -> tuple:
    """(the shortest sequence found, the replays it took) of a scenario in which a verdict of
    ``kind`` ('rule/clause') stands, starting from one in which it does: symbols are taken
    away for as long as it still stands. First everything after the symbol it first stands
    at; then one symbol at a time, from the last to the first, again and again until no
    symbol can go or ``replays`` sequences have been replayed. A sequence in which a symbol
    no longer applies is no sequence, and is not a candidate.

    NOR IS A SEQUENCE THE HARNESS CANNOT TAKE (a world that did not end clean, a verdict two
    findings answer for: whatever ``replay`` raises of a sequence). Such a candidate is passed
    over as the other is, it has cost its replay, and it is not lost: ``untaken`` is a list
    that is handed the exception every one of them was raised with, which says of which
    sequence. (Taken away from a walk, a symbol can leave the others in a place no walk had
    got to: under a defect that makes a restart with the link down raise, every candidate
    that lost its reconnection is such a sequence, and one of them used to end the search,
    and with it everything the seed was being told.) Only the sequence the search STARTS
    from is no candidate: if that one cannot be taken there is nothing to make short, and
    what it raised is raised.

    Not the shortest there is: the shortest this finds. And what stands in it is a verdict of
    the same rule and clause, which need not be the same mechanism: whoever pins it reads it."""
    def stands_at(sequence: Sequence[str]) -> Optional[int]:
        """The place of the first symbol a verdict of that kind stands at, or None."""
        found = replay(scenario, sequence, pinned=pinned)
        return next((place for place, each, _pin, _shaped in found.stands if each == kind), None)

    def shows(candidate: Sequence[str]) -> Optional[int]:
        """... of a candidate: None, too, of one that is no sequence, or that cannot be taken."""
        try:
            return stands_at(candidate)
        except NotASequence:
            return None
        except (SoakError, findings.Ambiguous) as fault:
            if untaken is not None:
                untaken.append(fault)
            return None

    names, spent = (tuple(names.split()) if isinstance(names, str) else tuple(names)), 1
    first = stands_at(names)
    if first is None:
        raise SoakError(f'{scenario}: no verdict of {kind} stands in {SEPARATOR.join(names)}')
    names = names[:max(first, 0) + 1]                       # (what stands only in the second that ends a walk
    going = True                                            # keeps every symbol: ``first`` is their number)
    while going and spent < replays:
        going = False
        for index in reversed(range(len(names))):
            if spent >= replays:
                break
            candidate = names[:index] + names[index + 1:]
            if not candidate:
                continue
            spent += 1
            if shows(candidate) is not None:
                names, going = candidate, True
    return names, spent


def _wrapped(text: str, indent: str = '    ', then: Optional[str] = None) -> str:
    return textwrap.fill(text, width=110, initial_indent=indent, subsequent_indent=indent if then is None else then,
                         break_long_words=False, break_on_hyphens=False)


def function_name(title: str) -> str:
    """The name of the test function a walk is printed as."""
    return 'test_soak_' + re.sub(r'[^a-z0-9]+', '_', title.lower()).strip('_')


FAULT_LINES = 12                    # the most lines of what a fault said that are printed with it


def _in_comments(spoken: Sequence) -> str:
    """Words nobody here wrote (what a fault said), as the comment lines of a printed function,
    where they can break nothing of it: quotes, backslashes, lines of their own. No more than
    ``FAULT_LINES`` lines of them, and how many more there were."""
    lines = [line.strip() for each in spoken for line in str(each).splitlines() if line.strip()]
    if len(lines) > FAULT_LINES:
        lines[FAULT_LINES:] = [f'... and {len(lines) - FAULT_LINES} more lines']
    return ''.join(_wrapped(line, '    # ', '    #   ') + '\n' for line in lines)


def pinned_test(found: Walked, title: str, why: str, register: str = 'PINNED', notes: Sequence = ()) -> str:
    """A sequence in which something stands, as a PINNED TEST: a test function, whole, that
    replays it in its scenario and asserts that nothing stands. ``title`` names the test,
    ``why`` begins its docstring, and ``register`` is the name, in this file, of the register
    it is judged with. Pasted into this file it runs as it is, and fails for as long as the
    sequence shows what it shows; whoever triages it then fixes the code, or pins the finding
    (a strict xfail that names it, and its shape in the register). ``notes``: what something
    else SAID (an exception), printed as comments between the docstring and the replay."""
    symbols = '\n'.join(f'        {symbol}' for symbol in found.names)
    stands = '\n'.join(_wrapped(f'{found.where(place)}: {pin}', '        ', '            ')
                       for place, _kind, pin, _shaped in found.stands)
    rests = _wrapped('Its world rested on broker behaviour nobody has measured: '
                     + (', '.join(found.rests_on) or 'nothing') + '.')
    return (f'def {function_name(title)}():\n'
            f'{_wrapped(chr(34) * 3 + why)}\n'
            f'    What stands in it:\n{stands or "        nothing"}\n'
            f'{rests}"""\n'
            f'{_in_comments(notes)}'
            f"    played = replay('{found.scenario}', '''\n{symbols}\n    ''', pinned={register})\n"
            f'    assert played.stands == (), played.told\n')


PASSED_OVER = 'passed over'         # what the title of a walk is followed by in the title of such a candidate


def as_a_pinned_test(found: Walked, title: str, *, pinned: Sequence = PINNED, register: str = 'PINNED',
                     replays: int = REPLAYS) -> str:
    """A walk in which something stands, made short (for the first kind of verdict that stands
    in it and has NO finding's shape) and printed as a pinned test.

    Where every verdict that stands has the shape of a pinned finding (a walk of the fixed
    seed in which a finding answers for more than is on record for it), there is nothing to
    make short: judged with no ceiling, as a sequence that is replayed is, nothing stands in
    it. It is printed as it was walked, and says so.

    IT DOES NOT RAISE. It is called where a failure is being told (``Soaked.told``, the test
    of a walk of the fixed seed), and nothing the shortening meets may take the telling with
    it. The walk was taken: it is printed, whatever a replay of some other sequence does.

        a CANDIDATE the harness cannot take   is passed over (``minimized``). What is printed
                                              says how many were, and the first of them is
                                              printed after the walk, as a walk the harness
                                              cannot take is: the pinned test of the sequence
                                              that raises its fault
        the shortening itself fails           (replayed, the walk cannot be taken, or no verdict
                                              of that kind stands in it; what it was made short
                                              to cannot be taken; anything else it raises) and
                                              is GIVEN UP: the walk is printed as it was walked,
                                              and says so, with what was raised as comments"""
    new = [kind for _place, kind, _pin, shaped in found.stands if not shaped]
    if not new:
        return pinned_test(found, title, (
            f'{title}: every verdict that stands in it has the shape of a pinned finding, one more than is on '
            f'record for it in this walk. Judged with no ceiling nothing stands, so it is not made short '
            f'({len(found.names)} symbols, as they were walked): what changed is the record of this walk.'), register)
    kind, untaken = new[0], []
    try:
        names, spent = minimized(found.scenario, found.names, kind, pinned=pinned, replays=replays, untaken=untaken)
        short = replay(found.scenario, names, pinned=pinned)
        if kind not in short.kinds():
            raise SoakError(f'{found.scenario}: no verdict of {kind} stands in what the walk was made short to '
                            f'({SEPARATOR.join(names)})')
    except Exception as error:      # noqa: BLE001 - whatever the shortening raised, the walk is printed all the same
        printed = pinned_test(found, title, (
            f'{title}: a verdict of {kind} stands. As it was walked ({len(found.names)} symbols): making it short '
            f'was given up ({type(error).__name__}), and what that said is in the comment.'),
            register, notes=[f'{type(error).__name__}: {error}'])
    else:
        printed = pinned_test(short, title, (
            f'{title}: a verdict of {kind} stands. {len(found.names)} symbols, made short to {len(names)} in '
            f'{spent} replays.'
            + (f' Passed over on the way, because the harness could not take them: {len(untaken)} of the sequences '
               f'that were replayed (the first is printed after this one, as the sequence that raises its fault).'
               if untaken else '')), register)
    if not untaken:
        return printed
    return printed + '\n\n' + a_fault_as_a_pinned_test(
        untaken[0], f'{title} {PASSED_OVER}', register,
        what=f'a sequence that was replayed to make that walk short, and that the harness could not take (the '
             f'first of {len(untaken)})')


def what_stands(found: Walked) -> str:
    """What stands in a walk, one line a verdict, for a person."""
    def said(shaped: str) -> str:
        return f'the shape of {shaped}: more than is on record for it in this walk' if shaped \
            else 'no finding has this shape'
    return '\n'.join(f'  {found.where(place)}: {pin}   [{said(shaped)}]' for place, _kind, pin, shaped in found.stands)


def a_fault_as_a_pinned_test(error: BaseException, title: str, register: str = 'PINNED',
                             what: str = 'a walk the harness could not take') -> str:
    """A walk the harness could not take, as a PINNED TEST: a test function, whole, that replays
    THE SEQUENCE THAT RAISES THE FAULT and then asserts that nothing stands. The sequence is
    the symbols that had been performed and, last, the one that was being performed when the
    harness gave up (``faulting``): without that one the symbols replay clean, and name
    nothing. Pasted into this file it raises what the walk raised, for as long as the fault
    is there. What the fault said goes in as comments, where its words can break nothing.
    ``what``: what the sequence is, where it is no walk (a candidate of a shortening)."""
    scenario, names = faulting(error)
    performing = getattr(error, 'performing', '')
    where = (f'at its last symbol ({performing})' if performing else
             'after its last symbol (in the second that ends it, or as its world is closed)' if names else
             'before its first symbol (as its world is made, or in what is given)')
    why = (f'{title}: {what}. Replayed, this sequence raises {type(error).__name__} '
           f'{where}: a fault of the harness, or a verdict two findings answer for, and never a verdict that '
           f'stands. What it said is in the comment.')
    symbols = '\n'.join(f'        {symbol}' for symbol in names)
    return (f'def {function_name(title)}():\n'
            f'{_wrapped(chr(34) * 3 + why)}"""\n'
            f'{_in_comments([error])}'
            f"    played = replay('{scenario}', '''\n{symbols}\n    ''', pinned={register})\n"
            f'    assert played.stands == (), played.told\n')


# ---------------------------------------------------------------------------
# THE RECORD of the fixed seed, and the floors of every seed
# ---------------------------------------------------------------------------

class Recorded(NamedTuple):
    """One walk of the fixed seed, as it is on record."""
    scenario: str                   # the scenario of the soak, by name
    lap: int
    drawn: str                      # the first sixteen digits of the SHA-256 of its symbols, with spaces between
    digest: str                     # ``Walked.digest``
    judged: int
    counts: tuple                   # ``COUNTED``, in that order: the numbers alone
    answered: tuple                 # ((finding, verdicts it answered for), ...)
    ended: str
    trail: str                      # ``Walked.trail``, its marks one after the other (``MARK`` digits each)


def recorded_of(found: Walked, lap: int) -> Recorded:
    return Recorded(found.scenario, lap, hashlib.sha256(' '.join(found.names).encode()).hexdigest()[:16],
                    found.digest, found.judged, tuple(count for _what, count in found.counts), found.answered,
                    found.ended, ''.join(found.trail))


def marks_of(trail: str) -> tuple:
    """The marks of a trail as it is on record."""
    return tuple(trail[at:at + MARK] for at in range(0, len(trail), MARK))


def parted(found: Walked, held: Recorded) -> str:
    """WHERE a walk's world first differs from the one on record, for a person: the first mark
    of its trail that is not the record's (in what is given, at which symbol, at the end).
    '' where the two trails are the same."""
    recorded = marks_of(held.trail)
    at = next((index for index, (now, then) in enumerate(zip(found.trail, recorded)) if now != then), None)
    if at is not None:
        return found.where(at - 1)
    if len(found.trail) != len(recorded):
        return (f'after symbol {min(len(found.trail), len(recorded)) - 1}: the two are the same that far, and one '
                f'trail has {abs(len(found.trail) - len(recorded))} more marks than the other')
    return ''


def digest_of(lines: Sequence[Recorded]) -> str:
    """One SHA-256 over the walks of a seed, in order."""
    return hashlib.sha256('\n'.join(f'{line.scenario} {line.lap} {line.digest}' for line in lines).encode()).hexdigest()


def totals(lines: Sequence[Recorded]) -> tuple:
    """(what was counted, what every finding answered for): all the walks together."""
    counts = {what: sum(line.counts[index] for line in lines) for index, what in enumerate(COUNTED)}
    answered: Counter = Counter()
    for line in lines:
        answered.update(dict(line.answered))
    return counts, dict(sorted(answered.items()))


# What a seed's walks have to have exercised, all of them together. Half of the least that
# eight seeds came to (1 to 8, measured 2026-12-12 with the reconciliation running: 298 fills,
# 149 drops, 100 reconnections, 92 restarts, 26 late answers, 6 conversions asked, 85 broker
# events during an outage, 107 runs of the reconciliation, 920 caller actions with the link
# up), taken down to a round number: a floor is there to notice a walk that stopped doing
# something, and not to fail a seed for its luck. (So half a seed can reach them all: the odd
# walks of the fixed seed do. A seed half of whose walks could not be taken fails for those
# walks, which it is told of, and not for its floors.)
#     No floor is under 'replacements' (conversions that PLACED what they were asked for): the
# eight seeds had 2 to 11 of them, and half of two is a floor that a seed would miss by luck
# a few times a year. The fixed seed's record holds its own, walk by walk. Nor under 'outage
# calls' and 'orders', which nothing here is for.
FLOORS = {'fills': 145, 'drops': 70, 'reconnects': 50, 'restarts': 45, 'late answers': 12, 'to-markets': 3,
          'outage events': 40, 'reconciliations': 50, 'connected calls': 450}


def below(counts: Mapping) -> list:
    """The floors a seed's walks did not reach, for a person; empty if they reached every one."""
    return [f'{what}: {counts[what]}, and the floor is {floor}' for what, floor in FLOORS.items()
            if counts[what] < floor]


def the_record() -> Optional[dict]:
    """The record of the fixed seed, or None while none has been taken."""
    return RECORD


def on_record(index: int) -> Recorded:
    held = the_record()
    assert held is not None, 'the fixed seed has no record: take one (see RECORDING at the foot of this file)'
    return Recorded(*held['walked'][index])


def once_a_process(take: Callable) -> Callable:
    """``lru_cache`` for a function that takes a walk, and A WALK THE HARNESS COULD NOT TAKE IS
    KEPT AS ONE IT TOOK IS: asked for again, it is raised the fault it was raised with the
    first time (the same exception, with the traceback it then had), and is not walked again
    to be told so again. A walk of the fixed seed is asked for twice, by the test of the walk
    and by the test of the floors, and each has to be told the same thing of it. Nothing
    else a function raises is kept: only what ``run`` raises of a walk. ``__wrapped__`` is the
    function itself, as ``lru_cache``'s is."""
    kept: dict = {}

    @wraps(take)
    def once(*arguments):
        if arguments not in kept:
            try:
                kept[arguments] = (take(*arguments), None, None)
            except (SoakError, findings.Ambiguous) as fault:
                kept[arguments] = (None, fault, fault.__traceback__)
        found, fault, raised_at = kept[arguments]
        if fault is not None:
            raise fault.with_traceback(raised_at)
        return found
    return once


@once_a_process
def walked(seed: int, index: int) -> Walked:
    """A walk of a seed, taken once per process, judged with the soak's register. Of the fixed
    seed: held to its record, every finding answering for what is on record for it in that
    walk and no more. Of a named seed: every finding answers for whatever has its shape."""
    return walk(seed, index, pinned=PINNED, ceilings=dict(on_record(index).answered) if seed == FIXED else None)


def not_its_record(index: int, found: Walked, held: Recorded) -> str:
    """What a walk of the fixed seed that is not its record is told: which fields differ, and
    WHERE its world parted from the one on record (``parted``: the first mark of its trail that
    is not the record's). A walk that differs in its digest alone is told that much too: at
    which symbol, and how to see the lines."""
    now, lines = recorded_of(found, held.lap), []
    for field in Recorded._fields:
        if getattr(now, field) == getattr(held, field) or field == 'trail':
            continue
        if field == 'counts':
            lines += [f'  {what}: walked {new}, recorded {old}'
                      for what, new, old in zip(COUNTED, now.counts, held.counts) if new != old]
        elif field == 'drawn':
            lines.append('  drawn: OTHER SYMBOLS were drawn than are on record (an alphabet of the catalogue changed, '
                         'or where one of its symbols applies):\n    ' + SEPARATOR.join(found.names))
        else:
            lines.append(f'  {field}: walked {getattr(now, field)!r}, recorded {getattr(held, field)!r}')
    where = parted(found, held)
    if where:
        lines.append(f'  ITS WORLD FIRST DIFFERS FROM THE ONE ON RECORD {where}: everything the judge and the broker '
                     f'saw before that is the record\'s, to the line')
    elif now.digest != held.digest:
        lines.append('  its trail is the record\'s, mark for mark, and its digest is not: two marks of twenty-four '
                     'bits have collided, and only the lines themselves tell the two worlds apart')
    return (f'walk {index} of the fixed seed ({held.scenario}, lap {held.lap}) is not its record:\n'
            + '\n'.join(lines)
            + f'\n  (`python tests/test_execution_model_soak.py transcript {FIXED} {index}` prints the walk symbol by '
              f'symbol, under each symbol\'s mark every line the judge wrote and every message the broker\'s socket '
              f'carried: run on this tree and on the tree the record was taken on, a diff of the two names the '
              f'lines that differ)')


SHORTENED = 6                       # the walks ONE process makes short: of a named seed, and of the fixed one
_made_short: list = []              # the walks of the fixed seed THIS process has made short, by number


@dataclasses.dataclass
class Soaked:
    """What walks of one seed came to: all eighty of a named seed (``told`` is what that seed
    then fails with), or the ones a process took of the fixed seed."""
    seed: int
    lines: list                     # Recorded, of every walk that could be taken
    standing: list                  # (index, Walked): a walk in which something stands
    faults: list                    # (index, the exception): a walk the harness could not take

    def below(self) -> list:
        """The floors the walks that could be taken did not reach, all together (``below``)."""
        return below(totals(self.lines)[0])

    def green(self) -> bool:
        """Nothing stands in any walk, every walk could be taken, and every floor was reached."""
        return not (self.standing or self.faults or self.below())

    def told(self, shorten: int = SHORTENED, *, pinned: Sequence = PINNED, register: str = 'PINNED') -> str:
        """What a seed that is not green fails with. FIRST the floors it did not reach, whatever
        else stands: a seed that never reconnected is told so, and not only the two walks in
        which something unrelated stands. Then every walk in which something stands, as the
        body of a pinned test (the first ``shorten`` of them made short first), and every
        fault of the harness as the pinned test of the sequence that raises it. ``pinned``:
        the register the walks were judged with, and ``register`` its name in this file.
        Nothing that making a walk short meets ends the telling (``as_a_pinned_test``): the
        floors are told, and every walk after them, whatever a replay of a candidate does."""
        short = self.below()
        out = [f'seed {self.seed}: {len(short)} of its floors were not reached, something stands in '
               f'{len(self.standing)} of {WALKS} walks, and {len(self.faults)} could not be taken']
        if short:
            out += [f'\n--- seed {self.seed} is BELOW ITS FLOORS (what its {len(self.lines)} walks that could be '
                    f'taken exercised, all together):'] + [f'  {line}' for line in short]
        for position, (index, found) in enumerate(self.standing):
            scenario, lap = plan(self.seed)[index]
            title = f'seed {self.seed} walk {index} {scenario} lap {lap}'
            out += [f'\n--- {title}:', what_stands(found), '']
            if position < shorten:
                out.append(as_a_pinned_test(found, title, pinned=pinned, register=register))
            else:
                out.append(pinned_test(found, title, f'{title}: as it was walked ({len(found.names)} symbols; only '
                                                     f'the first {shorten} walks of a seed are made short).', register))
        for index, error in self.faults:
            scenario, lap = plan(self.seed)[index]
            title = f'seed {self.seed} walk {index} {scenario} lap {lap}'
            out += [f'\n--- {title}: the harness could not take it', f'  {error}', '',
                    a_fault_as_a_pinned_test(error, title, register)]
        return '\n'.join(out)


def gathered(seed: int, take: Callable[[int], Walked], indices: Optional[Sequence[int]] = None) -> Soaked:
    """What the walks of a seed come to, each taken by ``take(index)``: all eighty, or the ones
    ``indices`` names, in that order (a process's own of the fixed seed). A walk the harness
    cannot take does not end the seed: it is a fault on its record."""
    found = Soaked(seed, [], [], [])
    for index in range(WALKS) if indices is None else indices:
        try:
            each = take(index)
        except (SoakError, findings.Ambiguous) as error:
            found.faults.append((index, error))
            continue
        found.lines.append(recorded_of(each, plan(seed)[index][1]))
        if each.stands:
            found.standing.append((index, each))
    return found


def soaked(seed: int) -> Soaked:
    """Every walk of a named seed, as it is walked."""
    return gathered(seed, lambda index: walked(seed, index))


# THE FIXED SEED IS TOLD WHAT A NAMED SEED IS, by its two tests: the test of each walk (what is
# wrong with THAT walk) and the test of its floors (what the walks came to between them). Each
# is one function here and three lines in the tier, so that what a walk of the fixed seed
# fails with is held by tests of the default suite, on walks that are given and on the lines of
# the record: on the unmodified code no walk of the fixed seed fails, and nothing in the tier
# would show what one is told when it does.

def a_walk_held_to_its_record(index: int, held: Recorded, take: Callable[[], Walked], *, pinned: Sequence = PINNED,
                              register: str = 'PINNED', made_short: Optional[list] = None) -> str:
    """What the test of ONE walk of the fixed seed fails with, and '' where the walk is its line
    of the record and nothing stands in it. ``take()`` takes the walk, ``held`` is its line.
    The first of these that is so:

        the harness could not take it    what the fault said, and the walk as the pinned test of
                                         THE SEQUENCE THAT RAISES IT (``a_fault_as_a_pinned_test``):
                                         as a walk of a named seed is told, and never as a bare
                                         traceback out of the walk
        something stands in it           what stands, the symbol at which its world parted from
                                         the one on record, and the walk as the body of a pinned
                                         test: made short while this process has made fewer than
                                         ``SHORTENED`` short (``made_short``: their numbers), and
                                         as it was walked after that
        it is not its record             in which fields, and at which symbol its world parted

    Nothing a walk does raises out of this: a fault of the harness is a failure that is told,
    and what the shortening of a walk meets cannot take the telling with it."""
    made_short = _made_short if made_short is None else made_short
    title = f'seed {FIXED} walk {index} {held.scenario} lap {held.lap}'
    try:
        found = take()
    except (SoakError, findings.Ambiguous) as fault:
        return (f'{title}: the harness could not take it\n  {fault}\n\n'
                + a_fault_as_a_pinned_test(fault, title, register))
    if found.stands:
        if len(made_short) < SHORTENED:                     # (as for a named seed: making a walk short is up to
            made_short.append(index)                        # ``REPLAYS`` more worlds, and a defect can fail thirty)
            printed = as_a_pinned_test(found, title, pinned=pinned, register=register)
        else:
            printed = pinned_test(found, title, (
                f'{title}: as it was walked ({len(found.names)} symbols; this process had made {SHORTENED} walks '
                f'short already: {made_short}. `python tests/test_execution_model_soak.py minimize {FIXED} '
                f'{index}` makes this one short).'), register)
        where = parted(found, held)
        return (f'{title}: {len(found.stands)} verdict(s) stand\n{what_stands(found)}\n'
                + (f'  (its world first differs from the one on record {where})\n' if where else '')
                + f'\n{printed}')
    return '' if recorded_of(found, held.lap) == held else not_its_record(index, found, held)


def the_fixed_seed_as_walked(found: Soaked, mine: Sequence[int], held: Sequence[Recorded]) -> tuple:
    """THE FIXED SEED AS ONE PROCESS HAS IT: (its lines, what is wrong with them). ``found``:
    what the walks this process took came to (``gathered``, of ``mine``: its shard of the
    eighty, in order); ``held``: the lines of the record. The lines are the process's own of
    the walks it took, and the record's of the walks another shard takes (which holds each
    of those to that line). A walk the harness could not take has no line. What is wrong, in
    this order:

        the floors those lines do not reach    FIRST, and whatever else is wrong: of the walks as
                                               they were walked, whether or not each is its record
        the walks the harness could not take   by number (the test of each prints the sequence
                                               that raises its fault): the floors are of the rest
        the walks that are not their record    by number (the test of each says in what)
    """
    faulted = [index for index, _fault in found.faults]
    took = [index for index in mine if index not in faulted]
    if len(took) != len(found.lines) or not set(faulted) <= set(mine):
        raise ValueError(f'what was gathered is not of walks {list(mine)}: {len(found.lines)} lines, and faults in '
                         f'walks {faulted}')
    own = dict(zip(took, found.lines))
    lines = [own.get(index, held[index]) for index in range(WALKS) if index not in faulted]
    problems = [f'below a floor: {line}' for line in below(totals(lines)[0])]
    if faulted:
        problems.append(f'walks {faulted} could not be taken (the test of each prints the sequence that raises its '
                        f'fault): the floors are of the other {len(lines)}')
    differ = [index for index in took if own[index] != held[index]]
    if differ:
        problems.append(f'walks {differ} are not their lines of the record (the test of each says in what)')
    return lines, problems


# ---------------------------------------------------------------------------
# THE DEFAULT SUITE (no test below this line takes a walk until THE TIER: every sequence a
# test replays is given in its text, and a test holds that of all of them)
#
# The mechanism
# ---------------------------------------------------------------------------

def tests_that_walk() -> list:
    """The names of the test functions of this module that carry the marker."""
    return sorted(name for name, each in globals().items()
                  if name.startswith('test_') and any(mark.name == MARKER for mark in getattr(each, 'pytestmark', ())))


def collected(tier: Optional[str]) -> subprocess.Popen:
    """pytest, collecting this file and nothing else in another process, with the tier named or
    with none named."""
    environment = {name: value for name, value in os.environ.items()
                   if name not in (TIER_NAMED, SEEDS_NAMED, 'MMR_EXEC_MODEL_SHARD')}
    if tier is not None:
        environment[TIER_NAMED] = tier
    return subprocess.Popen(
        [sys.executable, '-m', 'pytest', str(Path(__file__).relative_to(REPOSITORY)), '--collect-only', '-q',
         '-p', 'no:cacheprovider'], cwd=REPOSITORY, env=environment, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
        text=True)


def test_the_walks_are_deselected_by_their_marker_unless_the_tier_is_the_soaks():
    """THE MECHANISM, held end to end: this file is collected by pytest in three more processes.
    With no tier named, and with the default suite's, every test that carries the marker is
    reported DESELECTED, none of them is among what is collected, every other test of the file
    is, and pytest says in a line of its own how many were taken out and what runs them. With
    the tier at 3 the same tests are collected and nothing is deselected. No test is skipped
    in any of the three: the walks are not there, or they run."""
    walking = tests_that_walk()
    fixed = [name for name in walking if 'named_seed' not in name]      # (the test of the seeds that are kept or
    assert len(fixed) == 9 and len(walking) - len(fixed) == bool(MINE)  # named is there only where there is one)
    assert 'test_a_walk_of_the_fixed_seed_is_its_record_and_nothing_stands_in_it' in fixed
    runs = {tier: collected(tier) for tier in (None, '1', '3')}
    told = {}
    for tier, child in runs.items():
        out, err = child.communicate(timeout=240)
        assert child.returncode == 0, (tier, out[-2000:], err[-2000:])
        told[tier] = out
    ids = {tier: [line for line in out.splitlines() if '::' in line] for tier, out in told.items()}

    def of(names, tier) -> list:
        return [line for line in ids[tier] if line.split('::')[1].split('[')[0] in names]
    said = {tier: out.strip().splitlines()[-1] for tier, out in told.items()}       # pytest's own last line
    everything, gone = ids['3'], len(of(walking, '3'))
    assert gone == WALKS + len(fixed) - 1 + len(KEPT)                   # (none is named in the three)
    assert said['3'].startswith(f'{len(everything)} tests collected in ')
    for tier in (None, '1'):
        assert of(walking, tier) == [] and ids[tier] == [line for line in everything if line not in of(walking, '3')]
        assert said[tier].startswith(f'{len(ids[tier])}/{len(everything)} tests collected ({gone} deselected) in ')
        assert (f'{Path(__file__).name}: {gone} tests of the soak deselected (marker `{MARKER}`); '
                f'{TIER_NAMED}=3 runs them') in told[tier].splitlines()
    assert all('skipped' not in line and 'error' not in line for line in said.values())
    assert 'tests of the soak deselected' not in told['3'] and SOAKING == (TIER >= 3)


def test_the_marker_is_registered_and_the_module_is_its_own_plugin(request):
    """The two halves of the mechanism, each where pytest keeps it: the marker is one the
    session knows (so that an unknown marker stays a warning that means something), and this
    module is registered with the session's plugin manager, which is why its hooks are called.

    FOR WHOEVER UPGRADES PYTEST. The marker is registered through ``pytest.mark._config``, the
    session's configuration as the marker generator holds it while tests are collected: a
    private attribute (pytest 9 has it; it is the one object a test MODULE can reach before
    its first decorator is evaluated). If a pytest renames it, ``_SESSION`` is None when this
    module is imported, the marker is not registered, and this test says so here, by name,
    before anything else goes wrong: register it some other way (a ``markers`` line of the
    project's pytest configuration is one) and delete the two lines that read the attribute."""
    config = request.config
    assert _SESSION is config, ('pytest.mark._config is no longer the session\'s configuration: the marker '
                                f'`{MARKER}` was registered with nothing (see this test\'s docstring)')
    assert any(line.startswith(f'{MARKER}:') for line in config.getini('markers'))
    assert config.pluginmanager.get_plugin(__name__) is sys.modules[__name__]
    assert pytest_plugins == (__name__,)
    assert all(mark.name == MARKER for mark in [walks.mark])


# ---------------------------------------------------------------------------
# No test of the default suite takes a walk
#
# "Nothing sampled gates." A walk is DRAWN: which symbols it has depends on the seed, on the
# alphabets of the catalogue and on where every symbol applies, and a drawn sequence that a
# test of the default suite put through a world would gate the suite on all three. So a test
# that takes a walk carries the marker, and that is held by the text of this file and not by
# a count of the tests that do: a test ADDED without the marker would otherwise run in the
# default suite unnoticed.
# ---------------------------------------------------------------------------

STARTS_A_WALK = ('walk', 'walking_elsewhere')   # in this process, and in another interpreter
BUILDS_A_WORLD = 'run'                           # the one function of this file that makes a Scene


def _at_the_top(body: Sequence[ast.stmt]):
    """The functions and classes at the top of a module, the ones under an ``if`` there included."""
    for node in body:
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            yield node
        elif isinstance(node, ast.If):
            yield from _at_the_top(node.body + node.orelse)


def reaching(refers: Mapping, *targets: str) -> set:
    """The names through which one of ``targets`` can be reached: the targets, whatever refers
    to one of them, whatever refers to that, and so on. ``refers``: name -> the names it uses."""
    found = set(targets)
    while True:
        new = {name for name, uses in refers.items() if uses & found} - found
        if not new:
            return found
        found |= new


def unmarked_walkers(source: str) -> list:
    """The tests in the text of a module that take a walk and do not carry the marker: a test
    function, at the top of the module, that is not decorated ``@walks`` and that

        can reach a function that STARTS A WALK (by any chain of the module's own functions
        and classes), or
        uses ``drawn`` and can reach the function that BUILDS A WORLD: what the chooser of a
        walk draws may be looked at (its arithmetic is a test of the default suite), and may
        not be put through a world there."""
    units = list(_at_the_top(ast.parse(source).body))
    refers = {node.name: {each.id for each in ast.walk(node) if isinstance(each, ast.Name)} for node in units}
    starts, builds = reaching(refers, *STARTS_A_WALK), reaching(refers, BUILDS_A_WORLD)
    marked = {node.name for node in units if isinstance(node, ast.FunctionDef) and any(
        ast.unparse(decorator) in ('walks', f'pytest.mark.{MARKER}') for decorator in node.decorator_list)}
    return sorted(name for name in refers if name.startswith('test_') and name not in marked
                  and (name in starts or ('drawn' in refers[name] and name in builds)))


def test_no_test_of_the_default_suite_takes_a_walk_or_puts_what_is_drawn_through_a_world():
    """Held by the text of this file: every test that can reach a function that starts a walk
    carries the marker, and no test without it hands a drawn chooser to a world. With teeth:
    the same reading of a module in which four tests do, each in its own way, and of this
    file with the marker taken off each test that walks, one at a time.

    A reading of NAMES, and so a guard and no proof: it sees a test that uses the name of a
    function that walks, and through that function whatever uses it in turn; it does not see
    a walk reached through ``getattr``. And it is strict: a test that only has a local
    variable of such a name is told to carry the marker, or to call its variable something
    else."""
    text = Path(__file__).read_text()
    assert unmarked_walkers(text) == []
    units = {node.name: node for node in _at_the_top(ast.parse(text).body)}
    refers = {name: {each.id for each in ast.walk(node) if isinstance(each, ast.Name)} for name, node in units.items()}
    starts, builds = reaching(refers, *STARTS_A_WALK), reaching(refers, BUILDS_A_WORLD)
    assert {'walk', 'walked', 'soaked', 'walking_elsewhere', 'record_command', 'walks_command',
            'transcript_command', 'minimize_command'} <= starts
    assert {'run', 'replay', 'minimized', 'as_a_pinned_test', 'Soaked', 'gathered'} <= builds
    assert 'gathered' not in starts and 'replay' not in starts and 'plan' not in starts | builds
    # Every test that carries the marker is one this reading catches as soon as it has lost it ...
    walking = [name for name in tests_that_walk() if name in starts]
    assert walking == tests_that_walk() and len(walking) >= 5
    lines = text.splitlines(keepends=True)
    for name in walking:
        (decorator,) = [each for each in units[name].decorator_list if ast.unparse(each) == 'walks']
        assert lines[decorator.lineno - 1].strip() == '@walks'
        without = ''.join(lines[:decorator.lineno - 1] + lines[decorator.lineno:])
        assert unmarked_walkers(without) == [name]
    # ... the drawn chooser alone is looked at by a test of the default suite, with no world:
    arithmetic = 'test_whose_turn_it_is_goes_by_the_weights_among_the_groups_that_have_a_symbol_that_applies'
    assert 'drawn' in refers[arithmetic] and arithmetic not in builds
    # ... and a module in which four tests take a walk unmarked, each in its own way:
    module = textwrap.dedent('''
        def run(chooser): ...
        def drawn(): ...
        def walk(): return run(drawn())
        def walked(): return walk()
        def replay(names): return run(lambda step: names[step])
        def walking_elsewhere(): ...
        @walks
        def test_marked(): walked()
        @pytest.mark.soak
        def test_marked_in_full(): walked()
        def test_replays_what_is_given(): replay('a b')
        def test_looks_at_what_is_drawn(): drawn()
        def test_walks(): walked()
        def test_puts_what_is_drawn_through_a_world(): replay([drawn()])
        def test_walks_in_another_process(): walking_elsewhere()
        if SEEDS:
            def test_walks_where_a_seed_is_named(): walk()
    ''')
    assert unmarked_walkers(module) == [
        'test_puts_what_is_drawn_through_a_world', 'test_walks', 'test_walks_in_another_process',
        'test_walks_where_a_seed_is_named']


def test_seeds_are_named_as_whole_numbers_and_only_where_the_soak_is_on():
    """A seed that is not the fixed one is NAMED by whoever runs it (the nightly job names the
    date): whole numbers, each once. Nothing draws one. A name that is no number is refused,
    and so is a seed named where the soak is not on: the file then does not import, in any
    process, because the walks that would take it are deselected."""
    assert seeds('') == () and seeds('7') == (7,) and seeds('7,8 9') == (7, 8, 9) and seeds(' 12 , 3 ') == (12, 3)
    for asked in ('seven', '7,-8', '7.5', '7,7', 'fresh'):
        with pytest.raises(ValueError, match=SEEDS_NAMED):
            seeds(asked)
    assert SOAKING or SEEDS == ()
    # Named without the tier, the file refuses to be imported: nothing would walk them.
    environment = {**os.environ, SEEDS_NAMED: '7', 'PYTHONPATH': os.pathsep.join(
        [str(REPOSITORY / 'tests'), str(REPOSITORY)])}
    environment.pop(TIER_NAMED, None)
    child = subprocess.run([sys.executable, '-c', 'import test_execution_model_soak'], cwd=REPOSITORY,
                           env=environment, capture_output=True, text=True, timeout=240)
    assert child.returncode != 0 and 'nothing would walk them' in child.stderr


# ---------------------------------------------------------------------------
# The arithmetic of a walk
# ---------------------------------------------------------------------------

def test_a_number_is_the_first_eight_bytes_of_a_sha_256_and_nothing_else():
    """Pinned: the numbers a walk is drawn from are the same on every machine, in every process,
    under every interpreter that has SHA-256."""
    assert number(1, 'family', 'outage') == int(hashlib.sha256(b'1/family/outage').hexdigest()[:16], 16)
    assert number(FIXED, 'out-of-a-long/nominal/long-100/prompt', 0, 0, 'whose') == 791089457735461387
    assert number('a', 1) != number('a1') and number() == int(hashlib.sha256(b'').hexdigest()[:16], 16)


def test_a_seed_walks_every_family_lap_after_lap():
    """The plan of a seed: eighty walks, the families in the seed's order, lap after lap, so every
    family is walked two or three times by every seed; the n-th lap takes the n-th scenario of
    a family in the seed's order of those; and another seed is another plan."""
    for seed in (FIXED, 2, 20261212):
        planned = plan(seed)
        assert len(planned) == WALKS and all(name in SOAKED for name, _lap in planned)
        families = [SOAKED[name].family.name for name, _lap in planned]
        assert families[:len(FAMILIES)] == families[len(FAMILIES):2 * len(FAMILIES)]        # the same order, again
        assert sorted(families[:len(FAMILIES)]) == sorted(FAMILIES)
        assert set(Counter(families).values()) == {2, 3} and [lap for _name, lap in planned] == [
            index // len(FAMILIES) for index in range(WALKS)]
        for family in FAMILIES:
            mine = [name for name, _lap in planned if SOAKED[name].family.name == family]
            scenarios = {name for name, scenario in SOAKED.items() if scenario.family.name == family}
            assert len(set(mine)) == min(len(mine), len(scenarios)), family           # no scenario twice before all
    assert plan(FIXED) != plan(2) and plan(FIXED, 5) == plan(FIXED)[:5]
    assert [name for name, _lap in plan(FIXED)[:3]] == [
        'in-from-flat/nominal/flat/prompt', 'lag/nominal/long-100/position-held',
        'out-of-a-long/daily-loss/long-100/prompt']


def test_whose_turn_it_is_goes_by_the_weights_among_the_groups_that_have_a_symbol_that_applies():
    """What is drawn at a step, without a world: which group's turn it is, by ``WEIGHTS`` among
    the groups that have a symbol that applies, and then which of that group's symbols. Over
    many steps each group has its share; a group with nothing that applies has none, and the
    others share its turns; and the same step of the same walk draws the same symbol."""
    everything = ('simple.sell-40-mkt', 'protect.stp', 'fill', 'partial', 'settle', 'long-wait', 'drop',
                  'gateway-restart', 'restart')
    assert [group(name) for name in everything] == ['caller', 'caller', 'broker', 'broker', 'time', 'time', 'link',
                                                    'link', 'process']
    assert dict(WEIGHTS) == {'caller': 12, 'broker': 6, 'time': 3, 'link': 2, 'process': 1}
    choose = drawn(FIXED, 'a-scenario', 0)
    turns = Counter(group(choose(step, everything)) for step in range(2400))
    assert turns == {'caller': 1220, 'broker': 600, 'time': 276, 'link': 198, 'process': 106}
    for each, weight in WEIGHTS:
        assert abs(turns[each] - 100 * weight) < 30, each           # (2,400 steps: a hundred to a unit of weight)
    assert Counter(choose(step, everything) for step in range(2400))['protect.stp'] == 586      # half the caller's
    # With nothing of the broker's that applies, its turns are the others': in proportion.
    quiet = tuple(name for name in everything if group(name) != 'broker')
    without = Counter(group(choose(step, quiet)) for step in range(1800))
    assert without == {'caller': 1210, 'time': 283, 'link': 199, 'process': 108}                # of 18: 12, 3, 2, 1
    assert choose(7, everything) == drawn(FIXED, 'a-scenario', 0)(7, everything)
    assert [choose(step, everything) for step in range(30)] != [drawn(FIXED, 'a-scenario', 1)(step, everything)
                                                                 for step in range(30)]
    assert choose(0, ('settle',)) == 'settle'


# ---------------------------------------------------------------------------
# What is walked
# ---------------------------------------------------------------------------

def test_what_is_walked_is_every_scenario_the_catalogue_explores_and_none_is_set_aside():
    """``SOAKED`` is read off the catalogue's declarations: every scenario of tiers 1 and 2, with
    its family's alphabet and what is given, in its world, from its start, against its broker,
    with its boot interleaving, ``STEPS`` deep. One that the catalogue explores at two depths
    is one scenario here; the nightly run's own are those of tier 2 one symbol deeper, and add
    none. So no world, no start, no disposition and no family of the catalogue is left out."""
    explored_ = catalogue.scenarios(2)
    assert len(SOAKED) == 111 and len(explored_) == 121
    assert {soak_name(scenario) for scenario in catalogue.scenarios(3)} == set(SOAKED)
    for scenario in explored_:
        walked_ = SOAKED[soak_name(scenario)]
        assert dataclasses.replace(walked_, depth=scenario.depth, tier=scenario.tier,
                                   environment=scenario.environment) == scenario
        assert (walked_.depth, walked_.tier) == (STEPS, 3)
        assert walked_.environment == for_a_walk(scenario.environment)
        assert (walked_.environment == scenario.environment) == (scenario.environment.name != 'turnover-cap')
    assert set(FAMILIES) == set(catalogue.FAMILIES) and len(FAMILIES) == 29
    assert {scenario.environment.name for scenario in SOAKED.values()} == set(catalogue.WORLDS)
    assert {scenario.disposition.name for scenario in SOAKED.values()} == set(DISPOSITIONS)
    assert {scenario.zmq_start for scenario in SOAKED.values()} == {0.0, 2.0}
    assert all(name == soak_name(scenario) and name + f'/d{STEPS}' == scenario.name
               for name, scenario in SOAKED.items())
    # Nothing here is a scenario of the catalogue's own tables: a walk is no exploration.
    assert not set(SOAKED) & set(SCENARIOS)


def test_the_one_cap_that_three_symbols_cannot_reach_is_set_where_thirty_cannot():
    """The turnover cap is the one thing a world of the catalogue states about how MUCH a
    sequence does, and it states it by being out of reach: of three symbols. A walk is thirty.
    So the world a walk is taken in has the cap where a walk cannot reach it either: thirty
    of the largest order of the catalogue are worth less. Nothing else of the world differs,
    the cap is still ON (so the gate reads the day's audit trail before every open, and FN-M
    is there to be seen), and no other world is touched."""
    capped = catalogue.WORLDS['turnover-cap']
    walked_ = for_a_walk(capped)
    assert dict(capped.boot) == {'risk_limits': {CAPPED: catalogue.TURNOVER_CAP}} and catalogue.TURNOVER_CAP == 5000.0
    assert dict(walked_.boot) == {'risk_limits': {CAPPED: OUT_OF_REACH}} and OUT_OF_REACH > 0
    assert dataclasses.replace(walked_, boot=capped.boot, how=capped.how) == capped
    largest = max(catalogue.QUANTITIES) * max(instrument.price for instrument in catalogue.INSTRUMENTS.values())
    assert STEPS * largest == 90_000.0 < OUT_OF_REACH                   # no walk can open that much in a day
    assert 6 * 100 * X.price > catalogue.TURNOVER_CAP                   # ... and six plain opens pass the catalogue's
    assert all(for_a_walk(world) is world for name, world in catalogue.WORLDS.items() if name != 'turnover-cap')
    assert sorted({soak_name(scenario) for scenario in catalogue.scenarios(2)
                   if SOAKED[soak_name(scenario)].environment != scenario.environment}) == [
        'turnover/turnover-cap/flat/prompt']


def test_what_the_soak_adds_to_every_alphabet_is_the_link_the_process_time_and_the_market():
    """``ADDED``, read off the catalogue's events by their party and class: every one that takes
    the link away, restarts the process or lets time pass, and the two in which the market
    trades. Nothing else of the broker's is added: an acknowledgement, a rejection, a cancel's
    confirmation are in a walk where its scenario's own alphabet has them."""
    assert ADDED == ('fill', 'partial', 'drop', 'offline.fill', 'offline.cancelled', 'settle', 'long-wait',
                     'restart', 'gateway-restart')
    assert {group(name) for name in ADDED} == {'broker', 'link', 'time', 'process'}
    assert [name for name in EVENTS if group(name) in ('link', 'time', 'process')] == [
        'drop', 'offline.fill', 'offline.cancelled', 'settle', 'long-wait', 'restart', 'gateway-restart']
    assert [name for name in EVENTS if name not in ADDED] == [
        'ack', 'cancelled', 'cancel-refused', 'reject-201', 'reject-321', 'reject-10052', 'reject-next-201',
        'reject-next-321', 'blank-status', 'positions', 'fill-during-cancel']
    for scenario in SOAKED.values():
        symbols = alphabet(scenario)
        assert symbols[:len(scenario.alphabet)] == scenario.alphabet and set(ADDED) <= set(symbols)
        assert len(set(symbols)) == len(symbols) and all(named(name) for name in symbols)
    # Something always applies: time passes in every world, and a process can always be restarted.
    assert {'settle', 'long-wait', 'restart'} <= set(ADDED)
    # ONE family is walked with pacing on, and it is the one about the link and the process.
    assert [name for name, scenario in SOAKED.items() if paced(scenario)] == [
        'link-and-process/nominal/long-100/prompt', 'link-and-process/no-gate/long-100/prompt']


# ---------------------------------------------------------------------------
# A walk, a sequence replayed, and what stands made short and printed
# ---------------------------------------------------------------------------

def test_a_sequence_replayed_is_the_walk_it_was_and_a_symbol_that_does_not_apply_is_no_sequence():
    """A walk is its scenario and its symbols: replayed by name it is the same walk, to the
    digest, the trail, the judgments and every count (so the body of a pinned test, which is a
    scenario and symbols, is the walk that was printed). A walk taken twice is the same walk.
    And a sequence in which a symbol does not apply when its turn comes is refused by name,
    with that symbol as the one it was at.

    On a sequence that is GIVEN, symbol for symbol: nothing here is drawn. (What is drawn
    depends on the seed and on the catalogue's alphabets, and may gate nothing in the default
    suite. That a DRAWN walk replayed by its symbols is the walk it was is a test of the tier.)"""
    name = 'out-of-a-long/nominal/long-100/prompt'
    given = 'approve.sell-100-mkt retry simple.sell-40-mkt long-wait drop settle restart cancel.oldest'.split()
    first = run(SOAKED[name], lambda step, _applying: given[step], len(given), pinned=PINNED)
    again = run(SOAKED[name], lambda step, applying: [each for each in applying if each == given[step]][0],
                len(given), pinned=PINNED)
    assert first == again and first.names == tuple(given) and first.stands == () and first.ended == ''
    assert replay(name, given, pinned=PINNED) == first
    assert replay(name, ' '.join(given), pinned=PINNED) == first == replay(
        name, '\n    '.join(given) + '\n', pinned=PINNED)
    assert first.judged > 8 and len(first.digest) == 64 and [what for what, _count in first.counts] == list(COUNTED)
    assert len(first.trail) == len(given) + 2 == len(set(first.trail))             # what is given, each symbol, the end
    assert all(len(mark) == MARK and int(mark, 16) >= 0 for mark in first.trail)
    with pytest.raises(NotASequence,
                       match=re.escape(f'{name}: fill (at the start): it does not apply there')) as refused:
        replay(name, 'fill')
    assert (refused.value.scenario, refused.value.names, refused.value.performing) == (name, (), 'fill')
    with pytest.raises(NotASequence,
                       match=re.escape('fill (after simple.sell-40-mkt > fill): it does not apply there')) as refused:
        replay(name, 'simple.sell-40-mkt fill fill')
    assert (refused.value.names, refused.value.performing) == (('simple.sell-40-mkt', 'fill'), 'fill')
    assert faulting(refused.value) == (name, ('simple.sell-40-mkt', 'fill', 'fill')) and World.current is None


def test_the_start_up_reconciliation_runs_in_every_world_of_this_file_once_a_process(monkeypatch):
    """THE START-UP RECONCILIATION (the design's fake 10: left out of tiers 1 and 2, run in the
    boot test and in tier 3). ``run`` builds every world with it on, a replay's in the default
    suite as a walk's in the tier; and what production does with it is pinned here on
    sequences whose every number is known. It runs ONCE A PROCESS, eight seconds after that
    process's first connect: not in a world that lasts seven; in the eighth second; again
    after a restart, eight seconds into the new process; never for a process that was ended
    before its eighth second; and not again when the link drops and production's loop
    reconnects. What a walk keeps of it is the count. And what it changes for the order path
    is shown where it shows: against a broker that holds its acknowledgements back, its
    listing of the open orders acknowledges them.

    Counted by one tap, which goes in through the world's ``Runtime`` after the three the
    judge's observer puts there, records and alters nothing, and is gone with the world."""
    name = 'out-of-a-long/nominal/long-100/prompt'
    real, tapped, built = Runtime.tap, [], []

    def tapping(self, owner, method, **how):
        tapped.append((self._owner_name(owner), method, sorted(how)))
        return real(self, owner, method, **how)

    class Seen(Scene):
        def __init__(self, *args, **boot):
            built.append(boot.get('reconcile'))
            super().__init__(*args, **boot)
    monkeypatch.setattr(Runtime, 'tap', tapping)
    monkeypatch.setattr(sys.modules[__name__], 'Scene', Seen)
    before = Trader.__dict__['reconcile_with_broker']

    def reconciliations(names: str) -> int:
        found = replay(name, names, pinned=PINNED)
        assert found.stands == ()
        return found.count('reconciliations')
    # (A sequence is its symbols and the second that ends it: six seconds and one are seven.)
    assert reconciliations('settle settle settle settle settle settle') == 0
    assert reconciliations('settle settle settle settle settle settle settle') == 1
    assert reconciliations('long-wait') == 1 and reconciliations('long-wait long-wait') == 1
    assert reconciliations('restart long-wait') == 1                    # the first process ended before its eighth
    assert reconciliations('long-wait restart long-wait') == 2          # ... and here both lived to theirs
    assert reconciliations('long-wait drop long-wait') == 1             # a reconnection is no new process
    # NOT ON THE ORDER PATH, and not without effect on what the order path knows. Where the broker HOLDS its
    # acknowledgements back, the reconciliation's listing of the open orders IS one: the gateway lists the
    # order as Submitted, and from the eighth second of a process on, the order is no longer one the broker
    # has not acknowledged (there is nothing left for the broker to acknowledge late).
    held = 'slow-broker/nominal/long-100/ack-held'
    assert replay(held, 'simple.sell-40-mkt settle ack', pinned=PINNED).count('late answers') == 1
    with pytest.raises(NotASequence, match=re.escape('ack (after simple.sell-40-mkt > long-wait): it does not')):
        replay(held, 'simple.sell-40-mkt long-wait ack', pinned=PINNED)
    assert built == [True] * 9 and RECONCILES_AFTER == 8.0
    # Every pass-through in the world of a walk is one the model declares, and one more: this file's, last.
    declared = {(entry.owner, entry.name) for entry in REPLACED + observe.TAPS if entry.design == 'tap'}
    each_world = len(tapped) // 9
    assert len(tapped) == 9 * each_world and each_world > len(observe.TAPS) + 1
    for taps in (tapped[at:at + each_world] for at in range(0, len(tapped), each_world)):
        assert taps[-1] == ('trader.trading.trading_runtime.Trader', 'reconcile_with_broker', ['after'])
        assert [(owner, method) for owner, method, _how in taps[-4:-1]] == [
            (entry.owner, entry.name) for entry in observe.TAPS]
        assert {(owner, method) for owner, method, _how in taps[:-1]} <= declared
    assert (RECONCILIATION.owner, RECONCILIATION.name) not in declared
    assert (RECONCILIATION.owner, RECONCILIATION.name, RECONCILIATION.design, RECONCILIATION.hides) == (
        'trader.trading.trading_runtime.Trader', 'reconcile_with_broker', 'tap', 'Nothing.')
    assert Trader.__dict__['reconcile_with_broker'] is before and World.current is None
    # Production's own words for it, where they are: eight seconds, the reconciliation, and since 2026-12-29 the one read of
    # the unsettled reservations, which fills an empty cache and sends nothing (tests/test_pulse_counts_blocking_reservations.py).
    tree = ast.parse(Path(sys.modules[Trader.__module__].__file__).read_text())
    (delayed,) = [node for node in ast.walk(tree)
                  if isinstance(node, ast.AsyncFunctionDef) and node.name == '_delayed_reconcile']
    assert [ast.unparse(node.value) for node in sorted((node for node in ast.walk(delayed) if isinstance(node, ast.Await)), key=lambda node: node.lineno)] == [
        f'asyncio.sleep({RECONCILES_AFTER:g})', 'self.reconcile_with_broker()', 'self._read_reservations_after_the_start()']


def test_no_walk_begins_in_the_last_half_minute_of_a_day(monkeypatch):
    """The date is real in the model, and no world may cross a change of it (what it saw would be
    void, and its walk a fault of the harness). A world keeps five seconds from midnight, which
    is enough for a sequence of three symbols; a walk asks the model's own wait for half a
    minute before it builds its world, and for nothing else of the wall clock."""
    asked = []
    monkeypatch.setattr(sys.modules[__name__], 'wait_out_midnight', lambda margin: asked.append(margin) or 0.0)
    found = replay('out-of-a-long/nominal/long-100/prompt', 'settle', pinned=PINNED)
    assert asked == [WALK_MARGIN] and found.stands == () and found.names == ('settle',)
    assert WALK_MARGIN == 30.0 > World.MIDNIGHT_MARGIN == 5.0
    # ... and this file imports no clock of its own, and nothing that draws without a seed.
    modules = set()
    for node in ast.walk(ast.parse(Path(__file__).read_text())):
        if isinstance(node, ast.Import):
            modules.update(alias.name.split('.')[0] for alias in node.names)
        elif isinstance(node, ast.ImportFrom):
            modules.add((node.module or '').split('.')[0])
    assert 'hashlib' in modules and not modules & {'time', 'datetime', 'random', 'secrets', 'uuid'}


def test_a_walk_counts_what_the_tier_is_for():
    """``COUNTED``, on a sequence whose every number is known: an exit that fills while nobody is
    connected, a request made while the link is down, production's own loop getting through
    in the minute that follows, a restart, and a gateway restart, after which the loop gets
    through again in the two seconds its first backoff takes (the second of the sequence, and
    the second that ends it)."""
    found = replay('out-of-a-long/nominal/long-100/prompt',
                   'simple.sell-40-mkt drop fill simple.sell-40-mkt long-wait restart gateway-restart settle',
                   pinned=PINNED)
    assert dict(found.counts) == {'orders': 1, 'fills': 1, 'drops': 2, 'reconnects': 2, 'restarts': 1,
                                  'late answers': 0, 'to-markets': 0, 'outage events': 1, 'outage calls': 1,
                                  'reconciliations': 1, 'replacements': 0, 'connected calls': 1}
    assert found.stands == () and dict(found.answered) == {'FN-I': 1}
    # Late answers: what a broker that is 0.3 s late with a cancel sends, and what one that holds its
    # acknowledgements back is made to deliver. And a conversion: one that is ASKED and places its
    # replacement, and one that is asked and places nothing (the broker holds the cancel's confirmation
    # back, and production's five seconds run out with the limit order still working).
    late = replay('conversions/nominal/long-100/cancel-late', 'simple.sell-100-lmt to-market settle', pinned=PINNED)
    assert (late.count('late answers'), late.count('to-markets'), late.count('replacements'),
            late.count('orders')) == (1, 1, 1, 2)
    unconfirmed = replay('conversions/nominal/long-100/cancel-held', 'simple.sell-100-lmt to-market settle',
                         pinned=PINNED)
    assert (unconfirmed.count('to-markets'), unconfirmed.count('replacements'),
            unconfirmed.count('orders')) == (1, 0, 1)
    held = replay('slow-broker/nominal/long-100/ack-held', 'simple.sell-40-mkt ack', pinned=PINNED)
    assert held.count('late answers') == 1 and held.stands == late.stands == unconfirmed.stands == ()
    assert (late.count('connected calls'), late.count('outage calls')) == (2, 0)


def test_thirty_seconds_after_a_restart_with_slow_zmq_servers_the_replay_retry_has_repaired_the_tracker():
    """TIME, on a sequence that is given: a process restarted with slow ZMQ servers on a database
    with executions comes up with its lifecycle tracker asking for a replay (FN-T), and an
    open asked then is refused; production's replay retry runs thirty seconds on, and the
    same open, asked after a minute, is placed. The walks of a seed reach this only by luck (a
    restart there, then a wait, then an open, and no restart between): with the retry never
    scheduled the fixed seed differed from its record in one walk's digest and in nothing a
    rule could name. Here the rule names it: the second open would stand as I12, outside the
    window FN-T answers for."""
    steps: list = []
    found = replay('boot-interleavings/nominal/long-100/prompt/zmq-2s',
                   'restart simple.buy-40-mkt.y long-wait simple.buy-40-mkt.y', pinned=PINNED, judged=steps)
    assert found.stands == () and dict(found.answered) == {'FN-T': 1}
    refused, placed = [step for step in steps if step.kind == 'call' and step.action.conid == Y.conid]
    assert refused.said() == [('I12', 'unplaced')] and not refused.received and not refused.report.ok
    assert placed.said() == [] and placed.report.ok and [wire.side for wire in placed.received
                                                         if not wire.what_if] == ['BUY']
    assert placed.at - refused.at > 60.0 > 30.0                         # the retry came in between


def test_a_start_up_read_left_unanswered_after_a_reconnection_is_asked_again_by_productions_own_loop():
    """PRODUCTION'S RECONNECT LOOP, on a sequence that is given. It was FN-AK'S GREEN NEIGHBOUR:
    a process that STARTED while the broker left a start-up read unanswered came up with its
    connect handler dead, and nothing tried again (FN-AK, closed: the next test). A
    RECONNECTION always was another matter:
    the reconnect loop awaits the handler itself, the handler's failure is the loop's to
    catch, and the loop comes round again after its next backoff, and again. So here, in the
    two worlds where a read goes unanswered: the socket drops, and two minutes pass. Nothing
    stands (nothing was swallowed: no task died with nobody awaiting it), no finding answers
    for anything, the link is back, and the broker was asked for the read it leaves unanswered at
    12, 46 and 84 seconds: two seconds of backoff and the ten ib_async's own sync gives a
    new connection, then production's handler, thirty seconds a read, with four and eight
    seconds of backoff between its failures. (The positions are asked for at 2 s as well: by
    ib_async's own sync.)

    The walks of a seed reach this only by luck: a drop in one of the two worlds, and time
    enough after it. As its record stood on 2026-12-12, the fixed seed's three walks in those
    worlds (29, 58 and 68) reconnect not once, and two defects seeded into the loop passed
    every test of this file. The handler no longer awaited by the loop: it then dies as a task
    nobody awaits, as it did at a boot until BUG-69, which is I11 at the first minute with no
    finding's shape. And the loop giving up after its first failed
    attempt: the read is then asked for once. The loop itself is held where the world is
    (``tests/test_execution_model_world.py``: a sync that fails after a reconnect is retried
    by the production reconnect loop, and the loop backs off as production does); what is
    held HERE is that the specification has nothing to say of it in a walk's own world,
    the reconciliation running."""
    for scenario, read, asked_at in (
            ('in-from-flat/open-orders-unanswered/flat/prompt', 'REQ_ALL_OPEN_ORDERS', [12.0, 46.0, 84.0]),
            ('in-from-flat/positions-unanswered/flat/prompt', 'REQ_POSITIONS', [2.0, 12.0, 46.0, 84.0])):
        kept: list = []
        found = replay(scenario, 'drop long-wait long-wait', pinned=PINNED, lines=kept)
        assert found.stands == () and found.answered == (), scenario
        assert (found.count('drops'), found.count('reconnects'), found.count('restarts')) == (1, 1, 0), scenario
        assert [where for where, _mark, _judged, _carried in kept] == [
            'what is given', 'drop', 'long-wait', 'long-wait', 'the end']
        after_the_drop = [line.split() for _where, _mark, _judged, carried in kept[1:] for line in carried]
        assert [float(at) for at, way, _session, message, *_fields in after_the_drop
                if (way, message) == ('>', read)] == pytest.approx(asked_at), scenario
        assert READ_WAIT == 30.0 and [12.0 + READ_WAIT + 4.0, 46.0 + READ_WAIT + 8.0] == asked_at[-2:]
    assert World.current is None


def test_a_process_that_starts_while_a_read_goes_unanswered_runs_its_setup_again():
    """What FN-AK was, as it is now (BUG-69, commit d6be2b3f; the owner's decision 17a). The two
    sequences that showed it: a process STARTS while the broker leaves the open-orders, or
    the positions, request unanswered. The setup of that first connect does not complete.
    Production no longer lets it die in a task nobody awaits: nothing is swallowed, nothing
    stands with no finding answering for anything, and its own reconnect path asks the
    broker for the read again, after the thirty seconds a read is given and its backoff."""
    for scenario, read in (('in-from-flat/open-orders-unanswered/flat/prompt', 'REQ_ALL_OPEN_ORDERS'),
                           ('in-from-flat/positions-unanswered/flat/prompt', 'REQ_POSITIONS')):
        kept: list = []
        found = replay(scenario, 'restart long-wait long-wait', pinned=(), lines=kept)
        assert found.stands == () and found.answered == (), (scenario, what_stands(found))
        assert found.count('restarts') == 1, scenario
        after_the_restart = [line.split() for where, _mark, _judged, carried in kept if where != 'what is given'
                             for line in carried]
        asked = [float(at) for at, way, _session, message, *_fields in after_the_restart
                 if (way, message) == ('>', read)]
        assert len(asked) >= 3, (scenario, asked)                 # by the boot, and again by the loop, and again
    assert World.current is None


# What the unit that closed FN-AK made worse for an exit, in a walk's own world: (which way; the scenario; the
# sequence; the one verdict that stands with nobody answering; who answers for it in the soak's register; the
# sequence of the pinned sequences' file that pins it as a finding against the unit).
AGAINST_THE_UNIT = (
    ('the link is down', 'out-of-a-long/open-orders-unanswered/long-100/prompt', 'restart simple.sell-40-mkt',
     'I3/final SIMX cover=100 owed=40 position=100 reducing=40 | failed not-submitted REJECTED', 'FN-I',
     'test_fn_i_an_exit_asked_while_production_reconnects_to_run_its_setup_again_is_not_refused_for_good'),
    ('no position read', 'out-of-a-long/positions-unanswered/long-100/prompt', 'restart long-wait simple.sell-40-mkt',
     'I3/final SIMX cover=100 owed=40 position=100 reducing=40 | failed not-submitted REJECTED', 'FN-A',
     'test_fn_v_a_close_asked_while_the_first_setup_is_owed_is_not_refused_for_good_as_an_open'),
)
PINNED_SEQUENCES = REPOSITORY / 'tests' / 'invariants' / 'test_execution_path.py'


def _the_process_alone(step, record):
    """The newest restart of a record before ``step``, where nothing but the PROCESS has taken the
    link away since: no step after it is the broker's or the network's doing to the link (a
    dropped socket, something that happens while it is down, a gateway that is restarted).
    None where there is no such restart."""
    newest = None
    for each in record:
        if each is step:
            break
        if each.kind == 'restart':
            newest = each
        elif each.kind == 'event':
            symbol = each.name.partition(':')[0]
            if symbol in EVENTS and group(symbol) == 'link':
                newest = None
    return newest


def owed_setup(verdict, step, record) -> str:
    """WHICH OF THE TWO WAYS of ``AGAINST_THE_UNIT`` a verdict is: 'the link is down', 'no position
    read', or '' for neither. NOT a predicate of the register (no finding answers by it): a
    DETECTOR, for the one thing the register's predicates cannot say of a verdict that FN-I or
    FN-A answers for, which is why the link was down or why no position had been reported.
    It reads the record of the steps before: a reduction refused for good, in a call that
    began after a restart since which nothing but the process took the link away; and either
    the link was down with the position read (production was reconnecting to run its setup
    again), or the link was up and the position has not been reported since the process
    started, with nothing traded meanwhile. (After a drop, or with a fill since the restart,
    it is FN-I's or FN-A's own case, and this says ''.)"""
    if (verdict.rule, verdict.clause) != ('I3', 'final') or step.kind != 'call':
        return ''
    started = _the_process_alone(step, record)
    if started is None:
        return ''
    conid, view = step.action.conid, step.before
    read = same(view.reported[conid], view.truth[conid])
    if not view.session_up:
        return 'the link is down' if read and not step.received else ''
    if (not read and same(started.after.reported[conid], view.reported[conid])
            and same(started.after.truth[conid], view.truth[conid])):
        return 'no position read'
    return ''


def test_an_exit_asked_while_a_first_setup_is_owed_is_refused_for_good_and_two_older_findings_answer_for_it():
    """WHAT BUG-69 (commit d6be2b3f) MADE WORSE FOR AN EXIT, in a walk's own world, and WHO ANSWERS
    FOR IT. A process starts while the broker leaves a start-up read unanswered, 100 held, and
    a close of 40 is asked: at once, where it is the open-orders request (the link is down:
    production is reconnecting to run its setup again); a minute on, where it is the positions
    request (the link is up, the setup is owed, and no position has been read). Each close is
    refused with nothing sent and journaled REJECTED: with nobody answering, the
    specification's one verdict stands, to the number. Before the unit both were placed.

    And in the soak's register an OLDER finding answers for each, FN-I for the first and FN-A
    for the second: the record of a step does not say why the link is down, or why no position
    was reported. So this test is where it is on record that those two ids carry the unit's
    refusals in a walk; each way is pinned, as a finding against the unit, by a strict xfail of
    the pinned sequences' file that names it. (A fix fails this test and both of those.) The
    same close asked once the link is back, the setup still owed and the position read, is
    placed: the first way is the reconnection's own seconds and no longer."""
    pins = PINNED_SEQUENCES.read_text()
    for way, scenario, names, line, answers, pinned_as in AGAINST_THE_UNIT:
        steps: list = []
        bare = replay(scenario, names, pinned=(), judged=steps)
        assert [pin for _place, _kind, pin, _shaped in bare.stands] == [line], (way, what_stands(bare))
        close = [step for step in steps if step.kind == 'call'][-1]
        assert not close.report.ok and close.report.not_submitted and close.report.final and not close.received, way
        assert close.before.session_up == (way == 'no position read'), way
        assert (close.before.reported[X.conid] == close.before.truth[X.conid] == 100.0) == (way == 'the link is down')
        judged = replay(scenario, names, pinned=PINNED)
        assert judged.stands == () and judged.answered == ((answers, 1),), (way, judged.answered)
        assert f'def {pinned_as}():' in pins and 'BUG-69, commit d6be2b3f' in pins, way
        # ... and the detector that reads the steps before says which of the two ways it is. It says nothing
        # where the position has traded since the process started: that is FN-A as it was found (a position
        # report that is behind a fill), whatever restarted before it.
        (verdict,) = close.verdicts
        assert owed_setup(verdict, close, steps[:close.number]) == way
        if way == 'no position read':
            (restarted,) = [each for each in steps if each.kind == 'restart']
            traded = dataclasses.replace(restarted, after=dataclasses.replace(
                restarted.after, truth={**restarted.after.truth, X.conid: 60.0}))
            assert owed_setup(verdict, close, [traded if each is restarted else each
                                               for each in steps[:close.number]]) == ''
    later = replay('out-of-a-long/open-orders-unanswered/long-100/prompt', 'restart long-wait simple.sell-40-mkt',
                   pinned=())
    assert later.stands == () and later.count('orders') == 1
    # Nor does it say anything of FN-I as it was found: an exit asked after the BROKER dropped the socket (a
    # restart before the drop changes nothing: the link was taken away since).
    steps = []
    found = replay('out-of-a-long/nominal/long-100/prompt', 'restart drop simple.sell-40-mkt', pinned=PINNED,
                   judged=steps)
    ((refused, verdict),) = [(step, verdict) for step in steps for who, verdict in step.attributed if who == 'FN-I']
    assert found.stands == () and (verdict.rule, verdict.clause) == ('I3', 'final')
    assert not refused.before.session_up and owed_setup(verdict, refused, steps[:refused.number]) == ''
    assert World.current is None


# The walk that showed the soak's further shape of FN-L, and the walk that shows it since W1. (The owner's answer A
# of 2026-12-16, "Wait 2 s, then as today", as the unit was revised to his answers of 2026-12-18: before the order
# lock an order waits for the position report of a fill of its own, at most until the bound after that fill:
# three seconds since his decision of 2026-12-19, the two of the answer until then.)
# The first is against a broker whose position report is half a second behind its fill: every order of it now
# waits for its report, none is read on a position that is behind, and no flip is left in it. The second is
# against the broker that HOLDS the position report back (`positions` delivers what it holds): the short is opened
# on a report that never came, its report is delivered, a direct order crosses it, 40 of that fill, and the same
# direct order is asked again and waits until the three seconds after that fill are up, for a report that is not
# coming. That is the flip the test was written for.
FLIP_AS_IT_WAS_FOUND = ('lag/nominal/long-100/position-late',
                        'approve.sell-100-mkt fill simple.sell-40-mkt offline.fill simple.buy-100-mkt partial '
                        'simple.buy-100-mkt')
FLIP_ON_A_REPORT_THAT_DOES_NOT_COME = ('lag/nominal/long-100/position-held',
                                       'approve.sell-100-mkt fill simple.sell-40-mkt fill positions '
                                       'simple.buy-100-mkt partial simple.buy-100-mkt')
THE_BOUND = 3.0                 # Trader.POSITION_PICTURE_WAIT_S: seconds of the world's clock, from the latest own fill
#                                 (2.0 until the owner's decision of 2026-12-19)


def took(steps, step) -> float:
    """The seconds of the world's clock a judged step took: since the step before it was judged."""
    return round(step.at - steps[step.number - 2].at, 6)


def test_a_direct_flip_as_reported_names_what_it_cancelled():
    """What the soak's further shape of FN-L was, as it is now (BUG-55, commit cf00564f). Between
    a fill and the position report that reflects it a direct order that only opens crosses
    the REPORTED position: both halves are placed, and the caller's working orders are
    cancelled for a reduction that reduces nothing. That is still so, and still FN-A's (the
    request is read against the position that was reported: two verdicts of I8), WHERE THE
    REPORT DOES NOT COME INSIDE THE BOUND AFTER THE FILL (W1: three seconds): the walk is against the
    broker that holds its position report back, and the flip is placed when the bound after
    the fill is up. What is closed is the third verdict: the answer now NAMES the orders it
    cancelled.

    And the walk in which it was found, against a broker whose report is half a second
    behind, has no flip in it any more: every order of it waits for its report, the last is
    one opening order that cancels nothing, and nothing is said on any register."""
    scenario, names = FLIP_ON_A_REPORT_THAT_DOES_NOT_COME
    steps: list = []
    found = replay(scenario, names, pinned=explored.PINNED, judged=steps)
    assert found.kinds() == ('I8/unneeded', 'I8/unneeded'), what_stands(found)
    flip = [step for step in steps if step.kind == 'call'][-1]
    conid = flip.action.conid
    assert (flip.action.kind, flip.action.side, flip.action.qty) == ('simple', 'BUY', 100.0)
    # Nothing is held, the report says 40 short, and the caller's two orders of the flip before are working.
    assert (flip.before.truth[conid], flip.before.reported[conid]) == (0.0, -40.0)
    working = [order for order in flip.before.orders if not order.done]
    assert sorted(order.qty for order in working) == [40.0, 60.0] and {order.side for order in working} == {'BUY'}
    assert flip.report.ok and len(flip.report.order_ids) == 2
    assert flip.report.disclosed and set(flip.report.disclosed) == set(flip.evidence.cancels) == {
        order.order_id for order in working}
    # It waited first, until the bound after the fill was up (its caller arrived 0.05 s after the fill), and then
    # a tenth of a second for its quote, and for the two cancels; and the report had not come: the same position
    # was reported when it was judged.
    assert took(steps, flip) == round(THE_BOUND - World.GAP + 0.2, 6) and flip.after.reported[conid] == -40.0
    assert replay(scenario, names, pinned=PINNED).stands == ()
    # ... and the walk it was found in: no verdict with nobody answering, and the last order is no flip.
    scenario, names = FLIP_AS_IT_WAS_FOUND
    steps = []
    bare = replay(scenario, names, pinned=(), judged=steps)
    assert bare.stands == () and [verdict for step in steps for verdict in step.verdicts] == []
    last = [step for step in steps if step.kind == 'call'][-1]
    assert last.report.ok and len(last.report.order_ids) == 1 and last.evidence.cancels == ()
    assert (last.before.truth[conid], last.before.reported[conid], last.after.reported[conid]) == (0.0, -40.0, 0.0)
    assert World.current is None


def test_an_order_asked_after_a_fill_waits_for_its_position_report_and_none_of_the_walk_is_read_on_one_that_is_behind():
    """What the soak's fourth way an order is read on the report was (FN-A, further: "the position
    report that lands while the call runs is behind as well"), as it is SINCE W1 (the owner's
    answer A of 2026-12-16, as the unit was revised to his answers of 2026-12-18). The walk is
    the one it was found in, against a broker whose position report is half a second behind
    its fill.

    Until D41 (BUG-66, commit c7c5c6b8) the direct exit at its end waited a tenth of a second
    for a quote, a report that was one fill behind landed in it, and the exit took its room
    from THAT position (two verdicts of I2, which only the soak's register answered for).
    From D41 until W1 it waited for nothing and was read on the report as it stood when it
    was asked. Now every order of the walk that follows a fill WAITS for that fill's report,
    before the order lock, and is read on a position that is true: the approved exit of 100
    after the buy goes out with 160 reported, the second one crosses the 60 that are left
    (60 to close, 40 to open, as approved), and when the direct exit of 40 is asked nothing
    is behind: it waits for nothing, takes the place of the two orders that are working and
    NAMES them, and what can sell is the 40. Nothing stands on any register, and nothing is
    said at all.

    (A report that is one fill behind is not in this walk. Where two fills come before the
    first one's report the unit as it was first built ended the wait on that report; the
    revision waits for the size both fills explain. ``tests/test_execution_reach.py`` holds
    it.)"""
    names = ('simple.sell-40-mkt fill settle simple.buy-100-mkt fill approve.sell-100-mkt fill approve.sell-100-mkt '
             'simple.sell-40-mkt')
    steps: list = []
    found = replay('lag/nominal/long-100/position-late', names, pinned=(), judged=steps)
    assert found.stands == () and [verdict for step in steps for verdict in step.verdicts] == [], what_stands(found)
    calls = [step for step in steps if step.kind == 'call']
    conid = calls[-1].action.conid
    # The two approved exits were each ASKED with the report of the fill before them behind, waited for it (0.45 s
    # of the world's clock; the second a tenth more, for the quote its opening part is valued on), and were over
    # with the true position reported.
    first_exit, second_exit, exit_ = calls[-3:]
    assert (first_exit.before.truth[conid], first_exit.before.reported[conid], first_exit.after.reported[conid]) == (
        160.0, 60.0, 160.0)
    assert (second_exit.before.truth[conid], second_exit.before.reported[conid], second_exit.after.reported[conid]) == (
        60.0, 160.0, 60.0)
    assert (took(steps, first_exit), took(steps, second_exit)) == (0.45, 0.55)
    assert [(wire.side, shares(wire), wire.order_type) for wire in first_exit.received if not wire.what_if] == [
        ('SELL', 100.0, 'MKT')]
    assert [(wire.side, shares(wire), wire.order_type) for wire in second_exit.received if not wire.what_if] == [
        ('SELL', 60.0, 'MKT'), ('SELL', 40.0, 'MKT')]
    # The direct exit: nothing is behind when it is asked, and it waits for no report and no quote.
    assert (exit_.action.kind, exit_.action.side, exit_.action.qty) == ('simple', 'SELL', 40.0)
    assert (exit_.before.truth[conid], exit_.before.reported[conid]) == (60.0, 60.0)
    working = [order for order in exit_.before.orders if not order.done]
    assert sorted(order.qty for order in working) == [40.0, 60.0] and {order.side for order in working} == {'SELL'}
    assert [(wire.side, shares(wire), wire.order_type) for wire in exit_.received] == [('SELL', 40.0, 'MKT')]
    assert exit_.report.ok and len(exit_.report.order_ids) == 1 and took(steps, exit_) == 0.1
    # The two working orders were asked back for it, and the answer names both.
    assert set(exit_.evidence.cancels) == {order.order_id for order in working} == set(exit_.report.disclosed)
    left_working = [order for order in exit_.after.orders if not order.done]
    assert [(order.side, order.qty) for order in left_working] == [('SELL', 40.0)]
    assert sum(left(order) for order in left_working) <= exit_.after.truth[conid] == 60.0
    assert replay('lag/nominal/long-100/position-late', names, pinned=PINNED).stands == ()
    assert World.current is None


class _Stood(NamedTuple):
    stands: tuple


def test_a_walk_in_which_something_stands_is_made_short_one_symbol_at_a_time(monkeypatch):
    """``minimized``, on sequences of letters and two rules that are known: a verdict of one kind
    stands at 'c' wherever an 'a' came before it, one of another kind where an 'a' and a 'y'
    did; and a 'y' straight after an 'x' is no sequence. What is left of the first is the 'a'
    and the 'c': everything after the 'c' went at once, without a replay, and then one symbol
    at a time from the last. A candidate that is no sequence is passed over, so a symbol that
    keeps two others apart stays until one of them has gone. And the search stops at its
    budget, with the shortest it has."""
    replayed = []

    def stood(scenario, names, *, pinned=()):
        names = tuple(names)
        replayed.append(names)
        if any(pair == ('x', 'y') for pair in zip(names, names[1:])):
            raise NotASequence('y does not apply after x')
        at = next((index for index, name in enumerate(names) if name == 'c' and 'a' in names[:index]), None)
        if at is None:
            return _Stood(())
        return _Stood(((at, 'I3/final', 'a pin', ''),) + ((at, 'I8/unneeded', 'a pin', ''),) * ('y' in names[:at]))
    monkeypatch.setattr(sys.modules[__name__], 'replay', stood)
    assert minimized('s', 'p a q b r c t u', 'I3/final') == (('a', 'c'), 9)
    assert replayed[0] == tuple('paqbrctu') and replayed[1] == tuple('paqbr')         # the tail went with no replay
    assert all(len(names) <= 5 for names in replayed[1:])
    del replayed[:]
    assert minimized('s', 'a x q y c', 'I8/unneeded') == (('a', 'y', 'c'), 13)
    assert ('a', 'x', 'y', 'c') in replayed                                             # tried, and no sequence
    assert minimized('s', 'p a q b r c', 'I3/final', replays=3) == (('p', 'a', 'q', 'b', 'c'), 3)
    assert minimized('s', 'a c', 'I3/final') == (('a', 'c'), 3)
    with pytest.raises(SoakError, match='no verdict of I2/now stands in a > c'):
        minimized('s', 'a c', 'I2/now')
    with pytest.raises(SoakError, match='no verdict of I3/final stands in c > a'):
        minimized('s', 'c a', 'I3/final')


def a_fault(kind: type, scenario: str, names: Sequence[str], performing: str, said: str) -> BaseException:
    """An exception as ``run`` raises it of a sequence the harness cannot take: it says in which
    scenario, after which symbols and at which, and carries all three."""
    fault = kind(f'{scenario}: {_whereabouts(names, performing)}: {said}')
    fault.scenario, fault.names, fault.performing = scenario, tuple(names), performing
    return fault


def letters(kind: type = SoakError, replayed: Optional[list] = None) -> Callable:
    """A stand-in for ``replay`` on sequences of LETTERS, with no world: a verdict of I8/unneeded
    stands at 'c' wherever an 'a' and a 'g' came before it, and a 'g' straight after an 'a' is a
    sequence the harness cannot take (raised as ``run`` raises a fault, at the 'g', as a
    ``kind``). What it returns is a walk as ``replay`` returns one. ``replayed`` is handed
    every sequence it is asked for."""
    def stood(scenario, names, *, pinned=()):
        names = tuple(names.split()) if isinstance(names, str) else tuple(names)
        if replayed is not None:
            replayed.append(names)
        at = next((index for index, pair in enumerate(zip(names, names[1:])) if pair == ('a', 'g')), None)
        if at is not None:
            raise a_fault(kind, scenario, names[:at + 1], 'g', 'this world did not end clean')
        at = next((index for index, name in enumerate(names) if name == 'c' and {'a', 'g'} <= set(names[:index])), None)
        stands = () if at is None else ((at, 'I8/unneeded', 'I8/unneeded SIMX orders=1', ''),)
        return Walked(scenario, names, 'no digest', 0, (), (), stands, told='what its judge said of every step')
    return stood


def printed_functions(text: str) -> list:
    """The test functions in what a failure printed, each as its own text, in order."""
    return re.findall(r'^def test_soak_.*?^    assert played\.stands == \(\), played\.told$', text, re.M | re.S)


def commented(text: str) -> str:
    """What a printed function says in its comments (what a fault said), as one line."""
    return ' '.join(line.strip('# ') for line in text.splitlines() if line.startswith('    #'))


def test_a_candidate_the_harness_cannot_take_is_passed_over_as_one_that_is_no_sequence_is_and_is_not_lost(monkeypatch):
    """``minimized``, where taking a symbol away leaves A SEQUENCE THE HARNESS CANNOT TAKE: on
    letters (``letters``). The candidate that has lost the 'f' between an 'a' and a 'g' is one:
    a fault of the harness, raised as a ``SoakError`` or (a verdict two findings answer for) as
    ``findings.Ambiguous``. It used to end the search there, and with the search everything
    the seed was being told: its floors, the walk, every other walk. It is passed over, as a
    candidate that is no sequence is. The search goes on to the symbols before it; what is
    left is the shortest of the sequences that COULD be taken; the candidate has cost its
    replay, and counts against the budget; and it is handed on as the exception it was raised
    with, which says of which sequence (``untaken``). Only the sequence the search STARTS from
    is no candidate: where that one cannot be taken, what it raised is raised."""
    for kind in (SoakError, findings.Ambiguous):
        replayed, handed = [], []
        monkeypatch.setattr(sys.modules[__name__], 'replay', letters(kind, replayed))
        assert minimized('s', 'p a f g c t', 'I8/unneeded', untaken=handed) == (('a', 'f', 'g', 'c'), 10)
        assert replayed[0] == tuple('pafgct') and len(replayed) == 10                   # each replay is counted
        # The candidate without its 'f' was tried twice (with the 'p' before it, and without), and passed over twice:
        assert [replayed.index(names) for names in (tuple('pagc'), tuple('agc'))] == [3, 8]
        assert replayed[5] == tuple('afgc') and tuple('fgc') == replayed[-1]            # ... and the search went on
        assert [type(fault) for fault in handed] == [kind, kind]
        assert [faulting(fault) for fault in handed] == [('s', tuple('pag')), ('s', tuple('ag'))]
        assert str(handed[0]) == 's: g (after p > a): this world did not end clean'
        # Whoever asks for no list is handed none, and the search is the same search:
        assert minimized('s', 'p a f g c t', 'I8/unneeded') == (('a', 'f', 'g', 'c'), 10)
        # It has cost its replay: at a budget of four the search stops AT it, with the shortest it has.
        del handed[:]
        assert minimized('s', 'p a f g c t', 'I8/unneeded', replays=4, untaken=handed) == (tuple('pafgc'), 4)
        assert [faulting(fault) for fault in handed] == [('s', tuple('pag'))]
        # The sequence the search starts from is no candidate: it is raised, and handed to nobody.
        del handed[:]
        with pytest.raises(kind, match=re.escape('s: g (after a): this world did not end clean')) as raised:
            minimized('s', 'a g c', 'I8/unneeded', untaken=handed)
        assert (raised.value.names, raised.value.performing, handed) == (('a',), 'g', [])
        with pytest.raises(SoakError, match='no verdict of I8/unneeded stands in a > f > c'):
            minimized('s', 'a f c', 'I8/unneeded', untaken=handed)


def test_a_walk_in_which_something_stands_is_printed_whatever_making_it_short_meets(monkeypatch):
    """``as_a_pinned_test`` DOES NOT RAISE. It is called where a failure is being told, and the
    walk it is handed was taken: that walk is printed, whatever a replay of some OTHER sequence
    does. On letters (``letters``), a walk of six in which a verdict stands at its fifth:

        a candidate cannot be taken     the walk is made short all the same (to the shortest of
                                        the sequences that could be), what is printed says how
                                        many were passed over, and the FIRST of them is printed
                                        after it as a walk the harness cannot take is: a test
                                        function of the sequence that raises its fault. Run, the
                                        one fails with what stands and the other raises the fault
        the walk cannot be replayed     (every replay raises) making it short is given up: it is
                                        printed as it was walked, and says so, with what was
                                        raised as comments, where its words break nothing
        replayed, nothing stands        given up the same way: a walk replayed is not the walk
                                        it was, and that is said and not raised
        the harness itself is broken    (a replay raises what is no fault of a walk) the same
        what it was made short to       cannot be taken when it is replayed to be printed: given
                                        up, and the candidate that was passed over on the way is
                                        still printed after the walk
    """
    module = sys.modules[__name__]
    found = Walked('s', tuple('pafgct'), 'no digest', 0, (), (), ((4, 'I8/unneeded', 'I8/unneeded SIMX orders=1', ''),),
                   told='what its judge said of every step')

    def words(function: ast.FunctionDef) -> str:
        return ' '.join(ast.get_docstring(function).split())

    def comments(text: str) -> list:
        return [line.strip() for line in text.splitlines() if line.startswith('    #')]

    # A CANDIDATE cannot be taken (twice: with the 'p' before it and without).
    for kind in (SoakError, findings.Ambiguous):
        monkeypatch.setattr(module, 'replay', letters(kind))
        printed = as_a_pinned_test(found, 'seed 7 walk 3', register='REGISTER')
        bodies = printed_functions(printed)
        short, passed = ast.parse(printed).body
        assert [short.name, passed.name] == ['test_soak_seed_7_walk_3', 'test_soak_seed_7_walk_3_passed_over']
        assert [printed_symbols(body) for body in bodies] == [list('afgc'), list('pag')]
        assert words(short).startswith(
            'seed 7 walk 3: a verdict of I8/unneeded stands. 6 symbols, made short to 4 in 10 replays. Passed over '
            'on the way, because the harness could not take them: 2 of the sequences that were replayed (the first '
            'is printed after this one, as the sequence that raises its fault). What stands in it: at symbol 4 (c): ')
        assert words(passed) == (
            'seed 7 walk 3 passed over: a sequence that was replayed to make that walk short, and that the harness '
            f'could not take (the first of 2). Replayed, this sequence raises {kind.__name__} at its last symbol '
            '(g): a fault of the harness, or a verdict two findings answer for, and never a verdict that stands. '
            'What it said is in the comment.')
        assert comments(printed) == ['# s: g (after p > a): this world did not end clean']
        assert printed == bodies[0] + '\n\n\n' + bodies[1] + '\n'       # two blank lines between: as they are pasted
        assert all(len(row) <= 120 for row in printed.splitlines())
        space = {'replay': letters(kind), 'REGISTER': ()}
        exec(compile(printed, '<two pinned tests>', 'exec'), space)                     # noqa: S102 - its own text
        with pytest.raises(AssertionError, match='what its judge said of every step'):
            space[short.name]()
        with pytest.raises(kind, match='this world did not end clean'):
            space[passed.name]()

    # THE WALK ITSELF cannot be replayed: whatever is asked for, the harness cannot take it.
    def cannot(scenario, names, *, pinned=()):
        raise a_fault(SoakError, scenario, tuple(names)[:2], tuple(names)[2],
                      'it said """this""", \'\'\'that\'\'\', a \\ and\n    a line of its own')
    monkeypatch.setattr(module, 'replay', cannot)
    printed = as_a_pinned_test(found, 'seed 7 walk 4', register='REGISTER')
    (as_walked,) = ast.parse(printed).body
    assert as_walked.name == 'test_soak_seed_7_walk_4' and printed_symbols(printed) == list('pafgct')
    assert words(as_walked).startswith(
        'seed 7 walk 4: a verdict of I8/unneeded stands. As it was walked (6 symbols): making it short was given up '
        '(SoakError), and what that said is in the comment. What stands in it: at symbol 5 (c): I8/unneeded SIMX ')
    assert comments(printed) == ['# SoakError: s: f (after p > a): it said """this""", \'\'\'that\'\'\', a \\ and',
                                 '# a line of its own']
    assert len(as_walked.body) == 3 and "    ''', pinned=REGISTER)\n" in printed     # a docstring and two statements

    # REPLAYED, NOTHING STANDS in it: a walk replayed is not the walk it was. Said, and not raised.
    monkeypatch.setattr(module, 'replay', lambda scenario, names, *, pinned=(): Walked(
        scenario, tuple(names), 'no digest', 0, (), (), ()))
    printed = as_a_pinned_test(found, 'seed 7 walk 4', register='REGISTER')
    assert [function.name for function in ast.parse(printed).body] == ['test_soak_seed_7_walk_4']
    assert printed_symbols(printed) == list('pafgct') and 'given up (SoakError)' in words(ast.parse(printed).body[0])
    assert comments(printed) == ['# SoakError: s: no verdict of I8/unneeded stands in p > a > f > g > c > t']

    # THE HARNESS ITSELF is broken: what a replay raises is no fault of a walk. The walk is printed all the same.
    def broken(scenario, names, *, pinned=()):
        raise RuntimeError('a bug of the harness itself')
    monkeypatch.setattr(module, 'replay', broken)
    printed = as_a_pinned_test(found, 'seed 7 walk 4', register='REGISTER')
    assert printed_symbols(printed) == list('pafgct') and 'given up (RuntimeError)' in words(ast.parse(printed).body[0])
    assert comments(printed) == ['# RuntimeError: a bug of the harness itself']

    # WHAT IT WAS MADE SHORT TO cannot be taken when it is replayed to be printed (the second time it is asked
    # for): given up, and the candidate that was passed over on the way is printed after the walk, as before.
    asked: list = []
    again = letters()

    def once_only(scenario, names, *, pinned=()):
        asked.append(tuple(names))
        if tuple(names) == tuple('afgc') and asked.count(tuple(names)) > 1:
            raise a_fault(SoakError, scenario, tuple(names), '', 'this world did not end clean either')
        return again(scenario, names, pinned=pinned)
    monkeypatch.setattr(module, 'replay', once_only)
    printed = as_a_pinned_test(found, 'seed 7 walk 5', register='REGISTER')
    as_walked, passed = ast.parse(printed).body
    assert [as_walked.name, passed.name] == ['test_soak_seed_7_walk_5', 'test_soak_seed_7_walk_5_passed_over']
    assert [printed_symbols(body) for body in printed_functions(printed)] == [list('pafgct'), list('pag')]
    assert 'making it short was given up (SoakError)' in words(as_walked)
    assert comments(printed) == ['# SoakError: s: after a > f > g > c: this world did not end clean either',
                                 '# s: g (after p > a): this world did not end clean']
    assert 'and that the harness could not take (the first of 2). Replayed, this sequence raises' in words(passed)
    # A walk whose every verdict has a pinned finding's shape is replayed by nobody: there is nothing to make short.
    monkeypatch.setattr(module, 'replay', broken)
    shaped = dataclasses.replace(found, stands=((4, 'I8/unneeded', 'I8/unneeded SIMX orders=1', 'FN-A'),))
    assert 'one more than is on record for it in this walk' in ' '.join(
        as_a_pinned_test(shaped, 'seed 7 walk 6').split())


def test_a_walk_in_which_something_stands_is_printed_as_a_pinned_test_that_runs_and_fails():
    """THE PRINTING, on a real sequence. Judged with the exploration's register (which has no
    shape for it), a request made while the link is down after the broker has traded leaves a
    verdict standing. What is printed is a test function, whole: it parses, it names its
    scenario and its symbols one a line, its docstring says what stands and where, and RUN it
    replays the sequence through the real stack and FAILS with that verdict. The same
    function judged with the soak's register (which pins it) passes."""
    name = 'out-of-a-long/nominal/long-100/prompt'
    found = replay(name, 'simple.sell-40-mkt drop fill simple.sell-40-mkt', pinned=explored.PINNED)
    assert found.kinds() == ('I3/final',) and found.stands[0][0] == 3 and found.stands[0][3] == ''
    assert what_stands(found) == ('  at symbol 4 (simple.sell-40-mkt): I3/final SIMX cover=60 owed=40 position=60 '
                                  'reducing=40 | failed not-submitted REJECTED   [no finding has this shape]')
    printed = pinned_test(found, 'seed 7 walk 3 ' + name + ' lap 0', 'Seed 7, walk 3: a verdict of I3/final stands.',
                          register='explored.PINNED')
    assert printed.splitlines()[0] == 'def test_soak_seed_7_walk_3_out_of_a_long_nominal_long_100_prompt_lap_0():'
    assert printed.splitlines()[-1] == '    assert played.stands == (), played.told'
    assert ("    played = replay('out-of-a-long/nominal/long-100/prompt', '''\n        simple.sell-40-mkt\n"
            "        drop\n        fill\n        simple.sell-40-mkt\n    ''', pinned=explored.PINNED)\n") in printed
    assert ('    What stands in it:\n        at symbol 4 (simple.sell-40-mkt): I3/final SIMX cover=60 owed=40 '
            'position=60 reducing=40 | failed\n            not-submitted REJECTED\n') in printed
    assert 'rested on broker behaviour nobody has measured: config.request, fill.price, order.ack' in printed
    assert all(len(line) <= 120 for line in printed.splitlines())
    (function,) = ast.parse(printed).body
    assert isinstance(function, ast.FunctionDef) and ast.get_docstring(function).startswith('Seed 7, walk 3')
    space = {'replay': replay, 'explored': explored, 'PINNED': PINNED}
    exec(compile(printed, '<a pinned test>', 'exec'), space)                            # noqa: S102 - its own text
    with pytest.raises(AssertionError, match='I3 a reduction of 40 was owed and not placed'):
        space[function.name]()
    pinned_here = pinned_test(found, 'seed 7 walk 3', 'As the soak judges it.')
    assert 'pinned=PINNED)' in pinned_here
    exec(compile(pinned_here, '<a pinned test>', 'exec'), space)                        # noqa: S102
    space['test_soak_seed_7_walk_3']()                                                  # FN-I answers: it passes
    assert World.current is None


def test_a_verdict_over_what_is_on_record_stands_in_its_walk_and_is_not_made_short():
    """THE FIXED SEED'S CEILINGS, on a short sequence. A finding answers for no more than is on
    record for it in a walk: with one verdict on record the sequence is clean, and with none
    the same verdict STANDS, told as what it is (the shape of that finding, over what is on
    record). Such a walk is not made short: replayed with no ceiling, as a pinned test
    replays, nothing stands in it. It is printed as it was walked, says so, and run, passes."""
    name, names = 'out-of-a-long/nominal/long-100/prompt', 'simple.sell-40-mkt drop fill simple.sell-40-mkt'
    held = replay(name, names, pinned=PINNED, ceilings={'FN-I': 1})
    assert held.stands == () and dict(held.answered) == {'FN-I': 1}
    assert held == replay(name, names, pinned=PINNED)                   # (with no ceiling it answers for as much)
    over = replay(name, names, pinned=PINNED, ceilings={})
    assert [(kind, shaped) for _place, kind, _pin, shaped in over.stands] == [('I3/final', 'FN-I')]
    assert over.answered == () and over.digest != held.digest          # what answered is part of what was seen
    assert what_stands(over).endswith('[the shape of FN-I: more than is on record for it in this walk]')
    with pytest.raises(ValueError, match=r"a ceiling is recorded for \['FN-NOBODY'\]"):
        replay(name, names, pinned=PINNED, ceilings={'FN-NOBODY': 1})
    printed = as_a_pinned_test(over, 'seed 1 walk 99')
    said = ' '.join(printed.split())
    assert 'one more than is on record for it in this walk' in said and 'made short to' not in said
    assert printed.count('\n        simple.') == 2 and all(len(line) <= 120 for line in printed.splitlines())
    space = {'replay': replay, 'PINNED': PINNED}
    exec(compile(printed, '<a pinned test>', 'exec'), space)                            # noqa: S102 - its own text
    space['test_soak_seed_1_walk_99']()                                                 # no ceiling: nothing stands
    assert World.current is None


def printed_symbols(text: str) -> list:
    """The symbols of the sequence a printed test replays: the second argument of its one call
    of ``replay``, read off the function as Python reads it."""
    (function,) = ast.parse(text).body
    (call,) = [node for node in ast.walk(function) if isinstance(node, ast.Call) and ast.unparse(node.func) == 'replay']
    return call.args[1].value.split()


def test_a_fault_of_the_harness_is_printed_as_the_sequence_that_raises_it_and_replayed_it_raises_it():
    """A walk the harness cannot take (here: a verdict two findings answer for) is no verdict,
    and is not lost either. It is raised with its scenario, the symbols that had been
    performed and the symbol it was AT, and printed as a test function whose sequence ENDS
    WITH THAT SYMBOL. So what is printed raises the fault when it is run: the same exception,
    at the same symbol. The symbols before it alone replay clean, and name nothing: printed
    without the last, the fault would be reported as a sequence in which nothing happens.
    And once the fault is gone (here: the register has one finding fewer) the same function
    runs to its end, and asserts what every pinned test asserts."""
    greedy = Finding('FN-X', 'anything final', ('nowhere.py:1',), (
        Shape('I3', 'final', lambda verdict, step, record: True, 'any refusal for good'),))
    register = PINNED + (greedy,)
    name = 'out-of-a-long/nominal/long-100/prompt'
    with pytest.raises(findings.Ambiguous, match=r"has the shape of \['FN-I', 'FN-X'\]") as raised:
        replay(name, 'simple.sell-40-mkt drop fill simple.sell-40-mkt settle', pinned=register)
    fault = raised.value
    assert (fault.scenario, fault.names, fault.performing) == (
        name, ('simple.sell-40-mkt', 'drop', 'fill'), 'simple.sell-40-mkt')
    assert faulting(fault) == (name, ('simple.sell-40-mkt', 'drop', 'fill', 'simple.sell-40-mkt'))
    assert str(fault).startswith(f'{name}: simple.sell-40-mkt (after simple.sell-40-mkt > drop > fill): I3/final in ')
    printed = a_fault_as_a_pinned_test(fault, f'seed 7 walk 5 {name} lap 0', register='REGISTER')
    (function,) = ast.parse(printed).body
    assert function.name == 'test_soak_seed_7_walk_5_out_of_a_long_nominal_long_100_prompt_lap_0'
    assert 'this sequence raises Ambiguous at its last symbol (simple.sell-40-mkt)' in ' '.join(
        ast.get_docstring(function).split())
    assert printed_symbols(printed) == ['simple.sell-40-mkt', 'drop', 'fill', 'simple.sell-40-mkt']    # the FOURTH
    assert "    ''', pinned=REGISTER)\n    assert played.stands == (), played.told\n" in printed
    comments = [line for line in printed.splitlines() if line.startswith('    #')]
    assert comments[0].startswith(f'    # {name}: simple.sell-40-mkt (after simple.sell-40-mkt > drop > fill):')
    assert "has the shape of ['FN-I', 'FN-X']" in ' '.join(comments)
    assert all(len(line) <= 120 for line in printed.splitlines())
    space = {'replay': replay, 'REGISTER': register}
    exec(compile(printed, '<a pinned test>', 'exec'), space)                            # noqa: S102 - its own text
    with pytest.raises(findings.Ambiguous, match=r"has the shape of \['FN-I', 'FN-X'\]") as again:
        space[function.name]()
    assert (again.value.names, again.value.performing) == (fault.names, fault.performing)
    assert replay(name, fault.names, pinned=register).stands == ()      # the symbols BEFORE the fault: clean
    space['REGISTER'] = PINNED                                          # the fault is gone with the greedy finding:
    space[function.name]()                                              # the printed function runs, and passes
    assert World.current is None


def test_a_fault_between_two_symbols_is_printed_with_the_symbols_that_were_performed_and_says_where(monkeypatch):
    """A fault is not always AT a symbol. One that is raised in the second that ends a walk (or
    as its world is closed) is printed with every symbol that was performed and no other, and
    says it comes after the last; one that is raised before the first (the world could not be
    made, what is given did not apply) is printed with none. Each, replayed, raises it again.
    And whatever a fault SAID is printed as comments: quotes, backslashes and lines of its
    own break nothing of the function it is printed in."""
    name = 'out-of-a-long/nominal/long-100/prompt'
    with monkeypatch.context() as patch:
        patch.setattr(sys.modules[__name__], 'EPILOGUE', -1.0)          # the second that ends a walk cannot pass
        with pytest.raises(SoakError, match='time does not run backwards') as raised:
            replay(name, 'simple.sell-40-mkt settle', pinned=PINNED)
        ended = raised.value
        assert (ended.names, ended.performing) == (('simple.sell-40-mkt', 'settle'), '')
        assert str(ended) == f'{name}: after simple.sell-40-mkt > settle: ValueError: time does not run backwards'
        printed = a_fault_as_a_pinned_test(ended, 'seed 7 walk 6')
        assert printed_symbols(printed) == ['simple.sell-40-mkt', 'settle']
        assert 'raises SoakError after its last symbol (in the second that ends it, or as its world is closed)' in \
            ' '.join(ast.get_docstring(ast.parse(printed).body[0]).split())
        space = {'replay': replay, 'PINNED': PINNED}
        exec(compile(printed, '<a pinned test>', 'exec'), space)                        # noqa: S102 - its own text
        with pytest.raises(SoakError, match='time does not run backwards'):
            space['test_soak_seed_7_walk_6']()
    space['test_soak_seed_7_walk_6']()                                  # with a second to end it in, it passes
    with monkeypatch.context() as patch:
        def no_world(margin):
            raise RuntimeError('the clock does not move past midnight')
        patch.setattr(sys.modules[__name__], 'wait_out_midnight', no_world)
        with pytest.raises(SoakError, match='the clock does not move') as raised:
            replay(name, 'simple.sell-40-mkt settle', pinned=PINNED)
        unmade = raised.value
        assert (unmade.names, unmade.performing, faulting(unmade)) == ((), '', (name, ()))
        assert str(unmade) == f'{name}: at the start: RuntimeError: the clock does not move past midnight'
        printed = a_fault_as_a_pinned_test(unmade, 'seed 7 walk 8')
        assert printed_symbols(printed) == [] and 'raises SoakError before its first symbol (as its world is made, ' \
            'or in what is given)' in ' '.join(ast.get_docstring(ast.parse(printed).body[0]).split())
    # A world that took as long to be made as production waits before its reconciliation is a fault of that
    # kind too: a run could have gone uncounted, before the tap that counts them was there. (No world of the
    # catalogue takes so long: four virtual seconds at the most, where the ZMQ servers are slow to start.)
    with monkeypatch.context() as patch:
        patch.setattr(sys.modules[__name__], 'RECONCILES_AFTER', 0.0)
        with pytest.raises(SoakError, match='one may have run before it could be counted') as raised:
            replay(name, 'settle', pinned=PINNED)
        assert (raised.value.names, raised.value.performing) == ((), '') and str(raised.value).startswith(
            f'{name}: at the start: the world took 0 virtual seconds to be made, and a process runs its '
            f'reconciliation 0s after it connects')
    slow = replay('boot-interleavings/nominal/long-100/prompt/zmq-2s', 'settle', pinned=PINNED)
    assert slow.stands == () and SOAKED[slow.scenario].zmq_start == 2.0 < RECONCILES_AFTER / 2
    # What a fault said, whatever it said, is a comment of the function and nothing else of it.
    said = ('a scenario: a (after b): it said """this""", \'\'\'that\'\'\', a \\ and\n'
            '    a line of its own\n\nand # one more')
    made = SoakError(said)
    made.scenario, made.names, made.performing = name, ('b',), 'a'
    printed = a_fault_as_a_pinned_test(made, 'seed 7 walk 9')
    (function,) = ast.parse(printed).body
    assert printed_symbols(printed) == ['b', 'a'] and len(function.body) == 3           # a docstring and two statements
    assert [line.strip() for line in printed.splitlines() if line.startswith('    #')] == [
        '# a scenario: a (after b): it said """this""", \'\'\'that\'\'\', a \\ and', '# a line of its own',
        '# and # one more']
    wordy = SoakError('\n'.join(f'line {at}' for at in range(FAULT_LINES + 8)))
    wordy.scenario, wordy.names, wordy.performing = name, (), ''
    comments = [line.strip() for line in a_fault_as_a_pinned_test(wordy, 'seed 7 walk 10').splitlines()
                if line.startswith('    #')]
    assert comments == [f'# line {at}' for at in range(FAULT_LINES)] + ['# ... and 8 more lines']
    assert World.current is None


def test_a_seed_that_fails_is_told_its_floors_first_and_every_walk_as_the_body_of_a_pinned_test():
    """A SEED THAT FAILS, without walking one: what the walks of a seed come to (``gathered``)
    over walks that are GIVEN (two in which a verdict stands, one the harness could not take,
    the rest clean), and what the seed's test then fails with (``Soaked.told``).

    THE FLOORS COME FIRST, whatever else stands: the seed is told every floor its walks did
    not reach before it is told of any walk. (They used to be asserted only of a seed in
    which nothing stood, and no named seed has ever been one: a seed whose socket never came
    back failed for two unrelated walks and never said so.) Then every walk in which something
    stands, as a test function, whole: the first made short, the other as it was walked,
    which it says; each, run, fails with the verdict. The walk that could not be taken is a
    test function too, of the sequence that raises its fault, and did not end the seed.
    (The walks given are judged with the exploration's register, which has no shape for a
    link that is down after the broker has traded: with the soak's nothing stands in them,
    and there would be nothing to print.)"""
    name = 'out-of-a-long/nominal/long-100/prompt'
    long = 'simple.sell-40-mkt settle drop fill simple.sell-40-mkt settle'
    stood = replay(name, long, pinned=explored.PINNED)
    clean = replay(name, 'simple.sell-40-mkt settle', pinned=explored.PINNED)
    assert stood.kinds() == ('I3/final',) and clean.stands == ()
    fault = SoakError(f'{name}: settle (after simple.sell-40-mkt): RuntimeError: a world that did not end clean')
    fault.scenario, fault.names, fault.performing = name, ('simple.sell-40-mkt',), 'settle'

    def given(index: int) -> Walked:
        if index == 5:
            raise fault
        return stood if index in (3, 40) else clean
    found = gathered(7, given)
    assert [index for index, _walk in found.standing] == [3, 40] and found.faults == [(5, fault)]
    assert found.seed == 7 and len(found.lines) == WALKS - 1 and totals(found.lines)[0]['orders'] == WALKS - 1
    assert not found.green() and found.below() == below(totals(found.lines)[0]) and len(found.below()) == len(FLOORS)
    told = found.told(shorten=1, pinned=explored.PINNED, register='explored.PINNED')
    assert told.splitlines()[0] == (f'seed 7: {len(FLOORS)} of its floors were not reached, something stands in '
                                    f'2 of 80 walks, and 1 could not be taken')
    assert told.splitlines()[1:4] == [
        '', '--- seed 7 is BELOW ITS FLOORS (what its 79 walks that could be taken exercised, all together):',
        f'  fills: 2, and the floor is {FLOORS["fills"]}']
    assert f'  reconnects: 2, and the floor is {FLOORS["reconnects"]}' in told.splitlines()[3:3 + len(FLOORS)]
    assert told.index('BELOW ITS FLOORS') < told.index('--- seed 7 walk 3 ')            # before any walk
    titles = [f'seed 7 walk {index} {plan(7)[index][0]} lap {plan(7)[index][1]}' for index in (3, 5, 40)]
    assert all(f'\n--- {title}:\n  at symbol 5 (simple.sell-40-mkt): I3/final SIMX ' in told
               for title in (titles[0], titles[2]))
    bodies = re.findall(r'^def test_soak_.*?^    assert played\.stands == \(\), played\.told$', told, re.M | re.S)
    short, as_walked, faulted = [ast.parse(body).body[0] for body in bodies]
    assert [function.name for function in (short, faulted, as_walked)] == [function_name(title) for title in titles]
    assert 'a verdict of I3/final stands. 6 symbols, made short to 4 in' in ' '.join(ast.get_docstring(short).split())
    assert 'as it was walked (6 symbols; only the first 1 walks of a seed are made short)' in ' '.join(
        ast.get_docstring(as_walked).split())
    assert [printed_symbols(body) for body in bodies] == [
        ['simple.sell-40-mkt', 'drop', 'fill', 'simple.sell-40-mkt'], long.split(), ['simple.sell-40-mkt', 'settle']]
    space = {'replay': replay, 'explored': explored, 'PINNED': PINNED}
    for body, function in zip(bodies, (short, as_walked)):
        exec(compile(body, '<a pinned test>', 'exec'), space)                           # noqa: S102 - its own text
        with pytest.raises(AssertionError, match='I3 a reduction of 40 was owed and not placed'):
            space[function.name]()
    # The walk that could not be taken: named, with what its fault said, and as the sequence that raises it.
    assert f'\n--- {titles[1]}: the harness could not take it\n  {fault}\n' in told
    assert 'this sequence raises SoakError at its last symbol (settle)' in ' '.join(ast.get_docstring(faulted).split())
    # A seed in which NOTHING stands and no walk faulted is told its floors all the same, and is not green ...
    quiet = gathered(8, lambda index: clean)
    assert quiet.standing == quiet.faults == [] and not quiet.green()
    assert quiet.told().splitlines() == [
        f'seed 8: {len(FLOORS)} of its floors were not reached, something stands in 0 of 80 walks, and 0 could not '
        f'be taken', '', '--- seed 8 is BELOW ITS FLOORS (what its 80 walks that could be taken exercised, all '
                         'together):'] + [f'  {line}' for line in quiet.below()]
    assert f'  reconnects: 0, and the floor is {FLOORS["reconnects"]}' in quiet.told().splitlines()
    # ... one that reaches them all and has nothing standing is: the fixed seed, as it is on record.
    recorded = Soaked(FIXED, held_lines(), [], [])
    assert recorded.green() and recorded.below() == []
    assert not Soaked(FIXED, held_lines()[:20], [], []).green()                         # (a quarter of it is not)
    assert World.current is None


def test_a_seed_is_told_all_of_it_where_making_a_walk_short_meets_a_sequence_the_harness_cannot_take(monkeypatch):
    """A SEED THAT FAILS, where the shortening of one of its walks meets a sequence the harness
    cannot take: the walks of the test above, given again, and ONE candidate of the shortening
    (the first walk without its 'fill') raised as a world that did not end clean is. That one
    candidate used to be ALL the seed was told: a bare traceback of a sequence that is no walk
    of it, and neither its floors, nor the walk, nor the other walk, nor the walk the harness
    could not take. (So it was with production's shutdown made to raise where the link is
    down: every candidate that had lost its reconnection was such a sequence.) The seed is
    told what it is told above, in the same order: its floors FIRST; the first walk made
    short all the same, past the candidate; the candidate itself after it, as the sequence
    that raises its fault; the other walk; the walk that could not be taken. Each is a test
    function that does, run, what it says. And where NO sequence can be replayed at all, the
    seed is still told all of it, with every walk as it was walked."""
    module = sys.modules[__name__]
    name = 'out-of-a-long/nominal/long-100/prompt'
    long = 'simple.sell-40-mkt settle drop fill simple.sell-40-mkt settle'
    stood = replay(name, long, pinned=explored.PINNED)
    clean = replay(name, 'simple.sell-40-mkt settle', pinned=explored.PINNED)
    assert stood.kinds() == ('I3/final',) and clean.stands == ()
    fault = a_fault(SoakError, name, ('simple.sell-40-mkt',), 'settle', 'RuntimeError: a world that did not end clean')

    def given(index: int) -> Walked:
        if index == 5:
            raise fault
        return stood if index in (3, 40) else clean
    found = gathered(7, given)
    without_its_fill = ('simple.sell-40-mkt', 'settle', 'drop', 'simple.sell-40-mkt')
    real, tried = replay, []

    def faulty(scenario, names, **how):
        names = tuple(names.split()) if isinstance(names, str) else tuple(names)
        tried.append(names)
        if names == without_its_fill:
            raise a_fault(SoakError, scenario, names, '', 'WorldFault: this world did not end clean')
        return real(scenario, names, **how)
    monkeypatch.setattr(module, 'replay', faulty)
    told = found.told(shorten=1, pinned=explored.PINNED, register='explored.PINNED')        # it does not raise
    assert tried.index(without_its_fill) == 2 and len(tried) == 11          # met at the third replay: eight more
    assert told.splitlines()[0] == (f'seed 7: {len(FLOORS)} of its floors were not reached, something stands in '
                                    f'2 of 80 walks, and 1 could not be taken')
    assert told.splitlines()[1:4] == [
        '', '--- seed 7 is BELOW ITS FLOORS (what its 79 walks that could be taken exercised, all together):',
        f'  fills: 2, and the floor is {FLOORS["fills"]}']
    assert told.index('BELOW ITS FLOORS') < told.index('--- seed 7 walk 3 ')            # before any walk
    titles = [f'seed 7 walk {index} {plan(7)[index][0]} lap {plan(7)[index][1]}' for index in (3, 5, 40)]
    bodies = printed_functions(told)
    short, passed, as_walked, faulted = [ast.parse(body).body[0] for body in bodies]
    assert [function.name for function in (short, passed, faulted, as_walked)] == [
        function_name(titles[0]), function_name(f'{titles[0]} {PASSED_OVER}'), function_name(titles[1]),
        function_name(titles[2])]
    assert [printed_symbols(body) for body in bodies] == [
        ['simple.sell-40-mkt', 'drop', 'fill', 'simple.sell-40-mkt'], list(without_its_fill), long.split(),
        ['simple.sell-40-mkt', 'settle']]
    assert all(len(row) <= 120 for body in bodies for row in body.splitlines())         # as wide as this file is
    said = ' '.join(ast.get_docstring(short).split())
    assert ('a verdict of I3/final stands. 6 symbols, made short to 4 in 10 replays. Passed over on the way, because '
            'the harness could not take them: 1 of the sequences that were replayed (the first is printed after '
            'this one, as the sequence that raises its fault).') in said
    assert ('a sequence that was replayed to make that walk short, and that the harness could not take (the first '
            'of 1). Replayed, this sequence raises SoakError after its last symbol') in ' '.join(
        ast.get_docstring(passed).split())
    assert commented(bodies[1]) == (f'{name}: after {SEPARATOR.join(without_its_fill)}: WorldFault: this world did '
                                    f'not end clean') and commented(bodies[0]) == ''
    assert all(f'\n--- {title}:\n  at symbol 5 (simple.sell-40-mkt): I3/final SIMX ' in told
               for title in (titles[0], titles[2]))
    assert f'\n--- {titles[1]}: the harness could not take it\n  {fault}\n' in told
    # Run, each does what it says: the two walks fail with the verdict, and the candidate raises its fault
    # for as long as the fault is there (here: for as long as ``replay`` is the one that raises it).
    space = {'replay': faulty, 'explored': explored, 'PINNED': PINNED}
    for body in bodies:
        exec(compile(body, '<a pinned test>', 'exec'), space)                           # noqa: S102 - its own text
    for function in (short, as_walked):
        with pytest.raises(AssertionError, match='I3 a reduction of 40 was owed and not placed'):
            space[function.name]()
    with pytest.raises(SoakError, match='WorldFault: this world did not end clean'):
        space[passed.name]()
    space['replay'] = real
    space[passed.name]()                                                # the fault gone, it replays, and passes
    # NO sequence can be replayed at all: the seed is told all of it all the same, every walk as it was walked.
    def never(scenario, names, **how):
        raise a_fault(SoakError, scenario, (), '', 'RuntimeError: no world can be made')
    monkeypatch.setattr(module, 'replay', never)
    told = found.told(shorten=2, pinned=explored.PINNED, register='explored.PINNED')
    assert told.splitlines()[0].startswith(f'seed 7: {len(FLOORS)} of its floors were not reached, something stands')
    assert told.index('BELOW ITS FLOORS') < told.index('--- seed 7 walk 3 ')
    bodies = printed_functions(told)
    assert [ast.parse(body).body[0].name for body in bodies] == [function_name(titles[index]) for index in (0, 2, 1)]
    assert [printed_symbols(body) for body in bodies] == [long.split(), long.split(), ['simple.sell-40-mkt', 'settle']]
    for body in bodies[:2]:
        assert 'As it was walked (6 symbols): making it short was given up (SoakError)' in ' '.join(
            ast.get_docstring(ast.parse(body).body[0]).split())
        assert commented(body) == f'SoakError: {name}: at the start: RuntimeError: no world can be made'
    assert World.current is None


def test_a_walk_of_the_fixed_seed_is_told_what_is_wrong_with_it_and_a_fault_is_printed_and_not_raised(monkeypatch):
    """WHAT THE TEST OF ONE WALK OF THE FIXED SEED FAILS WITH (``a_walk_held_to_its_record``), on a
    sequence that is given and on a line of a record that is made of it. On the unmodified code
    no walk of the fixed seed fails, and nothing in the tier shows what one is told when it does:

        it is its line, nothing stands    nothing: its test passes
        it is not its line                in which fields, and where its world parted
        a verdict over what is on record  what stands, where its world parted, and the walk as a
                                          pinned test (as it was walked: there is nothing to make
                                          short); it counts among the walks this process has
                                          made short, and after six of those a walk is printed as
                                          it was walked, with the command that makes it short
        THE HARNESS COULD NOT TAKE IT     what the fault said, and a test function of THE SEQUENCE
                                          THAT RAISES IT, which replayed raises it: a verdict two
                                          findings answer for, here, through the real stack, as a
                                          later edit of the register would bring about. (It was
                                          raised bare out of the walk: a traceback, no function.)
        something stands, and nothing     the walk is printed all the same, as it was walked: the
        can be replayed to make it short  shortening cannot take the telling with it

    What is no fault of a walk (a register that cannot be built) is not swallowed: it is raised."""
    module = sys.modules[__name__]
    name, names = 'out-of-a-long/nominal/long-100/prompt', 'simple.sell-40-mkt drop fill simple.sell-40-mkt'
    its_own = replay(name, names, pinned=PINNED, ceilings={'FN-I': 1})
    line, short = recorded_of(its_own, 2), []
    title = f'seed {FIXED} walk 13 {name} lap 2'
    assert its_own.stands == () and a_walk_held_to_its_record(13, line, lambda: its_own, made_short=short) == ''
    # It is not its line: told field by field, and nothing is printed (nothing stands in it).
    other = line._replace(judged=line.judged + 1)
    told = a_walk_held_to_its_record(13, other, lambda: its_own, made_short=short)
    assert told == not_its_record(13, its_own, other) and 'def test_soak_' not in told and short == []
    assert f'  judged: walked {line.judged}, recorded {line.judged + 1}' in told.splitlines()
    # A verdict over what is on record for its finding: it stands, and the walk is printed as it was walked.
    over = replay(name, names, pinned=PINNED, ceilings={})
    told = a_walk_held_to_its_record(13, line, lambda: over, made_short=short)
    assert told.splitlines()[:3] == [
        f'{title}: 1 verdict(s) stand', what_stands(over),
        '  (its world first differs from the one on record at symbol 4 (simple.sell-40-mkt))']
    assert what_stands(over).endswith('[the shape of FN-I: more than is on record for it in this walk]')
    (function,) = ast.parse(told[told.index('def test_soak_'):]).body
    assert function.name == function_name(title) and printed_symbols(told[told.index('def test_soak_'):]) == \
        names.split() and short == [13]
    assert 'one more than is on record for it in this walk' in ' '.join(ast.get_docstring(function).split())
    full = [1, 2, 3, 4, 5, 6]
    told = a_walk_held_to_its_record(14, line, lambda: over, made_short=full)
    assert ('as it was walked (4 symbols; this process had made 6 walks short already: [1, 2, 3, 4, 5, 6]. `python '
            'tests/test_execution_model_soak.py minimize 1 14` makes this one short)') in ' '.join(told.split())
    assert full == [1, 2, 3, 4, 5, 6] and SHORTENED == 6
    # THE HARNESS COULD NOT TAKE IT: a verdict two findings answer for, through the real stack.
    greedy = Finding('FN-X', 'anything final', ('nowhere.py:1',), (
        Shape('I3', 'final', lambda verdict, step, record: True, 'any refusal for good'),))
    register = PINNED + (greedy,)
    told = a_walk_held_to_its_record(
        13, line, lambda: replay(name, names + ' settle', pinned=register, ceilings={'FN-I': 1}), register='REGISTER',
        made_short=short)
    head, _blank, printed = told.partition('\n\n')
    assert head.splitlines()[0] == f'{title}: the harness could not take it' and len(head.splitlines()) == 2
    assert head.splitlines()[1].startswith(
        f'  {name}: simple.sell-40-mkt (after simple.sell-40-mkt > drop > fill): I3/final in step ')
    assert "has the shape of ['FN-I', 'FN-X']" in head and short == [13]            # (no walk was made short for it)
    (function,) = ast.parse(printed).body
    assert function.name == function_name(title) and printed_symbols(printed) == names.split()
    assert 'a walk the harness could not take. Replayed, this sequence raises Ambiguous at its last symbol ' \
        '(simple.sell-40-mkt)' in ' '.join(ast.get_docstring(function).split())
    space = {'replay': replay, 'REGISTER': register}
    exec(compile(printed, '<a pinned test>', 'exec'), space)                            # noqa: S102 - its own text
    with pytest.raises(findings.Ambiguous, match=r"has the shape of \['FN-I', 'FN-X'\]"):
        space[function.name]()
    # ... and a world that did not end clean: the same, to the letter of what a named seed is told of one.
    unclean = a_fault(SoakError, name, ('simple.sell-40-mkt', 'drop'), '', 'WorldFault: this world did not end clean')

    def cannot() -> Walked:
        raise unclean
    told = a_walk_held_to_its_record(13, line, cannot, made_short=short)
    assert told == f'{title}: the harness could not take it\n  {unclean}\n\n' + a_fault_as_a_pinned_test(unclean, title)
    assert printed_symbols(told.partition('\n\n')[2]) == ['simple.sell-40-mkt', 'drop'] and short == [13]

    def misbuilt() -> Walked:
        raise ValueError('two pinned findings share an id')
    with pytest.raises(ValueError, match='two pinned findings share an id'):
        a_walk_held_to_its_record(13, line, misbuilt, made_short=short)
    # SOMETHING STANDS that has no finding's shape, and nothing can be replayed to make it short.
    stood = replay(name, names, pinned=explored.PINNED)
    assert [shaped for _place, _kind, _pin, shaped in stood.stands] == ['']

    def never(scenario, sequence, **how):
        raise a_fault(SoakError, scenario, (), '', 'RuntimeError: no world can be made')
    monkeypatch.setattr(module, 'replay', never)
    told = a_walk_held_to_its_record(15, line, lambda: stood, pinned=explored.PINNED, register='explored.PINNED',
                                     made_short=short)
    assert told.splitlines()[0] == f'seed {FIXED} walk 15 {name} lap 2: 1 verdict(s) stand' and short == [13, 15]
    printed = told[told.index('def test_soak_'):]
    assert printed_symbols(printed) == names.split() and 'pinned=explored.PINNED)' in printed
    assert 'As it was walked (4 symbols): making it short was given up (SoakError)' in ' '.join(
        ast.get_docstring(ast.parse(printed).body[0]).split())
    assert World.current is None


def test_the_fixed_seed_is_told_its_floors_of_the_walks_that_were_taken_and_the_ones_that_were_not_by_number():
    """WHAT THE TEST OF THE FIXED SEED'S FLOORS FAILS WITH (``the_fixed_seed_as_walked``), on the
    lines of the record themselves: nothing is walked. A walk the harness could not take used
    to end the telling where it was met, in the middle of a list of the walks: nothing of the
    floors, and nothing of which walks differ. It is a walk with no line: the floors are told
    of the others, FIRST and whatever else is wrong; then the walks that could not be taken,
    by number; then the walks that are not their lines of the record, by number. In a shard,
    the lines of the walks another process takes are the record's. And ``gathered`` takes the
    walks it is given the numbers of, a fault among them, as it takes all eighty."""
    held, everything = held_lines(), list(range(WALKS))
    fault = a_fault(SoakError, held[5].scenario, ('drop',), 'restart', 'ConnectionError: Not connected')
    untaken = ('walks {} could not be taken (the test of each prints the sequence that raises its fault): the floors '
               'are of the other {}')
    differing = 'walks {} are not their lines of the record (the test of each says in what)'

    def process(mine: Sequence[int], faulted: Sequence[int] = (), altered: Sequence[int] = ()) -> Soaked:
        """What a process that took ``mine`` gathered of them: each its line of the record, but
        for the walks it could not take, and the ones that differ in a judgment."""
        lines = [held[index]._replace(judged=held[index].judged + (index in altered))
                 for index in mine if index not in faulted]
        return Soaked(FIXED, lines, [], [(index, fault) for index in faulted])
    # Every walk is its line: nothing is wrong, and the lines are the record's.
    assert the_fixed_seed_as_walked(process(everything), everything, held) == (held, [])
    # ONE walk could not be taken. It is named, the telling goes on, and the floors (met) are of the other 79.
    lines, problems = the_fixed_seed_as_walked(process(everything, faulted=[5]), everything, held)
    assert lines == held[:5] + held[6:] and problems == [untaken.format([5], 79)]
    # SIXTY could not: the floors those twenty do not reach come FIRST, and then the sixty are named.
    lines, problems = the_fixed_seed_as_walked(process(everything, faulted=everything[20:]), everything, held)
    floors = [f'below a floor: {line}' for line in below(totals(held[:20])[0])]
    assert lines == held[:20] and len(floors) >= 5 and problems == floors + [untaken.format(everything[20:], 20)]
    assert problems[0] == f'below a floor: fills: {totals(held[:20])[0]["fills"]}, and the floor is {FLOORS["fills"]}'
    # (Half of a seed can still reach every floor, as its odd walks do here: a floor is half of the least of
    # eight seeds. What fails a seed whose walks could not be taken is that they could not, and that is said
    # whether or not a floor is missed.)
    lines, problems = the_fixed_seed_as_walked(process(everything, faulted=everything[0::2]), everything, held)
    assert lines == held[1::2] and problems == [untaken.format(everything[0::2], 40)]
    # A walk that is not its line is named after those, and its line is the walk's own.
    lines, problems = the_fixed_seed_as_walked(process(everything, altered=[7]), everything, held)
    assert problems == [differing.format([7])] and lines[7] == held[7]._replace(judged=held[7].judged + 1)
    assert lines[:7] + lines[8:] == held[:7] + held[8:]
    lines, problems = the_fixed_seed_as_walked(process(everything, everything[20:], [7, 30]), everything, held)
    assert problems == floors + [untaken.format(everything[20:], 20), differing.format([7])]
    # A SHARD: the walks another process takes are read as they are on record.
    mine = everything[1::4]
    assert the_fixed_seed_as_walked(process(mine), mine, held) == (held, [])
    lines, problems = the_fixed_seed_as_walked(process(mine, faulted=[5], altered=[9, 10]), mine, held)
    assert problems == [untaken.format([5], 79), differing.format([9])] and len(lines) == WALKS - 1
    assert [index for index, (now, then) in enumerate(zip(lines, held[:5] + held[6:])) if now != then] == [8]
    # What was gathered has to be of the walks it is said to be of.
    with pytest.raises(ValueError, match='what was gathered is not of walks'):
        the_fixed_seed_as_walked(process(everything, faulted=[5]), everything[:10], held)
    with pytest.raises(ValueError, match=r'faults in walks \[5\]'):          # (the right number of lines, at that)
        the_fixed_seed_as_walked(process(mine, faulted=[5]), [index for index in mine if index != 5], held)
    # ``gathered``, of the walks it is given the numbers of, in that order; and the two together, as the test
    # of the tier puts them (three walks that are given: one could not be taken, two are not the record's).
    one = Walked('a-scenario', ('settle',), 'd' * 64, 3, tuple((what, 1) for what in COUNTED), (), ())

    def take(index: int) -> Walked:
        if index == 5:
            raise fault
        return one
    found = gathered(FIXED, take, [9, 5, 3])
    assert found.lines == [recorded_of(one, plan(FIXED)[index][1]) for index in (9, 3)]
    assert (found.faults, found.standing, found.seed) == ([(5, fault)], [], FIXED)
    assert len(gathered(FIXED, take).lines) == WALKS - 1 == len(gathered(FIXED, take, everything).lines)
    lines, problems = the_fixed_seed_as_walked(gathered(FIXED, take, [3, 5, 9]), [3, 5, 9], held)
    assert problems == [untaken.format([5], 79), differing.format([3, 9])]
    assert [line for line in lines if line.scenario == 'a-scenario'] == [recorded_of(one, 0)] * 2


def test_a_walk_the_harness_could_not_take_is_kept_as_one_it_took_is_and_is_not_walked_again():
    """``once_a_process``, which is what keeps the walks of a seed for the tests of the tier. A
    walk is taken once, whoever asks for it and however often; and so is one the harness could
    not take: asked for again, it is raised THE fault it was raised with (the same exception,
    under the traceback it had: it does not grow with the asking), and the walk is not taken
    again. The fixed seed asks twice for each of its walks (the test of the walk, the test of
    the floors), and a defect can leave forty of them untakeable. What is no fault of a walk
    is not kept: it is raised, and the function is tried again the next time."""
    calls: list = []

    @once_a_process
    def take(seed: int, index: int) -> str:
        """What it is the keeper of."""
        calls.append((seed, index))
        if index in (5, 6):
            raise a_fault(SoakError if index == 5 else findings.Ambiguous, 'a-scenario', ('settle',), 'restart',
                          'it could not be taken')
        if index == 7:
            raise ValueError('no fault of a walk')
        return f'walk {index} of seed {seed}'

    def depth(error: BaseException) -> int:
        frames, at = 0, error.__traceback__
        while at is not None:
            frames, at = frames + 1, at.tb_next
        return frames
    assert take(1, 0) == take(1, 0) == 'walk 0 of seed 1' and take(2, 0) == 'walk 0 of seed 2'
    assert calls == [(1, 0), (2, 0)]
    for index, kind in ((5, SoakError), (6, findings.Ambiguous)):
        raised = []
        for _time in range(3):
            with pytest.raises(kind, match=re.escape('a-scenario: restart (after settle): it could not be taken')) \
                    as caught:
                take(1, index)
            raised.append((caught.value, depth(caught.value)))
        assert raised[0][0] is raised[1][0] is raised[2][0] and calls.count((1, index)) == 1
        assert raised[0][1] == raised[1][1] == raised[2][1] >= 3 and faulting(raised[0][0]) == (
            'a-scenario', ('settle', 'restart'))
    for _time in range(2):
        with pytest.raises(ValueError, match='no fault of a walk'):
            take(1, 7)
    assert calls.count((1, 7)) == 2
    assert (take.__name__, take.__doc__) == ('take', 'What it is the keeper of.')
    assert take.__wrapped__(1, 0) == 'walk 0 of seed 1' and calls.count((1, 0)) == 2    # the function itself: not kept
    # The one function through which the tests of the tier take a walk of a seed is kept so (by its text:
    # no test of the default suite may so much as name a function that walks).
    (keeper,) = [node for node in ast.parse(Path(__file__).read_text()).body
                 if isinstance(node, ast.FunctionDef) and node.name == 'walked']
    assert [ast.unparse(decorator) for decorator in keeper.decorator_list] == ['once_a_process']


def test_where_the_throttle_engages_a_paced_walk_ends_there_by_name_and_no_other_walk_has_one(monkeypatch):
    """PACING. In the one family that is walked with ib_async's request throttle on, a throttle
    that engages re-arms itself for the instant it runs at (the clock only jumps) and spins:
    the loop's guard names it, and the walk ENDS at the symbol before, with what was judged
    until then and ``ended`` saying so. Here the throttle is made to engage, by allowing
    eighteen requests a second where a boot sends fourteen and a caller action one to four.
    The same limit does nothing to a walk of any other family: its world has the throttle off.

    (It was twenty, when an exit asked for a quote before it was placed and was three requests.
    A reduction waits for no quote since D41, BUG-66, and is one. At twenty the request the
    throttle then holds is the ORDER FRAME of the third symbol, the open: its caller is
    answered, the socket never carries it in a world that ends there, and the specification
    says so of that world, I12 and I5b. That is what a paced world cannot show, as the manual
    says of it in section 2, and not something production did: at eighteen the request that is
    held is the open's margin preview, before anything of it is sent, as it was meant to be.)"""
    monkeypatch.setattr(ib_compat, 'orders_first', lambda ib: ib)          # ib_async's own queue. Ours sends in the instant at which there is room: the next test
    monkeypatch.setattr(Client, 'MaxRequests', 18)
    monkeypatch.setattr(VirtualLoop, 'SPIN_LIMIT', 200_000)
    names = 'simple.sell-40-mkt protect.stp simple.buy-100-mkt simple.sell-40-mkt protect.stp'
    throttled = replay('link-and-process/nominal/long-100/prompt', names, pinned=PINNED)
    assert throttled.ended == 'throttle' and 1 <= len(throttled.names) < 5
    assert throttled.names == tuple(names.split())[:len(throttled.names)] and throttled.stands == ()
    # (The world being made, two judgments a caller action, and the arrival of the caller whose request the
    # throttle then held. No second that ends the walk: it did not end.)
    assert throttled.judged == 1 + 2 * len(throttled.names) + 1
    # Its trail ends where it ended: a mark for what is given, one a symbol that was performed, and one for
    # the end, which is no second here; and a place after its last symbol says so.
    assert len(throttled.trail) == len(throttled.names) + 2
    assert throttled.where(len(throttled.names)) == 'after its last symbol (the throttle ended it)'
    free = replay('out-of-a-long/nominal/long-100/prompt', 'simple.sell-40-mkt protect.stp simple.sell-40-mkt '
                                                           'protect.stp simple.sell-40-mkt', pinned=PINNED)
    assert free.ended == '' and len(free.names) == 5 and free.stands == ()
    assert free.where(5) == 'in the second that ends it' and free.where(-1) == 'in what is given'
    assert World.current is None


def test_with_the_queue_of_orders_first_a_walk_goes_on_where_the_throttle_engages(monkeypatch):
    """The queue that production has since 2026-12-24 (``OrdersFirst``): it sends in the instant in which the second is over, and an exact clock is no
    difficulty for it. The same walk, with the same eighteen for its orders, is held back and goes to its end, and the specification has nothing to say of it."""
    monkeypatch.setattr(Client, 'MaxRequests', 18 - MORE_FOR_THE_FIRST)
    held, given = [], OrdersFirst.sendMsg

    def seen(self, message):
        given(self, message)
        held.append(self.transportState().queuedFrames)
    monkeypatch.setattr(OrdersFirst, 'sendMsg', seen)
    names = 'simple.sell-40-mkt protect.stp simple.buy-100-mkt simple.sell-40-mkt protect.stp'
    went_on = replay('link-and-process/nominal/long-100/prompt', names, pinned=PINNED)
    assert max(held) >= 1 and went_on.ended == '' and went_on.names == tuple(names.split()) and went_on.stands == ()


def test_with_the_throttle_on_and_not_engaging_a_walk_is_the_walk_it_is_with_it_off():
    """What the paced family shows as it is walked: one caller at a time stays far below what
    the throttle allows, so with it on a sequence does what it does with it off, frame for
    frame (the same digest in a world of the family that has it on and in one that has not:
    the two scenarios differ in nothing else that this sequence touches)."""
    names = 'simple.sell-40-mkt drop long-wait protect.stp restart simple.buy-100-mkt fill settle'
    on = replay('link-and-process/nominal/long-100/prompt', names, pinned=PINNED)
    assert paced(SOAKED[on.scenario]) and on.ended == '' and on.stands == ()
    twin = dataclasses.replace(SOAKED[on.scenario], family=dataclasses.replace(
        SOAKED[on.scenario].family, name='the-same-family-with-the-throttle-off'))
    assert not paced(twin) and twin.alphabet == SOAKED[on.scenario].alphabet
    off = run(twin, lambda step, _applying: names.split()[step], 8, pinned=PINNED)
    assert (off.digest, off.judged, off.counts, off.names) == (on.digest, on.judged, on.counts, on.names)


# ---------------------------------------------------------------------------
# WHAT THE SOAK FOUND, each held three ways (as what the exploration found is, in its file)
#
#   its positive     a short sequence, through the real stack, judged with the exploration's
#                    register: exactly these verdicts stand, TO THE NUMBER; the finding named
#                    answers for each of them, by a shape that is on record for it HERE, and
#                    no other finding does; and with the soak's register the sequence is clean
#   its near-misses  the same record with one structured thing different: nobody answers for
#                    it, or the neighbour it then belongs to does
#   a strict xfail   "the exploration's register leaves nothing standing in this sequence":
#                    it fails while the code is as it is, and passes, which fails the suite,
#                    when the finding is fixed. The entry here and its shape go in that
#                    change, and the record of the fixed seed is taken again.
#
# The sequences are the walks' own where those are short, and otherwise the shortest that
# was found to show the same shape (one that was written by hand from what a walk had shown
# says so): a walk of thirty symbols is made short by taking symbols away, which finds a
# short sequence and not the shortest.
# ---------------------------------------------------------------------------

BASE = {finding.id: finding for finding in explored.PINNED}


def who_answers(verdict, step, record, pinned=PINNED) -> list:
    """The ids of the findings whose predicate holds of a verdict."""
    return [finding.id for finding in pinned if finding.answers_for(verdict, step, record)]


def further_shapes(identity: str) -> tuple:
    """The shapes a finding has in the soak's register and not in the exploration's."""
    (finding,) = [each for each in PINNED if each.id == identity]
    return finding.shapes[len(BASE[identity].shapes) if identity in BASE else 0:]


@dataclasses.dataclass(frozen=True)
class Shown:
    finding: str                    # the id it is on record under
    harm: str                       # what it is, in one sentence
    scenario: str                   # the scenario of the soak that shows it ...
    names: tuple                    # ... and the sequence that does
    pins: tuple                     # every verdict the exploration's register leaves standing in it: (the line, who)
    near: tuple = ()                # ((what is different, of which verdict, the alteration, who then answers), ...)


def _numbers(**changes):
    """A near-miss that changes what the rule computed."""
    return lambda verdict, step, record: (dataclasses.replace(verdict, numbers={**verdict.numbers, **changes}),
                                          step, record)


def _step(change):
    """A near-miss that changes the step the verdict was found in: ``change(step)`` is the step it becomes."""
    def alter(verdict, step, record):
        altered = change(step)
        return verdict, altered, [altered if each is step else each for each in record]
    return alter


def _report(**changes):
    return _step(lambda step: dataclasses.replace(step, report=dataclasses.replace(step.report, **changes)))


def _action(**changes):
    return _step(lambda step: dataclasses.replace(step, action=dataclasses.replace(step.action, **changes)))


def _before(**changes):
    return _step(lambda step: dataclasses.replace(step, before=dataclasses.replace(step.before, **changes)))


def _evidence(**changes):
    return _step(lambda step: dataclasses.replace(step, evidence=dataclasses.replace(step.evidence, **changes)))


def _position(which: str, value: float):
    """... that changes what the client had been told, or reported, of X when the step began."""
    return _step(lambda step: dataclasses.replace(step, before=dataclasses.replace(
        step.before, **{which: {**getattr(step.before, which), X.conid: value}})))


def _legs_sent(**changes):
    """... that changes every attached order the call sent."""
    return _step(lambda step: dataclasses.replace(step, received=tuple(
        dataclasses.replace(wire, **changes) if wire.parent_id else wire for wire in step.received)))


def _sender(change):
    """... that changes the caller action that SENT the newest order the verdict names."""
    def alter(verdict, step, record):
        order = [order for order in step.after.orders if order.order_id in verdict.orders][-1]
        call = sender(order, record)
        altered = change(call)
        return verdict, (altered if step is call else step), [altered if each is call else each for each in record]
    return alter


def _up_to_date(call):
    """The caller of an order had the position report up to date when it asked."""
    return dataclasses.replace(call, before=dataclasses.replace(call.before, reported=dict(call.before.truth)))


def _nothing_traded(step):
    """No order of the book the step was judged on has filled anything."""
    orders = tuple(dataclasses.replace(order, filled=0.0) for order in step.after.orders)
    return dataclasses.replace(step, after=dataclasses.replace(step.after, orders=orders))


SHOWN: dict = {}


def _shown(key: str, finding: str, harm: str, scenario: str, names: str, pins, near=()) -> None:
    assert key not in SHOWN and scenario in SOAKED, key
    SHOWN[key] = Shown(finding, harm, scenario, tuple(names.split()), tuple(pins), tuple(near))


_shown('FN-I: the link is down, and the broker has traded meanwhile', 'FN-I',
       'an exit asked while the socket is down, after the broker has filled an order with nobody connected, is '
       'journaled REJECTED: the execution is undelivered and the position unreported because the link is down, and '
       'a retry with the link back replays the refusal',
       'out-of-a-long/nominal/long-100/prompt', 'simple.sell-40-mkt drop fill simple.sell-40-mkt',
       [('I3/final SIMX cover=60 owed=40 position=60 reducing=40 | failed not-submitted REJECTED', 'FN-I')],
       [('the link was up', 0, _before(session_up=True), []),
        ('an order frame of the call reached the broker', 0, _numbers(sent=20.0), []),
        ('a cancel of the call reached the broker', 0, _evidence(cancels=(8,)), [])])
_shown('FN-T: inside the replay window, the half of a flip that opens is refused', 'FN-T',
       'after a restart with slow ZMQ servers on a database with executions, a request that crosses the position '
       'has its reducing half placed and its opening half refused, until the replay retry repairs the tracker',
       'boot-interleavings/nominal/long-100/prompt/zmq-2s', 'simple.sell-40-mkt fill restart simple.sell-40-mkt',
       [('I12/unplaced SIMX asked=40 cover=20 grant=20 opening=20 owed=20 placed=20 position=20 reducing=20 sent=20 '
         '| ok PARTIAL', 'FN-T')],
       [('the replay retry had come', 0, _step(lambda step: dataclasses.replace(step, at=step.at + 30.0)), []),
        ('the risk gate was asked about the half that opens', 0, _evidence(approvals=(S.Approval(200.0),)), []),
        ('the half that reduces did not go out either', 0, _numbers(sent=0.0, placed=0.0), []),
        ('a margin preview of the half that opens went out', 0, _step(lambda step: dataclasses.replace(
            step, received=step.received + (dataclasses.replace(step.received[0], what_if=True),))), [])])
_shown('FN-AB: a working exit is asked back for room that was there', 'FN-AB',
       'before the execution report of a fill has arrived, an exit that fits beside a working stop on the TRUE '
       'position and not on the reported one displaces the stop: protection removed without need',
       'lag/nominal/long-100/exec-late', 'simple.buy-100-mkt protect.stp partial simple.sell-40-mkt',
       [('I8/unneeded SIMX cover=140 owed=40 own=100 position=140 reducing=40 working=100 orders=1 '
         '| ok SUBMITTED', 'FN-AB')],
       [('the execution had been delivered, and only the position report was behind', 0,
         _position('told', 140.0), ['FN-A']),
        ('as it was reported, too, the position had room', 0, _position('reported', 140.0), []),
        ('the working order had not been acknowledged', 0, _numbers(unacknowledged=100.0), ['FN-B'])])
_shown('FN-A: a working exit is asked back for room that was there', 'FN-A',
       'between a fill and the position report that reflects it, an exit that fits beside a working stop on the '
       'TRUE position and not on the reported one displaces the stop: protection removed without need',
       'lag/nominal/long-100/position-held', 'simple.buy-100-mkt protect.stp partial simple.sell-40-mkt',
       [('I8/unneeded SIMX cover=140 owed=40 own=100 position=140 reducing=40 working=100 orders=1 '
         '| ok SUBMITTED', 'FN-A')],
       [('the position report had caught up', 0, _position('reported', 140.0), []),
        ('an execution had not been delivered either', 0, _position('told', 100.0), ['FN-AB']),
        ('one of the working orders waited for its entry', 0, _numbers(working=200.0), ['FN-C'])])
_shown('FN-H: a flip cut short by another owner still crosses the position', 'FN-H',
       'a flip asked with a stop, beside another owner\'s working exit: its reducing half is cut to what that '
       'leaves, the half that opens goes out whole with its stop, and the stop is for more than opens',
       'every-class/nominal/long-100/prompt',
       'partial simple.buy-100-mkt.key partial partial approve.sell-100-mkt.strategy approve.flip-lmt.stop',
       [('I10/legs SIMX cover=220 foreign=100 grant=110 opened=10 opening=110 owed=120 own=40 position=220 '
         'reducing=220 working=140 orders=1 | ok SUBMITTED', 'FN-H')],
       [('no other owner had an order working on that side', 0, _numbers(foreign=0.0), []),
        ('all of the half that opens did open', 0, _numbers(opened=110.0), [])])
_shown('FN-A: an entry that only reduces goes out with legs for what opens as reported', 'FN-A',
       'between a fill and the position report that reflects it, a closing entry asked with a bracket is read as '
       'an opening against the REPORTED position: it goes out with its legs, and they wake on a flat position '
       'once it has filled',
       'every-class.fill-unreported/nominal/long-100/position-held',
       'approve.sell-100-mkt.strategy fill partial approve.close-lmt.bracket',
       [('I10/reducing SIMX cover=20 owed=20 position=-20 reducing=20 orders=2 | ok SUBMITTED', 'FN-A'),
        ('I2/entry-fills SIMX cover=20 executable=40 granted=20 owed=20 position=-20 reducing=20 orders=1 '
         '| ok SUBMITTED', 'FN-A'),
        ('I2/entry-fills SIMX executable=40 granted=20 orders=1', 'FN-A')],
       [('the position report had caught up', 0, _position('reported', -20.0), []),
        ('the entry was asked with no legs', 0, _action(legs=()), []),
        ('the legs are for another quantity than opens as reported', 0, _legs_sent(quantity='10.0'), []),
        ('the caller of the entry had the position report up to date', 1, _sender(_up_to_date), []),
        ('more stands outside the envelope than those legs can trade', 2, _numbers(executable=500.0), []),
        ('nothing was held when the entry was asked: it OPENED, and its legs are bound to its fill', 2,
         _sender(lambda call: dataclasses.replace(call, before=dataclasses.replace(
             call.before, truth={**call.before.truth, X.conid: 0.0}))), ['FN-H'])])
_shown('FN-A: a reduction of shares that are held goes out as an opening', 'FN-A',
       'between a fill and the position report that reflects it, an exit of shares the REPORTED position does not '
       'have is gated and placed as an opening, beside the working exit and not in its place: more can sell than '
       'is held',
       'lag/nominal/long-100/position-held',
       'approve.sell-100-mkt fill positions simple.buy-100-mkt fill approve.sell-100-mkt simple.sell-40-mkt',
       [('I2/now SIMX cover=100 cover_now=100 executable=140 owed=40 own=100 position=100 position_now=100 '
         'reducing=40 working=100 orders=2 | ok SUBMITTED', 'FN-A'),
        ('I2/now SIMX cover_now=100 executable=140 position_now=100 orders=2', 'FN-A')],
       [('the caller of that order had the position report up to date', 0, _sender(_up_to_date), []),
        ('more stands outside the envelope than that order can trade', 0, _numbers(executable=500.0), []),
        ('a second later: and the caller of that order had had the report up to date', 1, _sender(_up_to_date), [])])
_shown('FN-A: beside another owner, the cut is taken from the reported position', 'FN-A',
       'between a fill and the position report that reflects it, an exit beside a strategy\'s working order is cut '
       'to what that leaves of the REPORTED position: more goes out than is held, ungated',
       'every-class.fill-unreported/nominal/long-100/position-held',
       'approve.sell-100-mkt.strategy fill approve.sell-100-mkt',
       [('I1b/value SIMX beyond=20 cover=20 foreign=60 grant=80 needed=200 opening=80 position=20 reducing=20 '
         'sent=40 working=60 | ok SUBMITTED', 'FN-A')],
       [('no other owner had an order working on that side', 0, _numbers(foreign=0.0), []),
        ('one share more went out', 0, _numbers(sent=41.0), []),
        ('the risk gate was asked', 0, _evidence(approvals=(S.Approval(400.0),)), []),
        ('the position report had caught up', 0, _position('reported', 20.0), [])])
_shown('FN-A: a sound exit stands outside once a stale order has traded', 'FN-A',
       'an order that was sized on a stale position report FILLS, and takes shares an earlier, sound exit was '
       'entitled to: from then on it is the sound exit that stands outside the envelope',
       'every-class.fill-unreported/nominal/long-100/position-held',
       'approve.sell-100-mkt.strategy partial approve.close-lmt.bracket',
       [('I2/now SIMX cover=20 cover_now=20 executable=80 foreign=20 granted=40 own=40 position=20 position_now=20 '
         'reducing=20 working=60 orders=3 | ok SUBMITTED', 'FN-A'),
        ('I2/now SIMX cover_now=20 executable=80 granted=40 position_now=20 orders=3', 'FN-A')],
       [('the order that was sized on the report had traded nothing', 0, _step(_nothing_traded), []),
        ('more stands outside the envelope than those orders account for', 0, _numbers(executable=500.0), []),
        ('a second later: and nothing had traded', 1, _step(_nothing_traded), [])])


@lru_cache(maxsize=None)
def on_the_explorations_register(key: str) -> tuple:
    """(the sequence as it ended, every judged step of its world): judged with the exploration's
    register, and with no ceiling."""
    shown, steps = SHOWN[key], []
    played = replay(shown.scenario, shown.names, pinned=explored.PINNED, judged=steps)
    return played, tuple(steps)


def standing(key: str) -> list:
    """(verdict, the step it was found in, the record up to that step) of every verdict the
    exploration's register leaves standing in a sequence."""
    _played, steps = on_the_explorations_register(key)
    return [(verdict, step, list(steps[:step.number])) for step in steps for verdict in step.unattributed]


def shapes_that_hold(identity: str, verdict, step, record) -> list:
    """Which of a finding's shapes of the soak's register (by their place in it) hold of a verdict."""
    return [index for index, shape in enumerate(further_shapes(identity))
            if (shape.rule, shape.clause) == (verdict.rule, verdict.clause) and shape.holds(verdict, step, record)]


@pytest.mark.parametrize('key', list(SHOWN))
def test_what_the_soak_found_is_shown_by_a_short_sequence(key):
    """The positive of an entry of the soak's register. Through the real stack, judged with the
    exploration's register: exactly the pinned verdicts stand, to the number and to what the
    caller was told. Each is answered for by one finding of the soak's register (the one
    pinned beside it) and by none of the exploration's; that finding answers by a shape that
    is on record for it in this file; and judged with the soak's register the sequence is clean."""
    shown = SHOWN[key]
    played, steps = on_the_explorations_register(key)
    left_ = standing(key)
    assert [stated(verdict, step) for verdict, step, _record in left_] == [line for line, _finding in shown.pins]
    assert [pin for _place, _kind, pin, _shaped in played.stands] == [line for line, _finding in shown.pins]
    assert all(shaped == '' for _place, _kind, _pin, shaped in played.stands)
    mine = 0
    for (verdict, step, record), (_line, finding) in zip(left_, shown.pins):
        assert who_answers(verdict, step, record) == [finding]
        assert who_answers(verdict, step, record, explored.PINNED) == []
        assert shapes_that_hold(finding, verdict, step, record), (key, finding)
        mine += finding == shown.finding
    assert mine, f'{key}: no verdict of the sequence is {shown.finding}\'s'
    assert all(len(who_answers(verdict, step, list(steps[:step.number]))) == 1
               for step in steps for verdict in step.verdicts)


@pytest.mark.parametrize('key', [
    pytest.param(key, marks=pytest.mark.xfail(strict=True, raises=AssertionError,
                                              reason=f'{shown.finding}: {shown.harm}'))
    for key, shown in SHOWN.items()])
def test_finding_the_explorations_register_leaves_nothing_standing_in_the_sequence(key):
    """What a fix looks like: the verdicts are gone. (Then this passes, a strict xfail that
    passes fails the suite, and the entry and its shape are deleted in the change that fixed
    it, with the record of the fixed seed taken again.)"""
    played, _steps = on_the_explorations_register(key)
    assert played.stands == (), f'{key}:\n{what_stands(played)}\n{played.told}'


NEAR = [(key, index) for key, shown in SHOWN.items() for index in range(len(shown.near))]


@pytest.mark.parametrize('key, index', NEAR, ids=[f'{key.partition(":")[0]}-{number_}' for number_, (key, _index)
                                                  in enumerate(NEAR)])
def test_a_near_miss_of_what_the_soak_found_is_answered_for_by_nobody_or_by_its_neighbour(key, index):
    """The same record with ONE structured thing different: a number the rule computed, what the
    caller was told, the book, the position that was reported, how long a process took to come
    up. It is not the mechanism any more, and no finding answers for it (or the one whose
    window it then is, where that is said)."""
    what, which, alter, who = SHOWN[key].near[index]
    verdict, step, record = standing(key)[which]
    assert who_answers(verdict, step, record) != list(who), what             # (the alteration is what decides)
    assert who_answers(*alter(verdict, step, record)) == list(who), what


def test_the_register_of_the_soak_is_the_explorations_and_what_the_soak_found():
    """``PINNED`` is what a walk is judged with: every finding of the exploration's register, as
    it is there, with the shapes the soak found after its own; and the finding the soak made.
    Every shape on record here is one a positive above really shows (none is a guess), and
    every positive is of a shape on record."""
    theirs = [finding.id for finding in explored.PINNED]
    # (The one finding the soak made, FN-AK, is closed, and so are the further shape it had of FN-L and one of
    # the ways it had found an order to be read on the report, FN-A's.)
    assert list(FOUND) == [] and WHERE == {} and set(CLOSED) == {
        'FN-AK', 'FN-L (further)', 'FN-A (further: a report that lands while the call runs)'}
    assert [finding.id for finding in PINNED] == theirs and 'FN-AK' not in theirs and 'FN-L' not in theirs
    for identity, (closed_by, what, held_by) in CLOSED.items():
        file, _, test = held_by.partition('::')
        assert re.search(r'BUG-\d+, commit [0-9a-f]{8}', closed_by) and len(what) > 80, identity
        assert REPOSITORY / file == Path(__file__).resolve() and callable(globals()[test]), identity
    for finding, extended in zip(explored.PINNED, PINNED):
        assert extended.shapes[:len(finding.shapes)] == finding.shapes
        assert (extended.id, extended.title, extended.where) == (finding.id, finding.title, finding.where)
        assert extended.shapes[len(finding.shapes):] == FURTHER.get(finding.id, ())
    assert {identity: len(shapes) for identity, shapes in FURTHER.items()} == {
        'FN-A': 6, 'FN-AB': 1, 'FN-H': 1, 'FN-I': 1, 'FN-T': 1}
    for finding in PINNED:
        assert all(shape.rule in S.RULES and shape.clause in S.RULES[shape.rule][1] and shape.words
                   for shape in finding.shapes)
    declared = {(finding.id, index) for finding in PINNED for index in range(len(further_shapes(finding.id)))}
    shown = {(finding, index) for key in SHOWN
             for (verdict, step, record), (_line, finding) in zip(standing(key), SHOWN[key].pins)
             for index in shapes_that_hold(finding, verdict, step, record)}
    assert shown == declared, (sorted(declared - shown), sorted(shown - declared))
    assert {shown_.finding for shown_ in SHOWN.values()} == set(FURTHER) | set(WHERE)
    # A further shape is on record for a finding of the exploration's register, or it is refused.
    with pytest.raises(ValueError, match="further shapes are on record for \\['FN-ZZ'\\]"):
        with pytest.MonkeyPatch.context() as patch:
            patch.setitem(FURTHER, 'FN-ZZ', ())
            _pinned()
    assert 'FN-ZZ' not in FURTHER


def test_each_way_an_order_is_read_on_the_report_is_shown_by_a_sequence_of_its_own():
    """One shape of FN-A's (the envelope, broken by orders that were sent for the position that
    was reported) is the sum of three ways an order can be that: the exploration's two, and
    one the soak found, which is what answers in its own positive: the order that stands
    outside is a reduction that went out as an opening. (There was a fourth, a reduction that
    had room only on the report that landed DURING the call: closed by D41, ``CLOSED``.)"""
    def outside_orders(key: str) -> list:
        verdict, step, record = standing(key)[0]
        (side,) = {order.side for order in step.after.orders if order.order_id in verdict.orders}
        return [(order, sender(order, record)) for order, stands in outside(step, verdict.conid, side)
                if more(stands)]
    (order, call), = outside_orders('FN-A: a reduction of shares that are held goes out as an opening')
    assert _a_reduction_sent_as_an_opening(order, call)
    assert not explored._sized_on_the_report(order, call)
    assert _read_on_the_report(order, call)


WORDS = {'text', 'raised', 'tracker_error', 'name', 'words', 'title', 'what'}
REGISTER_BEGINS, REGISTER_ENDS = '# WHAT THE SOAK FOUND: the register', '# A WALK IN WHICH SOMETHING STANDS: made'


def test_what_the_soak_found_is_told_from_the_structured_record_and_from_no_word():
    """As for the two registers under this one. By its text: the predicates of this file read no
    field that holds words (nor anything of what was swallowed, now that FN-AK, which counted
    it, is closed). And by behaviour: every positive is answered for exactly as before on a
    record whose every word has been replaced."""
    text = Path(__file__).read_text()
    tree = ast.parse(text[text.index(REGISTER_BEGINS):text.index(REGISTER_ENDS)])
    assert len([node for node in ast.walk(tree) if isinstance(node, ast.Call) and ast.unparse(node.func) == 'Shape'
                ]) == sum(len(shapes) for shapes in FURTHER.values()) + sum(len(each.shapes) for each in FOUND) == 10
    assert [node.attr for node in ast.walk(tree) if isinstance(node, ast.Attribute) and node.attr in WORDS] == []
    assert [ast.unparse(node) for node in ast.walk(tree)
            if isinstance(node, ast.Attribute) and node.attr == 'swallowed'] == []

    def reworded(step):
        verdicts = tuple(dataclasses.replace(verdict, text='in other words') for verdict in step.verdicts)
        evidence = dataclasses.replace(step.evidence, swallowed=tuple('something' for _each in step.evidence.swallowed),
                                       tracker_error='something' if step.evidence.tracker_error else '')
        return dataclasses.replace(step, name='a step', raised='something' if step.raised else '',
                                   verdicts=verdicts, evidence=evidence)
    answered = 0
    for key in SHOWN:
        for (verdict, step, record), (_line, finding) in zip(standing(key), SHOWN[key].pins):
            again = [reworded(each) for each in record]
            assert who_answers(dataclasses.replace(verdict, text='in other words'), again[-1], again) == [finding], key
            answered += 1
    assert answered == sum(len(shown.pins) for shown in SHOWN.values()) >= len(SHOWN)


def test_what_the_soak_found_is_tagged_with_what_nobody_has_measured_of_the_broker():
    """Every positive is a sequence in which something stands (on the exploration's register),
    and so it carries the rows of ``UNVERIFIED.md`` its world exercised. Where a finding rests
    on a broker behaviour nobody has measured, the tag says so: an execution report that
    trails its fill (FN-AB). (And a request the broker leaves unanswered, while FN-AK stood.)"""
    unmeasured = {key for key, behaviour in BEHAVIOURS.items() if not behaviour.verified}
    rests = {key: on_the_explorations_register(key)[0].rests_on for key in SHOWN}
    assert all(tagged and set(tagged) <= unmeasured for tagged in rests.values())
    for key, shown in SHOWN.items():
        assert 'requests.unanswered' not in rests[key], key
        assert ('latency.ack-and-execution' in rests[key]) == (shown.finding == 'FN-AB'), key


# ---------------------------------------------------------------------------
# THE RECORD, read without walking
# ---------------------------------------------------------------------------

def held_lines() -> list:
    held = the_record()
    assert held is not None, 'the fixed seed has no record: take one (see RECORDING at the foot of this file)'
    return [Recorded(*line) for line in held['walked']]


def test_the_record_is_of_the_fixed_seeds_plan_and_nothing_stands_in_it():
    """The record of the fixed seed, read and not walked: it is of seed ``FIXED``, eighty walks
    of thirty symbols, each the walk the seed's plan names in that place; its totals and its
    digest are what its walks add up to; no walk of it ended before its thirtieth symbol; and
    whatever answers for a verdict in it is a finding of the soak's register. (A record is
    only ever taken of walks in which nothing stands: RECORDING.)"""
    held, lines = the_record(), held_lines()
    assert (held['seed'], held['walks'], held['steps']) == (FIXED, WALKS, STEPS) == (1, 80, 30)
    assert [(line.scenario, line.lap) for line in lines] == list(plan(FIXED)) and len(lines) == WALKS
    counts, answered = totals(lines)
    assert held['counts'] == counts and held['answered'] == answered and held['digest'] == digest_of(lines)
    assert all(len(line.digest) == 64 and len(line.drawn) == 16 and line.ended == '' for line in lines)
    assert len({line.digest for line in lines}) == WALKS and len({line.drawn for line in lines}) == WALKS
    assert set(answered) <= {finding.id for finding in PINNED} and all(count > 0 for count in answered.values())
    assert all(len(line.counts) == len(COUNTED) and line.judged > STEPS for line in lines)
    # A trail a walk: a mark for what is given, one a symbol, and one for the end.
    assert all(len(marks_of(line.trail)) == STEPS + 2 for line in lines)
    assert all(len(line.trail) == MARK * (STEPS + 2) and int(line.trail, 16) >= 0 for line in lines)
    assert sorted(held) == ['answered', 'counts', 'digest', 'seed', 'steps', 'walked', 'walks']


def test_the_fixed_seed_walked_what_the_tier_is_for_and_met_every_floor():
    """THE FLOORS, of the fixed seed, read off its record (each walk of the seed is held to its
    line of it): fills, drops of the socket, reconnections by production's own loop, restarts,
    answers the broker was late with, conversions to market, broker events during an outage,
    runs of the start-up reconciliation and caller actions made with the link up. And what
    the record says besides: every family was walked, two or three times; the one family with
    pacing on was; walks were taken in worlds that refuse new exposure as well as where it is
    allowed; against a broker of nearly every disposition; the reconciliation ran in most of
    the walks; and some conversion placed its replacement."""
    lines = held_lines()
    counts, answered = totals(lines)
    assert below(counts) == [] and set(FLOORS) <= set(COUNTED)
    assert {'fills', 'drops', 'restarts', 'late answers', 'to-markets'} <= set(FLOORS)       # the design's five
    assert {'reconnects', 'outage events', 'reconciliations', 'connected calls'} <= set(FLOORS)    # ... and this file's
    assert all(2 * counts[what] >= 3 * floor for what, floor in FLOORS.items())        # ... with half as much again
    # The reconciliation: more runs than walks (a restarted process runs its own), and in most of the walks.
    reconciled = [line.counts[COUNTED.index('reconciliations')] for line in lines]
    assert sum(reconciled) == counts['reconciliations'] > WALKS and sum(1 for runs in reconciled if runs) >= 60
    assert max(reconciled) >= 3 and min(reconciled) == 0                # (a walk whose processes never lived 8 s)
    # Conversions: asked, and (far fewer) placing what they were asked for. No floor is under the second:
    # the least a seed has had is too small to halve (FLOORS says so).
    assert counts['to-markets'] > counts['replacements'] >= 1 and 'replacements' not in FLOORS
    # Caller actions: with the link up and with it down, and every one of them is one or the other.
    assert counts['connected calls'] > 2 * counts['outage calls'] > 0
    walked_ = [SOAKED[line.scenario] for line in lines]
    families = Counter(scenario.family.name for scenario in walked_)
    assert set(families) == set(FAMILIES) and set(families.values()) == {2, 3}
    assert families[PACED] >= 2 and sum(1 for scenario in walked_ if paced(scenario)) == families[PACED]
    refusing = sum(1 for scenario in walked_ if scenario.environment.refuses)
    assert refusing >= 20 and len(walked_) - refusing >= 40
    assert len({scenario.disposition.name for scenario in walked_}) >= 7
    assert {scenario.zmq_start for scenario in walked_} == {0.0, 2.0}
    # What the floors are of, as it was walked (the numbers themselves are the record's):
    # (It used to say as well that FN-AK answered in some walk: a process that started while a read went
    # unanswered. Nothing is swallowed at such a start any more, and FN-AK answers for nothing. What IS said
    # after one is FN-I's or FN-A's to answer for: AGAINST_THE_UNIT.)
    assert counts['outage calls'] > 100 and counts['orders'] > 500 and 'FN-AK' not in answered
    # A seed that walked too little is told which floor it did not reach.
    assert below({**counts, 'fills': 3, 'to-markets': 0}) == ['fills: 3, and the floor is 145',
                                                              'to-markets: 0, and the floor is 3']


def test_a_record_is_rendered_as_it_is_written_and_a_walk_that_differs_is_told_field_by_field():
    """The record is a literal of this file, written by ``record --write`` between two marker
    lines: what is there is what ``render`` writes of it, to the letter. And a walk of the fixed
    seed that is not its line is told which fields differ, in a person's words."""
    held, text = the_record(), Path(__file__).read_text()
    begin, end = block_of(text)
    assert text[begin:end] == render(held)
    assert text.count(f'\n{BEGIN}\n') == text.count(f'\n{END}\n') == 1          # one block, and no other
    assert all(len(row) <= 120 for row in text[begin:end].splitlines())
    line = held_lines()[0]
    found = Walked(line.scenario, ('simple.buy-100-mkt', 'fill'), line.digest, line.judged + 1,
                   tuple(zip(COUNTED, (line.counts[0] + 2,) + line.counts[1:])), line.answered, (),
                   trail=marks_of(line.trail))
    told = not_its_record(0, found, line)
    assert told.splitlines()[0] == f'walk 0 of the fixed seed ({line.scenario}, lap 0) is not its record:'
    assert f'  judged: walked {line.judged + 1}, recorded {line.judged}' in told
    assert f'  orders: walked {line.counts[0] + 2}, recorded {line.counts[0]}' in told
    assert '  drawn: OTHER SYMBOLS were drawn than are on record' in told and 'simple.buy-100-mkt > fill' in told
    assert '  digest:' not in told and '  answered:' not in told and '  trail:' not in told
    assert 'ITS WORLD FIRST DIFFERS' not in told                        # (its trail is the record's, mark for mark)
    assert f'`python tests/test_execution_model_soak.py transcript {FIXED} 0`' in told.splitlines()[-1]
    # A line as JSON holds it (what ``walks`` prints, and another process reads) is the line.
    assert as_recorded(json.loads(json.dumps(line))) == line and ''.join(marks_of(line.trail)) == line.trail
    # What is written is Python, and read back it is the record: as it is, and with a walk in which so many
    # findings answered that they go over several lines (no walk of this record has so many).
    for findings_ in (line.answered, tuple((f'FN-A{chr(65 + at)}', 100 + at) for at in range(16))):
        wide = dict(held, walked=(tuple(line._replace(answered=findings_)),) + tuple(held['walked'][1:]))
        written, read = render(wide), {}
        exec(compile(written, '<the record>', 'exec'), read)                            # noqa: S102 - its own text
        assert read['RECORD'] == wide and all(len(row) <= 120 for row in written.splitlines())
        rows = _pairs(findings_, '         ')
        assert ast.literal_eval('\n'.join(rows).strip()) == findings_ and len(rows) == (3 if len(findings_) > 9 else 1)


def test_no_record_is_taken_of_a_seed_that_is_not_green():
    """RECORDING refuses what is not a green seed, and says which it is (``unrecordable``): a walk
    in which something stands; a walk that was not taken; and walks that are, all together,
    below a floor. (That last one used to be written into this file, and said on the standard
    error alone.) On the lines of the record, each as the ``walks`` command prints a walk and
    as another process reads it: nothing is walked."""
    told = {index: {'index': index, 'stands': [], 'recorded': json.loads(json.dumps(line))}
            for index, line in enumerate(held_lines())}
    assert unrecordable(told) == ''                                     # the record as it is: of a green seed
    stood = {**told, 7: {**told[7], 'stands': [[3, 'I3/final', 'a pin', '']]}}
    assert unrecordable(stood) == ('the fixed seed is not green, and no record is taken of it: something stands in '
                                   "walks [7] ({7: [[3, 'I3/final', 'a pin', '']]})")
    untaken = {index: each for index, each in told.items() if index not in (5, 6)}
    assert unrecordable(untaken) == ('the fixed seed is not green, and no record is taken of it: something stands in '
                                     'walks [] ({}); walks [5, 6] were not taken')
    # Eighty walks, each taken, nothing standing in any, and between them they did too little: here every
    # one is the walk of a world that refuses everything, in which nothing fills.
    quiet = next(index for index, each in told.items() if not each['recorded'][5][COUNTED.index('fills')])
    refused = unrecordable({index: told[quiet] for index in told})
    assert refused.startswith('the fixed seed is below its floors, and no record is taken of it: [')
    assert f"'fills: 0, and the floor is {FLOORS['fills']}'" in refused


def test_a_walk_that_differs_from_its_record_in_its_digest_alone_is_told_the_symbol_at_which_its_world_parted():
    """THE TRAIL, on real worlds. A walk can be its record in every field but the digest: the
    same symbols, judgments, counts and findings, and something else on the wire or in the
    judge's lines. (Seventeen of the fifty-six mismatches a reviewer's seeded defects
    produced were of that kind, and all the failure then said was two digests.) The trail says
    WHERE: here two worlds of the same five symbols are the same, to the line, up to the
    fourth, and part there; a record that is the one world's line in every field but its
    digest and trail, which are the other's, is told ``digest`` and the fourth symbol. And
    what the ``transcript`` command prints of the two is the same above that symbol's
    heading and differs from that heading on: a diff of it names the lines.

    (The two worlds are one sequence judged under two ceilings. What a finding answers for
    is part of what the judge writes, and nothing but that differs.)"""
    name, names = 'out-of-a-long/nominal/long-100/prompt', 'simple.sell-40-mkt drop fill simple.sell-40-mkt settle'
    ours, theirs = [], []
    walked_ = replay(name, names, pinned=PINNED, ceilings={'FN-I': 1}, lines=ours)
    other = replay(name, names, pinned=PINNED, ceilings={}, lines=theirs)
    assert walked_.digest != other.digest and (walked_.names, walked_.judged, walked_.counts) == (
        other.names, other.judged, other.counts)
    assert len(walked_.trail) == len(other.trail) == 5 + 2
    assert [now == then for now, then in zip(walked_.trail, other.trail)] == [True] * 4 + [False] * 3
    assert [each[1:] for each in ours[:4]] == [each[1:] for each in theirs[:4]]         # the same, to the line ...
    assert ours[4][2] != theirs[4][2] and ours[4][3] == theirs[4][3]    # ... at the fourth symbol the JUDGE's differ
    assert [where for where, _mark, _judged, _carried in ours] == ['what is given'] + names.split() + ['the end']
    assert all(mark == each[1] for mark, each in zip(walked_.trail, ours))
    # Everything the digest is of is in those lines, and nothing else is: the walk's digest, made again of them.
    assert digest_of_lines(ours) == walked_.digest and digest_of_lines(theirs) == other.digest
    assert sum(len(judged) for _where, _mark, judged, _carried in ours) > walked_.judged
    assert sum(len(carried) for _where, _mark, _judged, carried in ours) > 40           # the broker's side is there
    # A record that differs from the walk in its digest (and so in its trail) ALONE:
    record = recorded_of(walked_, 0)._replace(digest=other.digest, trail=''.join(other.trail))
    assert [field for field in Recorded._fields if getattr(record, field) != getattr(recorded_of(walked_, 0), field)
            ] == ['digest', 'trail']
    told = not_its_record(13, walked_, record).splitlines()
    assert told[0] == f'walk 13 of the fixed seed ({name}, lap 0) is not its record:'
    assert told[1] == f'  digest: walked {walked_.digest!r}, recorded {other.digest!r}'
    assert told[2] == ('  ITS WORLD FIRST DIFFERS FROM THE ONE ON RECORD at symbol 4 (simple.sell-40-mkt): everything '
                       'the judge and the broker saw before that is the record\'s, to the line')
    assert len(told) == 4 and f'transcript {FIXED} 13`' in told[3] and 'a diff of the two names the lines' in told[3]
    assert parted(walked_, record) == 'at symbol 4 (simple.sell-40-mkt)'
    assert parted(walked_, recorded_of(walked_, 0)) == ''
    # ... in what is given, in the second that ends it, and where two marks have collided:
    marks = walked_.trail
    assert parted(walked_, record._replace(trail='0' * MARK + ''.join(marks[1:]))) == 'in what is given'
    assert parted(walked_, record._replace(trail=''.join(marks[:-1]) + '0' * MARK)) == 'in the second that ends it'
    assert parted(walked_, record._replace(trail=''.join(marks[:5]))) == (
        'after symbol 4: the two are the same that far, and one trail has 2 more marks than the other')
    collided = not_its_record(13, walked_, record._replace(trail=''.join(marks)))
    assert 'two marks of twenty-four bits have collided' in collided and 'ITS WORLD FIRST DIFFERS' not in collided
    # What the ``transcript`` command prints of each: the same above the heading of the fourth symbol.
    mine, others = transcribed('ours', walked_, ours).splitlines(), transcribed('ours', other, theirs).splitlines()
    assert mine[0] == f'== ours: {name}; digest {walked_.digest}' and mine[1] == f'-- what is given [{marks[0]}]'
    first = next(index for index, (now, then) in enumerate(zip(mine, others)) if now != then and index)
    assert mine[first] == f'-- symbol 4: simple.sell-40-mkt [{marks[4]}]' and mine[:first][1:] == others[:first][1:]
    assert [row for row in mine if row.startswith('-- ')][-1] == f'-- the end [{marks[-1]}]'
    assert {row[:9] for row in mine if not row.startswith(('-- ', '== '))} == {'  judge  ', '  broker '}
    assert World.current is None


# ---------------------------------------------------------------------------
# THE TIER: the walks. Every test below carries the marker, and is deselected unless
# MMR_EXEC_MODEL_TIER=3 (see OPT-IN in the module docstring).
# ---------------------------------------------------------------------------

def _identity(index: int) -> str:
    scenario, lap = plan(FIXED)[index]
    return f'{index}:{scenario}:{lap}'


@walks
@pytest.mark.parametrize('index', catalogue.shard(range(WALKS)), ids=_identity)
def test_a_walk_of_the_fixed_seed_is_its_record_and_nothing_stands_in_it(index):
    """ONE WALK of the fixed seed: thirty symbols drawn from its scenario's alphabet and what the
    soak adds, in a world of its own, each judged, every finding answering for what is on
    record for it in this walk and no more. Nothing stands, and the walk is its line of the
    record: the symbols that were drawn, the digest over everything the caller, the judge and
    the broker saw, its trail mark for mark, the judgments, what it exercised, what each
    finding answered for. A walk in which something stands is printed as the body of a pinned
    test; one that is not its record is told in which fields; and either is told the symbol
    at which its world parted from the one on record. A walk the harness could not take is
    printed too, as the pinned test of the sequence that raises its fault: no walk of the
    fixed seed fails with a bare traceback out of the walk (``a_walk_held_to_its_record``)."""
    problem = a_walk_held_to_its_record(index, on_record(index), lambda: walked(FIXED, index))
    if problem:
        pytest.fail(problem, pytrace=False)
    found = walked(FIXED, index)                            # (the walk that was just held to its line: taken once)
    assert len(found.names) == STEPS or found.ended         # (thirty symbols, unless the throttle ended it: PACING)


@walks
def test_the_walks_of_the_fixed_seed_meet_the_floors_as_they_are_walked():
    """THE FLOORS, of the walks themselves: every walk of the fixed seed this process takes (each
    once, whoever asks first), and what the eighty exercised between them. In a shard, a
    process takes its own walks and reads the others as they are on record: the shard that
    takes each of those holds it to that line. The floors are told FIRST, of the walks as they
    were walked, whether or not each is its record; then the walks the harness could not take,
    by number (they do not end the telling: the floors are of the others); then the walks that
    are not their record, by number (``the_fixed_seed_as_walked``)."""
    mine, held = sorted(catalogue.shard(range(WALKS))), held_lines()
    found = gathered(FIXED, lambda index: walked(FIXED, index), mine)
    lines, problems = the_fixed_seed_as_walked(found, mine, held)
    counts, answered = totals(lines)
    print(f'the fixed seed: {counts}; answered {answered}')
    assert mine and not problems, 'the fixed seed, as it was walked:\n  ' + '\n  '.join(problems)
    record = the_record()
    assert (counts, answered, digest_of(lines)) == (record['counts'], record['answered'], record['digest'])


def walking_elsewhere(seed: int, indices: Sequence[int], **environment: str) -> subprocess.Popen:
    """Walks of a seed taken in ANOTHER interpreter (the ``walks`` command of this file: one line
    of JSON a walk on its standard output), with ``environment`` over this process's own."""
    return subprocess.Popen(
        [sys.executable, str(Path(__file__)), 'walks', str(seed), *map(str, indices)], cwd=REPOSITORY,
        env={**os.environ, 'PYTHONPATH': os.pathsep.join([str(REPOSITORY / 'tests'), str(REPOSITORY)]), **environment},
        stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)


@walks
def test_two_more_processes_with_other_hash_seeds_walk_the_same_walks():
    """DETERMINISM, shown and not assumed: walks of the fixed seed, taken in two child
    interpreters under two values of ``PYTHONHASHSEED``, are their lines of the record, as they
    are in this process. Twelve of them, chosen by what they have: drops and reconnections,
    restarts with slow ZMQ servers, a broker that is late and one that holds back, the SDK,
    the paced family, a world that refuses new exposure, findings that answer."""
    lines = held_lines()
    special = sorted({index for index, line in enumerate(lines)
                      if paced(SOAKED[line.scenario]) or SOAKED[line.scenario].zmq_start
                      or line.counts[COUNTED.index('to-markets')] >= 2
                      or line.counts[COUNTED.index('late answers')] >= 8})[:12]
    chosen = sorted(special + [index for index in range(WALKS) if index not in special][:12 - len(special)])
    assert len(chosen) == 12 and len(special) >= 6 and any(lines[index].answered for index in chosen)
    assert sum(lines[index].counts[COUNTED.index('reconciliations')] for index in chosen) >= 6
    children = [walking_elsewhere(FIXED, chosen, PYTHONHASHSEED=seed) for seed in ('1', '20261212')]
    with ThreadPoolExecutor(len(children)) as readers:
        answers = list(readers.map(lambda child: child.communicate(timeout=1800), children))
    for child, (out, err) in zip(children, answers):
        assert child.returncode == 0, err[-3000:]
        told = [json.loads(line) for line in out.splitlines()]
        assert [each['index'] for each in told] == chosen
        assert [as_recorded(each['recorded']) for each in told] == [lines[index] for index in chosen]


@walks
def test_a_walk_replayed_by_its_symbols_is_the_walk_it_was_and_taken_again_is_the_same_walk():
    """A DRAWN walk is its scenario and its symbols (what the default suite holds of a sequence
    that is given): two walks of the fixed seed, one of them with restarts on slow ZMQ
    servers, each taken again, and each replayed by name from the symbols it drew, are the
    same walk as the one this process walked: the digest, the trail mark for mark, the
    judgments, the counts (the reconciliations among them), what answered and what stands.
    And the lines its trail was made of are everything its digest is of."""
    lines = held_lines()
    slow = next(index for index, line in enumerate(lines) if SOAKED[line.scenario].zmq_start
                and line.counts[COUNTED.index('restarts')] and not paced(SOAKED[line.scenario]))
    for index in (0, slow):
        found, ceilings, kept = walked(FIXED, index), dict(lines[index].answered), []
        assert walk(FIXED, index, pinned=PINNED, ceilings=ceilings) == found
        assert replay(found.scenario, found.names, pinned=PINNED, ceilings=ceilings, lines=kept) == found
        assert digest_of_lines(kept) == found.digest and [each[1] for each in kept] == list(found.trail)
        assert len(found.names) == STEPS and len(found.trail) == STEPS + 2


@walks
def test_a_finding_answers_in_a_walk_of_the_fixed_seed_for_what_is_on_record_for_it_and_no_more(monkeypatch):
    """THE CEILINGS OF THE FIXED SEED are its record's, walk by walk, and this is what shows that
    its walks are judged under them at all. On the unmodified code nothing else does: with no
    ceiling every finding answers for whatever has its shape, and the eighty walks are their
    record all the same (judged so, every other test of this tier passes). So a walk is taken
    against a record that has ONE verdict fewer for one finding in it: as the test of that
    walk takes it, exactly one verdict stands, of that finding's shape, and the finding has
    answered for one fewer. The world is the same world: the same symbols were drawn."""
    lines = held_lines()
    index = next(at for at, line in enumerate(lines) if line.answered)
    finding, count = lines[index].answered[0]
    fewer = tuple((each, held - (each == finding)) for each, held in lines[index].answered if held - (each == finding))
    doctored = dict(the_record(), walked=tuple(
        tuple(line._replace(answered=fewer) if at == index else line) for at, line in enumerate(lines)))
    monkeypatch.setattr(sys.modules[__name__], 'RECORD', doctored)
    assert on_record(index).answered == fewer != lines[index].answered
    found = walked.__wrapped__(FIXED, index)            # (not the walk this process keeps: that one is the record's)
    assert [shaped for _place, _kind, _pin, shaped in found.stands] == [finding]
    assert dict(found.answered).get(finding, 0) == count - 1
    assert recorded_of(found, lines[index].lap).drawn == lines[index].drawn and found.digest != lines[index].digest


# WHAT THE RECORD WAS TAKEN AGAIN OVER (2026-12-15, on the trunk with the fix units merged) that no closed
# finding explains: walk -> (the symbol, from 1; its name; the finding that answers for one verdict MORE than
# it did in the record before; that verdict as it is pinned; the unit it is a finding against). See RECORDING.
TAKEN_AGAIN_OVER = {
    29: (29, 'approve.buy-100-mkt.bracket', 'FN-I',
         'I3/final SIMX cover=290 owed=100 own=100 position=-290 reducing=100 working=100 '
         '| failed not-submitted REJECTED', 'BUG-69, commit d6be2b3f'),
}


@walks
def test_the_one_verdict_the_record_was_taken_again_over_is_the_exit_that_a_merged_unit_refuses():
    """WALK 29 OF THE FIXED SEED, and what its record carries for FN-I: ONE verdict, where the
    record of the tree the model was built on carried none. It is the cover of 100 against a
    short of 290 at symbol 29, asked right after the restart of symbol 28 in the world where
    the open-orders request goes unanswered. The broker never dropped the socket in this walk:
    the link is down because production is reconnecting to run its own setup again (BUG-69).
    Before that unit the cover was placed. So the record's one is not FN-I as it was found (an
    exit asked during an outage) seen once more: it is a finding against the unit, pinned as
    one in the pinned sequences' file, and this holds the record to carrying exactly it."""
    assert list(TAKEN_AGAIN_OVER) == [29]
    assert SOAKED[on_record(29).scenario].environment.name == 'open-orders-unanswered'
    symbol, name, finding, line, unit = TAKEN_AGAIN_OVER[29]
    steps: list = []
    found = walk(FIXED, 29, pinned=PINNED, ceilings=dict(on_record(29).answered), judged=steps)
    assert found.stands == () and found.digest == on_record(29).digest and found.names[symbol - 1] == name
    assert found.names[symbol - 2] == 'restart' and dict(found.answered)[finding] == 1
    (answered,) = [(step, verdict) for step in steps for who, verdict in step.attributed if who == finding]
    step, verdict = answered
    assert (step.kind, step.name, stated(verdict, step)) == ('call', name, line)
    assert not step.before.session_up and not step.received and step.report.final
    # ... and nobody but production took the link away: no symbol of the walk is one that does.
    assert not [each for each in found.names if group(each) == 'link'] and found.count('restarts') >= 2
    assert unit in PINNED_SEQUENCES.read_text()
    assert owed_setup(verdict, step, steps[:step.number]) == 'the link is down'


@walks
def test_no_other_walk_of_the_fixed_seed_carries_an_exit_that_was_refused_while_a_first_setup_was_owed():
    """THE RECORD, WALK BY WALK, for what its totals cannot show. FN-I and FN-A answer for the two
    ways the unit that closed FN-AK made an exit worse off (``AGAINST_THE_UNIT``), so a record
    that is taken again takes such a verdict in under one of their names, as the record of
    2026-12-15 did in walk 29. Every walk of the fixed seed that this process is given is
    taken here with its steps, and every verdict a finding answers for in it is put to the
    detector (``owed_setup``): the walks in which one is such a verdict are the ones on the
    list (``TAKEN_AGAIN_OVER``), and no other. A record taken again over another one fails
    here until that walk is on the list, with its symbol and its verdict, for a person to
    read."""
    mine, such = sorted(catalogue.shard(range(WALKS))), {}
    for index in mine:
        steps: list = []
        found = walk(FIXED, index, pinned=PINNED, ceilings=dict(on_record(index).answered), judged=steps)
        assert found.digest == on_record(index).digest, index
        ways = [(who, owed_setup(verdict, step, steps[:step.number]), stated(verdict, step))
                for step in steps for who, verdict in step.attributed]
        if any(way for _who, way, _line in ways):
            such[index] = [(who, way, line) for who, way, line in ways if way]
    assert such == {index: [(finding, 'the link is down', line)]
                    for index, (_symbol, _name, finding, line, _unit) in TAKEN_AGAIN_OVER.items() if index in mine}


@walks
def test_a_walk_that_fails_is_made_short_and_printed_and_what_is_printed_fails_the_same_way():
    """THE WHOLE OF IT, on a walk of the fixed seed and a register that lacks what the soak found:
    judged with the exploration's register, walk 7 leaves a verdict standing. It is made short
    by replaying it with symbols taken away (thirty symbols to five or fewer), printed as a
    test function, and that function, run, replays the short sequence and fails with a
    verdict of the same rule and clause."""
    found = walk(FIXED, 7, pinned=explored.PINNED)
    assert found.kinds() and found.kinds()[0] == 'I3/final' and len(found.names) == STEPS
    printed = as_a_pinned_test(found, 'seed 1 walk 7', pinned=explored.PINNED, register='explored.PINNED')
    (function,) = ast.parse(printed).body
    symbols = printed_symbols(printed)
    assert 2 <= len(symbols) <= 5 and set(symbols) <= set(found.names)
    assert f'{STEPS} symbols, made short to {len(symbols)} in' in ast.get_docstring(function)
    space = {'replay': replay, 'explored': explored, 'PINNED': PINNED}
    exec(compile(printed, '<a pinned test>', 'exec'), space)                            # noqa: S102 - its own text
    with pytest.raises(AssertionError, match='I3 a reduction of'):
        space[function.name]()


@walks
def test_a_walk_of_the_fixed_seed_the_harness_cannot_take_fails_both_tests_of_the_seed_as_they_say(monkeypatch):
    """THE FIXED SEED IS TOLD WHAT A NAMED SEED IS, on walks that are drawn and by its two tests AS
    THEY ARE. On the unmodified code no walk of the fixed seed fails to be taken, so what its
    tests do when one does would be held by nothing in the tier (they raised the fault bare,
    both of them: no function of the sequence, no floors, and no word of which walks differ).
    Here the register is one a later edit could leave behind: one finding more, whose shape
    is also FN-I's, and a verdict two findings answer for is a fault of the harness. Then:

        the test of a walk in which FN-I answers   FAILS with what the fault said and with the
                                                   pinned test of the sequence that raises it;
                                                   that function, run, raises the fault at the
                                                   symbol the walk was at
        the test of a walk in which nothing does   passes: the walk is its record all the same
        the test of the floors, in a process       FAILS, and says which walk could not be taken;
        whose shard is those two walks             the floors are met, and are of the other 79
    """
    module, lines = sys.modules[__name__], held_lines()
    untakeable = next(index for index, line in enumerate(lines) if dict(line.answered).get('FN-I'))
    quiet = next(index for index, line in enumerate(lines) if not line.answered)
    greedy = Finding('FN-X', 'anything final', ('nowhere.py:1',), (
        Shape('I3', 'final', lambda verdict, step, record: True, 'any refusal for good'),))
    monkeypatch.setattr(module, 'PINNED', PINNED + (greedy,))
    monkeypatch.setattr(module, 'walked', once_a_process(walked.__wrapped__))      # (not the walks this process keeps)
    monkeypatch.setattr(catalogue, 'shard', lambda items: [untakeable, quiet])
    of_a_walk, of_the_floors = (test_a_walk_of_the_fixed_seed_is_its_record_and_nothing_stands_in_it,
                                test_the_walks_of_the_fixed_seed_meet_the_floors_as_they_are_walked)
    of_a_walk(quiet)
    with pytest.raises(pytest.fail.Exception) as failed:
        of_a_walk(untakeable)
    head, _blank, printed = failed.value.msg.partition('\n\n')
    title = f'seed {FIXED} walk {untakeable} {lines[untakeable].scenario} lap {lines[untakeable].lap}'
    assert head.splitlines()[0] == f'{title}: the harness could not take it' and len(head.splitlines()) == 2
    assert head.splitlines()[1].startswith(f'  {lines[untakeable].scenario}: ')
    assert "I3/final in step" in head and "has the shape of ['FN-I', 'FN-X']" in head
    (function,) = ast.parse(printed).body
    symbols = printed_symbols(printed)
    assert function.name == function_name(title) and 1 <= len(symbols) <= STEPS
    assert f'this sequence raises Ambiguous at its last symbol ({symbols[-1]})' in ' '.join(
        ast.get_docstring(function).split())
    space = {'replay': replay, 'PINNED': module.PINNED}
    exec(compile(printed, '<a pinned test>', 'exec'), space)                            # noqa: S102 - its own text
    with pytest.raises(findings.Ambiguous, match=r"has the shape of \['FN-I', 'FN-X'\]") as again:
        space[function.name]()
    assert faulting(again.value) == (lines[untakeable].scenario, tuple(symbols))
    with pytest.raises(AssertionError) as floors:
        of_the_floors()
    assert not isinstance(floors.value, findings.Ambiguous)             # (which is an AssertionError too)
    assert [line.strip() for line in str(floors.value).splitlines()[:2]] == [
        'the fixed seed, as it was walked:',
        f'walks [{untakeable}] could not be taken (the test of each prints the sequence that raises its fault): '
        f'the floors are of the other {WALKS - 1}']
    assert 'below a floor' not in str(floors.value) and 'are not their lines' not in str(floors.value)


# The seeds this process walks besides the fixed one: the ones that are kept and the ones that are
# named, or its shard of them. Where it has none there is no test of them (nothing is skipped: a
# shard is decided when tests are collected).
MINE = tuple(catalogue.shard(tuple(dict.fromkeys(KEPT + SEEDS))))

if MINE:
    @walks
    @pytest.mark.parametrize('seed', MINE)
    def test_every_walk_of_a_named_seed_is_judged_and_what_stands_is_printed_as_a_pinned_test(seed):
        """A NAMED SEED: its eighty walks, each judged with the soak's register, every finding
        answering for whatever has its exact shape. Nothing may stand, no walk may fail to be
        taken, and the seed has to meet the floors. What it fails with says the floors it did
        not reach FIRST, whatever else stands; then every walk in which something stands,
        printed as the body of a pinned test (the first six of a seed made short first), and
        every fault of the harness as the pinned test of the sequence that raises it."""
        found = soaked(seed)
        counts, answered = totals(found.lines)
        throttled = sum(1 for line in found.lines if line.ended)
        print(f'seed {seed}: {len(found.lines)} walks ({throttled} ended by the throttle); {counts}; '
              f'answered {answered}')
        # A named seed is held to no ceiling: a regression whose verdicts have a pinned finding's shape shows
        # in it only as that finding answering oftener. Beside its totals, then, something to hold them to:
        print(f'  (the fixed seed, on record: {the_record()["counts"]}; answered {the_record()["answered"]})')
        if not found.green():
            pytest.fail(found.told(), pytrace=False)


# ---------------------------------------------------------------------------
# RECORDING
#
#   python tests/test_execution_model_soak.py record [--write] [--jobs N]
#   python tests/test_execution_model_soak.py walks SEED [INDEX ...]
#   python tests/test_execution_model_soak.py transcript SEED INDEX
#   python tests/test_execution_model_soak.py replay SCENARIO SYMBOL [SYMBOL ...]
#   python tests/test_execution_model_soak.py minimize SEED INDEX
#
# ``record`` walks the fixed seed, every finding answering for whatever has its shape, and
# prints the record as it would be written; with ``--write`` it replaces the one in this file
# (between the two marker lines below). It REFUSES to do either if a verdict stands in any
# walk, if a walk could not be taken, or if the walks are below a floor between them: a
# record is of a green seed (``unrecordable``). ``--jobs`` walks in
# that many processes. Taking it is a reviewed act: what changed, and why, is read before it
# is committed (``git diff`` of the block names the walks whose lines differ; the test of a
# walk that is not its line says at which symbol its world parted from the one on record;
# and ``transcript``, on the two trees, says in which lines).
#
# ``walks`` prints one line of JSON a walk of a seed (all of them, or the ones named): its
# scenario, its lap, its symbols, its line as it would be recorded (its trail in it: a mark a
# symbol), and what stands in it. ``transcript`` prints ONE walk symbol by symbol: under a
# heading for each symbol, with its mark, every line the judge wrote and every message the
# broker's socket carried in either direction; of the fixed seed, judged as its test judges
# it (each finding answering for what is on record for it in that walk). Two trees that
# disagree about a walk's digest and about nothing else are told apart by a ``diff`` of
# that: the first heading that differs is the symbol, and what follows it are the lines.
# ``replay`` plays a sequence by name and says what stands in it, step by step;
# ``minimize`` makes a walk in which something stands short and prints it as a pinned test.
#
# WHAT THE RECORD BELOW WAS TAKEN AGAIN OVER, WALK BY WALK (2026-12-15: the trunk with the fix units merged,
# against the tree the model was built on, 7ff5c530; every caller action of every walk compared on both trees).
# "No finding answers for more than it did" is true of the totals and was said of the walks, of which it is
# false in one. As it is:
#
#     77 walks   draw the same thirty symbols on both trees. 76 of their caller actions differ. In 74 the
#                orders that were sent and the answer are the same and the specification says LESS: the one
#                verdict a closed finding answered for is gone (FN-J's in 57 of them, FN-L's in 11 and with
#                it FN-D's in one, FN-K's in 5, FN-AF's in 1; three of the 74 are requests that only open).
#     walk 29    in-from-flat/open-orders-unanswered. The other two, at one instant: right after the restart of
#                symbol 28 the link is down, because production is reconnecting to run its setup again
#                (BUG-69, commit d6be2b3f). An open asked then (symbol 27, after the restart before) is
#                refused, where FN-W had answered for its placement. And AN EXIT IS REFUSED FOR GOOD THAT WAS
#                PLACED BEFORE: symbol 29, a cover of 100 against a short of 290. FN-I answers for it (0 to 1
#                in this walk, and in no other walk does any finding answer for more). That is a finding
#                against the unit, not an older one seen again: ``TAKEN_AGAIN_OVER``, and the test of it.
#     walks 58   in-from-flat/positions-unanswered and beside-an-exit/open-orders-unanswered. Other symbols are
#     and 68     drawn after the first restart, since other symbols apply: with a setup owed no opening is
#                placed (the owner's decision 17a), so nothing fills. In neither is a reduction left unplaced
#                on the trunk: walk 58 starts flat and never holds anything, and in walk 68 the 100 are sold
#                before the restart.
#
# The comparison is made by a dump of every caller action of every walk on each tree (what was held, what was
# asked, what was sent, what was said and who answered), set side by side. It is not kept in the tree; this
# paragraph is what it found, and whoever takes the record again owes the same paragraph. ONE PART OF IT IS
# KEPT, as a test of the nightly tier: every walk of the fixed seed is taken with its steps, and every verdict
# a finding answers for is put to a detector of the two ways above (``owed_setup``, which reads the steps
# before: was it the broker or the process that took the link away; has the process been reported the position
# since it started). The walks in which it finds one are ``TAKEN_AGAIN_OVER``, and no other: a record that is
# taken again over another such verdict fails until that walk is on the list.
#
# AND WHAT IT WAS TAKEN AGAIN OVER THE SECOND TIME, WALK BY WALK (2026-12-15: the trunk as of fast-batch-17,
# against the model as it stood on the trunk of c1be5015, commit 0060a8cf; every judged step of every walk
# compared on both trees: what was held, told and reported, what was asked, every frame and every cancel, what
# was said, every verdict and who answered, with the instants and the order numbers left out). In the totals
# FN-A answers for 38 where it was 40 and FN-AD for 14 where it was 15, and nothing else moved. By walk:
#
#     69 walks   are the same in every judged line.
#     8 walks    differ in words and in nothing that reached the broker: nine refusals made before the trader
#                is asked now say "nothing was sent" (BUG-182), and ten cancel-alls ask for, and name, only the
#                orders that are working, where a cancel was written for every order number the book had ever
#                held (D39, decision 12).
#     walk 45    second-instrument. The same thirty symbols. Three cancel-alls, as above; one of them is asked
#                while the link is down with nothing working, and is now ANSWERED (there is nothing to cancel)
#                where it raised: FN-AD's one verdict of this walk is gone.
#     walk 30    lag/exec-late. The same thirty symbols, and ONE ORDER FEWER: A PROTECTIVE STOP THAT WAS PLACED
#                IS REFUSED FOR GOOD. Symbol 26, a stop over 320, asked a twentieth of a second after the direct
#                exit of symbol 25. That exit used to wait a tenth of a second for a quote, and waits for none
#                since D41 (BUG-66): the stop is now asked while the execution of the fill before (symbol 22) has
#                still not been delivered, the process believes 280 are held, takes the stop of 320 for an
#                opening and refuses it, journaled REJECTED. FN-AB answers for it (`I3/final`), as it answers for
#                the two stops before it in the same walk on BOTH trees (symbols 23 and 24, asked in the same
#                window). Where it was placed, the exit of symbol 28 asked it back for room that was there, and
#                FN-AB answered for that instead (`I8/unneeded`): 5 before and 5 now, and the exit of symbol 28
#                goes out on both. It is FN-AB as it was found, at one more instant, and not a
#                thing the unit does to a stop: the same stop asked in the same state is refused the same way on
#                the tree before (`simple.buy-100-mkt partial protect.stp`, both trees, I3/final). What the unit
#                changed is how soon the next request of a walk is asked. Said here because the totals do not
#                show it; reported with the adaptation, under what a merged unit made worse, as that and no more.
#     walk 59    lag/position-late. Other symbols are drawn from the 28th on. At symbol 26 a direct exit of 40
#                used to go out BESIDE a working exit of 100 on a position report that landed while it waited
#                for its quote (the fourth way an order was read on the report: ``CLOSED``), and the fill that
#                followed took the position short by 40. It now takes the working exit's place, names it, and
#                the position ends at 20; the walk then goes another way. FN-A answers for 11 where it was 13.
#
# No walk has a verdict that stands, on either tree, and no finding answers for more in any walk than it did.
# Of the caller actions that are the same symbol at the same place of the same walk on both trees (all but the
# last three of walk 59), ONE differs in what it put on the wire: the stop of walk 30, symbol 26.
#
# AND THE THIRD TIME, WALK BY WALK (2026-12-16: the final trunk, fast-batch-26, against the model as it stood on
# the trunk of fast-batch-17, commit fc53e97d; every judged step of every walk on both trees, compared as the
# second time). All 80 walks draw the same thirty symbols on both trees. The digest of 73 of them moved, for a
# reason that is the harness's own: the simulated gateway says the type of a quote's data before its first
# price (D60), a line more of the broker's side for every quote. In the totals: one order more (761), FN-AD
# answers for 12 where it was 14, FN-C for 50 where it was 47, and FN-I FOR 95 WHERE IT WAS 94. By walk:
#
#     75 walks   are the same in every judged line.
#     walks 10   beside-an-exit and unreadable-quote, in the world whose quote is IBKR's unset sentinel: one and
#     and 19     nine margin previews fewer. An opening there is refused before its preview (D60, decision 7),
#                where it was previewed and then refused. Nothing else differs.
#     walk 36    slow-broker/ack-held. Five lines of the book: two orders are acknowledged when the direct exit
#                of symbol 8 is judged, where they were not. That exit displaced the caller's stop, and since
#                D57 such an exit waits, bounded, for the broker's verdict and reads the open orders again. No
#                frame, answer or verdict differs.
#     walk 4     every-class.unacknowledged. Two conversions to market of an ENTRY asked with the link down are
#                answered with a refusal where they raised (D61): FN-AD's two verdicts of this walk are gone.
#     walk 43    attached-legs, from flat. ONE ORDER MORE, AND TWO FINDINGS ANSWER FOR MORE: FN-C for 6 where it
#                was 3, FN-I FOR 1 WHERE IT WAS NONE. Symbol 19, a cover of 100 against a short of 180 that the
#                broker rejects inside the call: the working cover it had displaced is PUT BACK, where it was
#                named and lost (D36, the owner's decision 4: the order more). The book is another from there.
#                At symbol 25 a cover of 100 against a short of 300 meets three covers of the caller's (the one
#                that was put back among them, and a waiting leg) where it met two, takes them for 300 working
#                against 300, and cancels all three to go out itself: FN-C, three verdicts, and ONE cover is
#                left working where three orders were. At symbol 29, with the link down, a cover of 100 then has
#                room beside that one, is not deferred behind covers it would have to displace (RETRYABLE, on
#                the tree before), and goes on to be refused for want of a link, journaled REJECTED: FN-I. Both
#                are the findings as they are pinned, met in the book a put-back leaves, and neither is a thing
#                the unit does: on both trees the same exits displace the legs of a resting entry (FN-C's pinned
#                sequence) and are journaled REJECTED behind a dropped link (FN-I's), and no sequence of tier 2
#                that drops the link or attaches legs differs between the trees but for the put-backs
#                themselves. NOT REPLAYED on the tree before in the book of this trunk: that is an argument
#                from the two findings' own sequences, and is said as one. FOR SYMBOL 25 IT IS ALSO A
#                MEASUREMENT (the review of this pass): the tier-2 sequence `simple.sell-40-mkt >
#                approve.buy-100-mkt.bracket > simple.sell-40-mkt` of rejections/nominal/long-100/prompt/d3 has
#                FN-C answering for three I8/unneeded, one of them the caller's genuine working exit (SELL 40
#                MKT, cancelled with the two waiting legs though the new exit fits beside it), and every judged
#                line of it is the same on the trunk of fast-batch-17 and on this one. That shape was on record
#                before D36; what the put-back changed in this walk is the book it met.
#
# No walk has a verdict that stands, on either tree. In ONE walk findings answer for more than they did (walk
# 43: FN-C by three, FN-I by one), and the totals show it this time. Reported with the adaptation.
#
# AND THE FOURTH TIME, WALK BY WALK (2026-12-18: the published tree with unit W1 on it as it was revised to the
# owner's answers of that day, against the published tree, 1a9a55c5; the record was printed by `record`, and the
# seven walks whose lines differ were then written out with `transcript` on both trees and set side by side,
# judged step by judged step). W1 makes an order wait, before the order lock, where the trader knows that its
# position picture is behind or incomplete: after a fill of its own, for as long as the size the broker tells is
# not the size its fills explain, and at most until 2 s after the latest of them; and up to 2 s on a connection
# whose positions are unread. Everything below is that. In the totals: 757 orders where there were 761, FN-A
# ANSWERS FOR 27 WHERE IT WAS 38, and FN-I FOR 96 WHERE IT WAS 95, all of it in walk 59. By walk:
#
#     73 walks   are the same in every judged line.
#     walks 1,   lag and every-class.fill-unreported against `position-held`. The clock alone: one, two, three and
#     20, 49,    four requests are judged later, each the first order asked inside two seconds of a fill whose
#     78         position report the broker is holding back. Nine of the ten by 1.95 s (the bound runs from the
#                FILL, and the caller arrived 0.05 s after it) and one by 1.8 s (asked 0.2 s after its fill). The
#                same symbols, frames, answers and verdicts. An order asked more than two seconds after such a
#                fill does not wait at all.
#     walk 58    in-from-flat, in the world whose positions request goes unanswered. The clock alone: two openings
#                (symbols 19 and 23), each asked on a new connection whose set-up is owed, are judged exactly
#                2.0 s later and refused as they were.
#     walk 30    lag/exec-late. The clock, and the position ONE EXIT is judged on. Symbol 30, a direct SELL of 40:
#                a BUY of 100 has filled in three parts, and the broker is 0.3 s late with each execution report.
#                The first report arrives as the exit is asked, and the order status in it already says that all
#                100 have filled (the simulated gateway builds a status when it is delivered), while the position
#                message with it carries the first part alone (320). The trader has been told of fills that the
#                size told does not reflect, and the exit waits 0.25 s, for the position messages of the other two
#                parts. It is then judged with 380 told, which is what is held, where it was judged on 320. The
#                same frame (SELL 40 at the market) and the same answer; no verdict on either tree. It is the
#                unit's first state, met where a status runs ahead of its executions, which is a thing of the
#                simulated gateway (`fill.report` of UNVERIFIED.md) and has not been measured.
#     walk 59    lag/position-late. ANOTHER WALK FROM SYMBOL 5 ON. A direct SELL of 40 asked with nothing held
#                (the exit before it has filled, and its position report is half a second behind) waits 0.55 s,
#                is read on the true position, is previewed and placed as the opening it is; it used to go out
#                as an exit on a report of 100 (`I1b/value`, FN-A). Other symbols apply from there, and 50 steps
#                are judged where 52 were. FN-A answers for nothing where it answered for 11. AND FN-I FOR 1
#                WHERE IT WAS NONE: the last request of the walk (symbol 29, an approved exit of 100 with 60
#                held) is asked right after the BROKER dropped the socket (symbol 28, `drop`), is refused for
#                want of a link and journaled REJECTED. That is FN-I as it was found, an exit asked during an
#                outage, met where this walk now ends; the link is not down because production took it down, so
#                it is no entry of ``TAKEN_AGAIN_OVER``.
#
# No walk has a verdict that stands, on either tree. In ONE walk a finding answers for more than it did (walk
# 59: FN-I by one). No request of any walk waits outside the states the unit names. (On the unit AS IT WAS FIRST
# BUILT, 2026-12-16, a record was taken that is not in this history: there walks 28 and 66, against brokers whose
# position reports are prompt, each had an exit judged 2.0 s later with no fill behind it - after a restart the
# end of an order that had partly filled before it was taken for a fill seen now. The revision repaired that, and
# both walks are the published tree's again, line for line; `tests/test_execution_reach.py` holds the sequence.)
#
# AND THE FIFTH TIME, WALK BY WALK (2026-12-19: the unit's one bound raised from 2 s to 3 s by the owner's decision
# of that day, against the published tree with the unit at 2 s, 44a61721; the record was printed by `record`, and
# the five walks whose lines differ were then written out with `transcript` on both trees and set side by side:
# every line with its clocks taken out, and the clocks compared apart - the instant a step was judged at, the
# instant of a frame at the socket, the time an execution or a completed order carries, the broker's answer to
# "what time is it"). IN THE TOTALS NOTHING MOVED: 757 orders, the same twelve counts, and every finding answers
# for what it did, walk by walk. By walk:
#
#     75 walks   are the same in every line.
#     walks 1,   lag and every-class.fill-unreported against `position-held`. Clocks alone, in every judged line
#     20, 49     and every frame: one, three and three requests take longer, and what follows each is that much
#                later. Six of the seven are the requests that waited on the tree before, each exactly 1.0 s
#                longer: the first order asked inside the bound of a fill whose position report the broker is
#                holding back (2.95 s where 1.95, three times; and, with what the request takes besides its wait,
#                2.9 where 1.9, 3.05 where 2.05 and 3.1 where 2.1). THE SEVENTH DID NOT WAIT BEFORE: walk 20,
#                symbol 14, an approved BUY of 100 at a limit that is asked 2.05 s after a partial fill (two
#                `settle`s stand between them). That is outside two seconds and inside three: it waits the 0.95 s
#                that are left of the bound, and is then the request it was, to the frame and to the answer.
#     walk 58    in-from-flat, in the world whose positions request goes unanswered. Clocks alone: the two openings
#                (symbols 19 and 23), each asked on a new connection whose set-up is owed, take 3.1 s where 2.1
#                and are refused as they were.
#     walk 78    every-class.fill-unreported against `position-held`. Four requests take exactly 1.0 s longer (2.95
#                s where 1.95, twice; 3.0 where 2.0, twice). AND ONE THING IN IT IS NO CLOCK, though a clock made
#                it: where production's START-UP RECONCILIATION falls. Production runs it once a process, eight
#                seconds after the first connect, and it asks the broker for every open order and every execution
#                (report-only; nothing reads its report). On the tree before, the gateway restart of symbol 14 came
#                at 4.75 s and production had reconnected by 6.75 s: at 8.0 s the reconciliation asked, and was
#                answered (twenty lines of the broker's side). Here two requests before that symbol wait a second
#                longer each, the restart comes at 6.75 s and the reconnection at 8.75 s: at 8.0 s the link is
#                down and the reconciliation asks nothing. ib_async numbers requests and orders from one counter,
#                so every order placed after it carries a number one lower than on the tree before (the executions
#                request had taken one). With those twenty lines taken out and the numbers put in step, every line
#                of the walk is the tree before's but for its clocks: the same symbols, frames, cancels, answers
#                and verdicts, and the run of the reconciliation is counted on both trees (it returned). It is the
#                harness's doing and not the unit's: a symbol of a walk comes when its turn comes and not at an
#                instant of its own, so WHERE a timer of production falls among a walk's symbols moves with every
#                wait before it.
#
# No walk has a verdict that stands, on either tree, and no finding answers for more or for less in any walk.
# Thirteen requests of the 80 walks take another time: twelve take exactly one second more, and one (walk 20,
# symbol 14) waits where it did not wait. No request of any walk waits outside the states the unit names.
# ---------------------------------------------------------------------------

BEGIN = '# --- THE RECORD OF THE FIXED SEED: begin (written by `record --write`: see RECORDING) ---'
END = '# --- THE RECORD OF THE FIXED SEED: end ---'
TRAILED = 16                        # the marks of a trail on one line of the record


def as_recorded(recorded: Sequence) -> Recorded:
    """A line as JSON holds it (lists), as it is on record (tuples)."""
    scenario, lap, drawn_, digest, judged, counts, answered, ended, trail = recorded
    return Recorded(scenario, lap, drawn_, digest, judged, tuple(counts),
                    tuple((finding, count) for finding, count in answered), ended, trail)


def block_of(text: str) -> tuple:
    """(where the record's block begins in the text of this file, where it ends): from the marker
    line that begins it to the end of the one that ends it. As LINES: the two constants above
    hold the same words, in quotes."""
    begin = text.index(f'\n{BEGIN}\n') + 1
    return begin, text.index(f'\n{END}\n', begin) + 1 + len(END)


def _mapping(name: str, mapping: Mapping, width: int = 112) -> list:
    """A mapping of the record as lines of this file, none longer than ``width``."""
    lines, line = [], f'    {name!r}: {{'
    for key, value in mapping.items():
        item = f'{key!r}: {value!r}, '
        if len(line) + len(item) > width:
            lines.append(line.rstrip())
            line = '        '
        line += item
    return lines + [line.rstrip().rstrip(',') + '},']


def _pairs(answered: tuple, indent: str, width: int = 112) -> list:
    """What answered in a walk, as lines of this file: its ``repr``, broken between two of its
    pairs wherever a line would be longer than ``width``."""
    text, lines = repr(answered), []
    while len(indent) + len(text) > width:
        cut = text.rfind('), (', 0, width - len(indent))
        if cut < 0:
            break
        lines.append(indent + text[:cut + 2])
        text = text[cut + 3:]
    return lines + [indent + text]


def render(held: Mapping) -> str:
    """The record as it is written into this file, between its two marker lines."""
    lines = [BEGIN, 'RECORD = {', f"    'seed': {held['seed']}, 'walks': {held['walks']}, 'steps': {held['steps']},",
             f"    'digest': '{held['digest']}',", *_mapping('counts', held['counts']),
             *_mapping('answered', held['answered']), "    'walked': ("]
    for each in held['walked']:
        line = Recorded(*each)
        marks = marks_of(line.trail)
        trail = [repr(''.join(marks[at:at + TRAILED])) for at in range(0, len(marks), TRAILED)] or ["''"]
        answered = _pairs(line.answered, '         ')
        lines += [f'        ({line.scenario!r}, {line.lap}, {line.drawn!r},',
                  f'         {line.digest!r},',
                  f'         {line.judged}, {line.counts!r},',
                  *answered[:-1], f'{answered[-1]}, {line.ended!r},',
                  *(f'         {part}' for part in trail[:-1]), f'         {trail[-1]}),']
    return '\n'.join(lines + ['    ),', '}', END])


def unrecordable(told: Mapping) -> str:
    """Why NO RECORD IS TAKEN of what the walks of the fixed seed came to, and '' where one is.
    ``told``: its number -> what the ``walks`` command printed of a walk. A record is of a GREEN
    seed, as a named seed is green: every walk taken, nothing standing in any, and every floor
    reached by them all together. (A record that is below a floor used to be written, and said
    so on the standard error alone: the default suite then failed on the record it was given.)"""
    standing_ = {index: each['stands'] for index, each in sorted(told.items()) if each['stands']}
    if standing_ or sorted(told) != list(range(WALKS)):
        untaken = sorted(set(range(WALKS)) - set(told))
        return (f'the fixed seed is not green, and no record is taken of it: something stands in walks '
                f'{sorted(standing_)} ({standing_})' + (f'; walks {untaken} were not taken' if untaken else ''))
    short = below(totals([as_recorded(told[index]['recorded']) for index in range(WALKS)])[0])
    return f'the fixed seed is below its floors, and no record is taken of it: {short}' if short else ''


def walks_command(arguments: list) -> None:
    seed, indices = int(arguments[0]), [int(index) for index in arguments[1:]] or list(range(WALKS))
    for index in indices:
        scenario, lap = plan(seed)[index]
        found = walk(seed, index, pinned=PINNED)
        print(json.dumps({'index': index, 'scenario': scenario, 'lap': lap, 'names': found.names,
                          'recorded': recorded_of(found, lap), 'stands': found.stands}), flush=True)


def transcript_command(arguments: list) -> None:
    seed, index = int(arguments[0]), int(arguments[1])
    scenario, lap = plan(seed)[index]
    kept: list = []
    ceilings = dict(on_record(index).answered) if seed == FIXED else None       # (as the test of that walk judges it)
    found = walk(seed, index, pinned=PINNED, ceilings=ceilings, lines=kept)
    print(transcribed(f'seed {seed} walk {index} (lap {lap})', found, kept))


def record_command(arguments: list) -> None:
    jobs = int(arguments[arguments.index('--jobs') + 1]) if '--jobs' in arguments else 1
    children = [walking_elsewhere(FIXED, range(job, WALKS, jobs)) for job in range(jobs)]
    with ThreadPoolExecutor(len(children)) as readers:      # (every child is read as it writes: none waits on a pipe)
        answers = list(readers.map(lambda child: child.communicate(), children))
    told: dict = {}
    for child, (out, err) in zip(children, answers):
        if child.returncode:
            raise SystemExit(f'a walk of the fixed seed could not be taken: no record is taken of it\n{err[-3000:]}')
        told.update((each['index'], each) for each in map(json.loads, out.splitlines()))
    refused = unrecordable(told)
    if refused:
        raise SystemExit(refused)
    lines = [as_recorded(told[index]['recorded']) for index in range(WALKS)]
    counts, answered = totals(lines)
    held = {'seed': FIXED, 'walks': WALKS, 'steps': STEPS, 'digest': digest_of(lines), 'counts': counts,
            'answered': answered, 'walked': tuple(tuple(line) for line in lines)}
    if '--write' not in arguments:
        print(render(held))
        return
    path = Path(__file__)
    text = path.read_text()
    begin, end = block_of(text)
    path.write_text(text[:begin] + render(held) + text[end:])
    print(f'the record of seed {FIXED} is written: {counts}; answered {answered}', file=sys.stderr)


def replay_command(arguments: list) -> None:
    found = replay(arguments[0], arguments[1:], pinned=PINNED)
    print(f'{found.scenario}: {SEPARATOR.join(found.names)}\n  {dict(found.counts)}; answered {dict(found.answered)}')
    print(what_stands(found) + '\n' + found.told if found.stands else '  nothing stands')


def minimize_command(arguments: list) -> None:
    seed, index = int(arguments[0]), int(arguments[1])
    scenario, lap = plan(seed)[index]
    found = walk(seed, index, pinned=PINNED)
    if not found.stands:
        raise SystemExit(f'nothing stands in walk {index} of seed {seed} ({scenario}, lap {lap})')
    print(what_stands(found) + '\n')
    print(as_a_pinned_test(found, f'seed {seed} walk {index} {scenario} lap {lap}'))


# --- THE RECORD OF THE FIXED SEED: begin (written by `record --write`: see RECORDING) ---
RECORD = {
    'seed': 1, 'walks': 80, 'steps': 30,
    'digest': 'c844d056e144af57484baa64a0cb97fdd3d7b0b829bc44a5b8b2d5a678a54ab9',
    'counts': {'orders': 757, 'fills': 305, 'drops': 158, 'reconnects': 108, 'restarts': 106,
        'late answers': 50, 'to-markets': 15, 'outage events': 93, 'outage calls': 420, 'reconciliations': 115,
        'replacements': 3, 'connected calls': 998},
    'answered': {'FN-A': 27, 'FN-AB': 5, 'FN-AD': 12, 'FN-AE': 1, 'FN-B': 6, 'FN-C': 50, 'FN-H': 86,
        'FN-I': 96, 'FN-K': 2, 'FN-M': 17, 'FN-T': 13, 'FN-W': 61},
    'walked': (
        ('in-from-flat/nominal/flat/prompt', 0, '90d715c693c67c09',
         '40d296c4c48bc302341853f38e63747fc9e53feaf64a929a2b497075312570a2',
         50, (10, 2, 3, 1, 2, 0, 0, 0, 10, 0, 0, 8),
         (('FN-C', 2),), '',
         '212ffed87dfdf468cc66550c12ff66f90e00d86287be20e33f6576252fec09bc6ea27f14f0caf404c4485459b94ce555'
         '12f3e875649d2b2eabccdc706030a89c2b058faaffeb69daa591745fbeed242f56c982828005774d8fd7b8fd4b9267d9'),
        ('lag/nominal/long-100/position-held', 0, '03bf15fc486326ae',
         '63251f0fc0fcae2cf0214b1dd657e233e3022b104e4a26c6d508c11facffce75',
         48, (13, 6, 2, 2, 0, 3, 0, 3, 2, 1, 0, 12),
         (('FN-A', 1), ('FN-I', 1)), '',
         '61d6ae37e10aa2729e43d6bff96c5bab986eec056cc022d552f9c869a2d00f6a7abe51dfeb4790a8c06cacf130f86073'
         '4a8c9c430cbb97ab3bd1dd8763363e31fc06ee2bdcd9a09ad1416ed160e9d647ee559fbe1d5fc9fdaba8e720b99c4e32'),
        ('out-of-a-long/daily-loss/long-100/prompt', 0, '3d11e9245cbdac85',
         '971728f01611cd27606e0b7f37e839d96ed8ca72aa0f9b80e42a1cc9897e5418',
         53, (7, 4, 2, 2, 1, 0, 0, 1, 9, 2, 0, 10),
         (('FN-I', 7),), '',
         'df4035a9b874ae6f06075c67256431b5f920cefc1f29971c4da839d6acbf4824b99707e6c35c5180e215f6cdedd3f697'
         '05f95e79d5be353b279f9c9c10aa8f500e995ba7179d290bfc7a6a34a95c7e09af8e57e5714fd0f4b03068ceeb5b4636'),
        ('refused-from-flat/restore-marker/flat/prompt', 0, '7b9d55213e48ed15',
         'bfd046afe530b564235df1a44e8421647782a5d02ba8943e8277ad9fc801dbf9',
         50, (0, 0, 3, 1, 2, 0, 0, 0, 7, 2, 0, 11),
         (), '',
         '27bc1c2c87d4984c64442ab100a29af03b11085ff5bc4dcc7d0cd2748c7197d71a84f59dcb68e2467960321caa039689'
         '3a890e1b33e5cac214a68996562e46189b223d57bb80d5535e03c4931ab51efd606e16536d13ad0cd9c1b61ce2df94ca'),
        ('every-class.unacknowledged/nominal/long-100/ack-held', 0, '12dc65f74663d004',
         '103f617c0926329155b50fc94e9b94f6dfb6b29bbe38aea651aec29151419fcd',
         55, (17, 4, 1, 1, 1, 1, 2, 4, 3, 2, 0, 18),
         (('FN-B', 2), ('FN-H', 4)), '',
         '09ce2c1c7fc7dce093ade5c05f0b0ea3fc98ca38d4f05024180ea2b30a7e1823724942917dfd8dea04ad794f2af5e4f5'
         '762b3934638515502d3aef7ea7d70832abe080508cfdc1b09fca8ae9d53b8e2de4271ef3800df6da1e6d51696b6a4e11'),
        ('two-owners/nominal/long-100/prompt', 0, '812c6b4f02abcdd7',
         '8e5e50667a7f7826486c4bf58e8fa98bbd1ffd75e24aa37f357fd6092f08e809',
         49, (7, 1, 3, 2, 1, 0, 0, 0, 9, 1, 0, 8),
         (('FN-I', 7),), '',
         '5c1451f7c9e4c2a45db0e66c684b23c24c9bd2230d78336c4a3203a4db285d917f8b27ab3c5afedf57020d71379d9065'
         'e179b76b8a6f748220f6918f698aa2e4e30eea0efacc2723a3b01ae46da0c70fb466f430fe34fb48cca23974bd96c090'),
        ('approver-tier/approver-tier/long-100/prompt', 0, 'ff06449faa31e6f8',
         'b37ff4ecec052ddeb296d9c62bb57bc9f391ba4fddd3658a61eea15fd88fed02',
         48, (4, 5, 2, 2, 2, 0, 0, 1, 3, 3, 0, 11),
         (), '',
         '3a615aaa0335da3f304bec6489f2dcd45c643940bb3ebc30af692bb0721657f146e91b23e812dcc5e0bed2754a9cca96'
         '729224d106dd70441a8992c7fd85157e38a00d05a9b9cefb5ec9f0f8195fba3b8d6a2c9a3045cf7fb790103de34b813b'),
        ('slow-broker/nominal/long-100/cancel-held', 0, 'f65842257aeb94c0',
         'c9c2fd1e1cd11af5330da79adc5f7a2ed3889654672c2d4f5399ef56f9432ec6',
         45, (5, 5, 2, 1, 2, 1, 0, 2, 5, 3, 0, 8),
         (('FN-I', 4),), '',
         '75c9fd9c6858e7bcac48be400e0860fd1fd7d3f6462d2926dc9771b660c3ff59e73d1852c987aa08b8a8d42005f3aa5d'
         '7e5686520634a77e4e1477cf4a365b7e9307ae9e45454095e1c280bb664e851bde8a841e982a3223bf136787573ca621'),
        ('link-and-process/no-gate/long-100/prompt', 0, 'c19ec2796b20189c',
         'c8d31d0d5c680a6e85a0e603423851c6f2f94907c358df60c5bebe856d4b49fe',
         53, (0, 0, 1, 1, 1, 0, 0, 0, 17, 0, 0, 4),
         (('FN-I', 10),), '',
         'e25f22c81a95d807647631d43eac8bc5639b214cb3c5d83674c560014752a8e0a8a85f7d55b2cf6d4d51fb29d0dc6a48'
         'c6fc1939dce4a871ea5aede5a26f40c59f4ed5cb395db553b9eed0c22b760e2bb2ebb54c8e72804c79483f7dc2acf33b'),
        ('every-class/nominal/long-100/prompt', 0, '8fdb7086c6adb941',
         'f926de8dfdf12512fb2a26d5e14e1906e04e476c45f72e3fa9f43a0d6d896ac9',
         52, (20, 5, 1, 1, 0, 0, 1, 0, 1, 1, 1, 17),
         (('FN-C', 1), ('FN-H', 22)), '',
         'edef0fa60aa5ffca85ac02961078beee5a88c58d1ab945c7c6a35ca87d9281c04d227e71c83ea29c9b6658363c5682a4'
         '6a834581f7cd454ae7f07ff6ff7f241270997eb012fbf98582a49d93186b1890176a5cafa98f7b063454d79a6f626fb9'),
        ('beside-an-exit/quote-unset/long-100/prompt', 0, '294650b0ccdbdb5e',
         '99bd632e7ab88eecd4d4c7e01a019786e94eb7501a19f4511f2caa2eba0b5b97',
         52, (3, 1, 3, 1, 2, 0, 0, 0, 10, 1, 0, 9),
         (), '',
         'ec04aeb145f97ee39f5e0132bd1f0133c0c18d7a3b4431cd87e889196961f1cc526ddba0b9c6502df15fb2cb4e848760'
         '0f56c9693dec262c34666d6f7e85489223b48a89ed7af27d0c177091cad1345c6590fa806e58b1d59b0f20ba23f90710'),
        ('proposals/approval-required/flat/prompt', 0, 'a4f6cc2b2e76121a',
         'ab8aa959ab32c3775bfb97fd8b79dbd57978ba4ff99603349d2872d7defb8be4',
         54, (6, 4, 1, 1, 1, 0, 2, 1, 0, 2, 0, 20),
         (), '',
         '0c9f33df74bbb246a6481355cad38efd96a4c9987c069ee57b8f314eb1b67fac17f7322695d89993ca98301485c1f935'
         'e69e17302b92eaddf9aa222619b6b42659671b8036f6273098f7de3dd10acd97b513b0c9d5ef528e7c911c0e4a63054b'),
        ('conversions/nominal/long-100/cancel-held', 0, 'bd2690ac8e8fd8f7',
         '332a6d4339e7ade2c3eddc4ce0dfe50caeb583cce935b5fd7870c0f455ec53f4',
         52, (14, 1, 0, 0, 3, 3, 2, 0, 0, 3, 0, 20),
         (('FN-C', 16),), '',
         '75c9fd199b73c12fe368c750d6bcb269612aa5a80488b376520b23d27aa70a30bf5c61f72725c0fde48394a5667225ee'
         'd7c0fbb87fb70c18c65274f23959eb9c12d5fc5fb537bb8e67177049f81297f7bdde8aaa478ac44405fdefcfaa3047af'),
        ('boot-interleavings/nominal/long-100/prompt/zmq-2s', 0, '889318e62337098d',
         '708d60d56febaf0ff151ad291880f6c7f4b25dddced4c0204ae88773a72c5708',
         56, (14, 7, 2, 2, 3, 0, 0, 2, 0, 2, 0, 18),
         (('FN-T', 9),), '',
         'dac1ee65eceb1783e4b9d7297aa7e652bcd519a2b0a74ac15de55bc00f46743e22aa8f190a8750d23b5845e75937acc9'
         '23d696321c6bdfab5e1a8b03788fe623e134e2459389d380246fdc14e8d3adcb0c72638861ee27d4df8353094238db2f'),
        ('attached-legs/nominal/long-100/prompt', 0, 'db446418e76057d9',
         '7b5c28b39d89de2fb94f8dc05eee3c19d41044ceb6971c80c7dc3c658921cdcc',
         45, (13, 2, 1, 1, 0, 0, 0, 0, 0, 1, 0, 13),
         (), '',
         '5c145112b05f966d1146018fadd09faf6f77752fd9a488487053fc46bd07a9589acaba591dc83c128f3e69607a7548eb'
         '7f7269bd3993a45e3a0e1ac11c582171b2f05db38fcab45cfc0b73cd251bcc5961848a634a5fde18bbefcfb24a80b9f4'),
        ('sessions/overnight/flat/prompt', 0, 'e6c4559388800751',
         '053e9feacfaef5e524becee92c063e32fc46888bdb51934b64152cefb9caf9bc',
         54, (7, 0, 3, 1, 2, 0, 0, 1, 5, 3, 0, 15),
         (), '',
         '5255b9eaaac83b7cc16fa229e28fc501d72de775f3196e8b39b50b2f1a86e474461e86208c85910417b69b4eb23a889a'
         'df40ecd00c8015b9bedd0e4bdca426ba098d2de1cd4f00eb500f02e170c26054a304c282db8922a61cccb651f6b8afb4'),
        ('second-instrument/nominal/long-100+y/prompt', 0, '09e59b366cbe5116',
         '1602ad6d66070b68b38592ec31137941ca12ee0f775398e75a53c81c65300d44',
         49, (6, 4, 3, 2, 2, 0, 0, 3, 8, 3, 0, 7),
         (('FN-AD', 1), ('FN-I', 5)), '',
         'e28d58db6026749ae24d235a45dfca6fa72030afe667b6443615eeaf5035c7b334a9610ea72f222ce6cca18436be24c0'
         'c6d4f6cd4ee4c16e2436d9e69753fa4256513eaa11a0c6a2785fc2831a3fe1664ef8b2f6c614a0ac57725ddacae82d5a'),
        ('turnover/turnover-cap/flat/prompt', 0, '1a4f504c67e98867',
         '45b6706a76c8a97db20afebeb71f5694d9bc2773101d2917730167bb54c5b9d9',
         53, (1, 0, 1, 1, 2, 0, 0, 0, 13, 1, 0, 8),
         (('FN-M', 6),), '',
         '26526d794c80ad2f3b834b8d7bdfff3d1959ece16aea7c61ddbf5ef6f6d573284ffd12770e61a00cdfc3b6abc6184525'
         '1a0ffa7399209d1d8283dafc071aa80077b5ba6516d511adda06fa7b6b685cf6480e364acde973f9ecd2579ed45aa92e'),
        ('outage/nominal/long-100/prompt', 0, '6bca4368af89ed1a',
         '9e6203c6d45fd9edfa1539cef4490f4337ce423b247c0aa1e6dda0db10dcd306',
         54, (18, 2, 3, 1, 4, 0, 0, 1, 1, 2, 0, 18),
         (), '',
         'b5bbaa8177dbed302c81827346fa019fffb070f9677ee31825f637dfb41aa1a013b9c0cc0fec16d4c6ad50df3f652dad'
         '47a2254a586fb292f23847c82fc707926341ccf9a4607f262342c7ed3f05ee559efd023ce4d1ca9c83a46a192cf065a6'),
        ('unreadable-quote/quote-unset/long-100/prompt', 0, 'c69e492e5e1a8a74',
         '85a3be666c175b6ee8204a03440a5ed1fc9424f6962615aeba3fe72b6d891fac',
         55, (7, 2, 2, 1, 0, 0, 0, 1, 3, 1, 0, 18),
         (), '',
         '4c3a7b0d1f3d6623497fb239058d44bffc08918c21c43f5952a5c40da140f7313353926968583bef40986735d5d466ea'
         '98896e07300a3990893aafb521a15353fe33be235b9cac530e6378cb55b82bf24e50f8386b8e903b8c5ef616528d912c'),
        ('every-class.fill-unreported/nominal/long-100/position-held', 0, '4390ec5b2d37a9e9',
         '95004abb861eb3b1d64162b555fba7ed1b719a792a7e9b18ac7d6ecfda92cc37',
         50, (8, 6, 3, 2, 2, 0, 0, 1, 5, 2, 0, 10),
         (('FN-A', 2), ('FN-I', 2)), '',
         '1c5e10bca86edc4d7e1bec6ba624a933ddf9b78dd81b29f6f501d738231e9a7598785735648cb259d45a3a933573befe'
         '3e020ae50464cb73558d00ef58cf71081c0ff33f3e9cc03ad9f9652d7cea947bca22d583e0b9e5b5718100cfeeb5dec1'),
        ('every-class.cancel-outstanding/nominal/long-100/cancel-held', 0, 'ba506e7bfc583d62',
         'd95ee58b19af2ed66735f474088ad5e8393a034de2f0daf0b4a8c8b14f52ccee',
         55, (12, 10, 1, 1, 2, 1, 0, 1, 0, 3, 0, 17),
         (('FN-K', 1),), '',
         '555fb0c7192b958996fff4c209b76125a5ed476d621c51ba2abe2133b350d455c82c57bc591eadea60bf2ba37423e0e2'
         'c5037a366678c0cfd91525fb721f4cd1f01486a25c37d78c6749fff4dac4dac201be06f2d9d337110ba778655f768a7f'),
        ('contract-shapes/nominal/long-100/prompt', 0, '8b42602d864b1b46',
         '7ea56c57abbbf3caae721aa938d66e42ade8f7a0f4be4c2e6eb1b8f9273ba9cf',
         48, (10, 4, 4, 3, 1, 0, 0, 1, 2, 2, 0, 12),
         (('FN-I', 1),), '',
         '5c1451892560c8207dfcaf2ac4b585991058540594c2df7446cb68d9ca9601ea7f5c426b1e86addf9c088d3dff1778df'
         '76fb7745c0a9ef8ed5a1d85650235d60f9993e9c0aae50c5036c3f681e86f584d4fe95deb53c6fdb96577931fbb11eb7'),
        ('concentration/concentration-cap/flat/prompt', 0, 'c8b7bc823d043093',
         '3bf2c3e394c37e452f6d089ebf3e89abc3cbbfc435a952166f1f53a1f4a84dd9',
         51, (14, 8, 1, 1, 1, 0, 0, 1, 0, 1, 0, 17),
         (), '',
         '09308194a4539596e0fbe2c0ab270da06f09bbdd11ac67bf672d8168ba364d50312d167d3ae27fe12e028d12d5c7964b'
         '8514750ba55c32d34a6d21f3938e276f2c8ad607879e514836d899a8afa8b2b3e7e91ffd10b005e781b37d5cb3edee3e'),
        ('malformed/nominal/long-100/prompt', 0, '1ab2f4f23ed68ac3',
         '60fe6c09acf7ae9bb722630147854ccb2d63f5f39deceec8d3f03364b5cffc41',
         51, (6, 3, 2, 2, 0, 0, 0, 1, 7, 1, 0, 12),
         (('FN-I', 2),), '',
         '5c1451f7c9e410ee7050f3119f0efc50f865523f74cb254fdab15d7881af6d106f6f9ea64775e1bfe9458d338339236f'
         '79fbb05d75fe1f274c1db1382c7d3056ef4f83da2a0af8d8f21c6d3f37d3ee2e710ae649b6068a6d852607995e09d2c6'),
        ('blank-statuses/nominal/long-100/prompt', 0, '3705418b7d27f05f',
         'f0ecae9e425498d51400d6e27cfe66bceb104c848b398d12c8171f49edef0a54',
         49, (8, 3, 4, 3, 3, 0, 0, 2, 2, 2, 0, 11),
         (('FN-I', 2),), '',
         '5c145118b7e7b9062707900ae05a19499894e651c440efcf259d05094bd9fc6c114e7fba4a1473e09b45d5424d996523'
         '1855b4ea32ec18a6d870a635862512eb5c890c707a073e6e53914e27adf04840e665823f1929179f65fcfa6f45244c5f'),
        ('rejections/nominal/long-100/prompt', 0, '0c1a899cbeb7b937',
         '9c2603d0dcc26dd1c9f1a15f7d53ead68d114ea3c15b654a4c8a39661523675f',
         51, (33, 3, 2, 2, 1, 0, 0, 1, 2, 1, 0, 15),
         (('FN-C', 13),), '',
         '5c14518e2b7ab75bcda4d320d59f1b4b34f01513d35dde0259b205dcf92072c32b3c07361eede51be7f048f316c3102d'
         'bbc092b8bfd5dacad5dd39dc25cca37f35cdf2ec03b4e73d5e3bbb997372004bf60c9f54577dab4c72bf968655d6b12a'),
        ('out-of-a-short/nominal/short-100/prompt', 0, '58d5f3bcc297697c',
         'f63502a224b7f3668bac78d9b8c5fd0d2a8668e641444448236b3d850748bae3',
         54, (7, 3, 2, 1, 0, 0, 0, 2, 8, 1, 0, 12),
         (('FN-I', 1),), '',
         'ae5f737be130681b86a5c7bd5a6b41117b4bbb666993e5144d1247c2447868e2e08ce00548241ecef21794cd84fd1486'
         '93b27006cc33f2e5283bdac270a9bf9f1deaca28936110ca2b4cb3268ce0d848dee2237c47d30ac5e32eaabbb5fda54e'),
        ('asked-again/nominal/long-100/ack-held', 0, '2c7e2534314baf61',
         'e14ee18faab23cf9b37a12f5774f9d28ef323fd9d480e430888f01be54167e48',
         49, (8, 4, 1, 0, 2, 1, 0, 2, 0, 2, 0, 17),
         (), '',
         '2edabf04df2b230ae699992a252d25aa7f341fb785119d05b8b477d0f120579ff5e05f66ea891498c80fd6b974c6cdc9'
         'dbbebfe5b92ab0f06da83a0a09eb2267a5954d3786ab49afc9630080aed6f84506a5c33e05095fb36fd9cc0964192f88'),
        ('in-from-flat/open-orders-unanswered/flat/prompt', 1, '0c2ed5b87d1f522b',
         'f5c1ff1bb2e7635258cb9a7320b3f5124bb8945718ca960e5953c8360dda2971',
         53, (11, 4, 1, 0, 2, 0, 0, 1, 2, 1, 0, 19),
         (('FN-I', 1), ('FN-W', 61)), '',
         'bd89d52bfe7cf4f57aa725a521624f80b505ed4b53879d72a02ee5c6d7eddd533add9610b18ace4c6d85c47dea0e99ff'
         'f43e49af1b90cec58a46cfae6c91f99ed561b401c33ad6b8db309af13c5d91734c493475d603594847ec5d3c44ae68fb'),
        ('lag/nominal/long-100/exec-late', 1, '1cab1aba6b0aa718',
         'bc7aad7ace37c5a9d0cf708f63098dc614ffa198c43d2ddc80b574de27c5e2ad',
         53, (12, 8, 2, 2, 1, 8, 0, 2, 0, 2, 0, 17),
         (('FN-AB', 5),), '',
         'a74f9dddc962caf2e1e9cb1b91802cb531981361a39a73e36cd880e72284f8ea971819c2ee98b73a7919a7c6246f029e'
         '6b497df8d63b5901c27cf3345ba3ca24e87dd008efa17e23c6498a58f5664cc4893678cc3187166820bc4f1fffd5f27e'),
        ('out-of-a-long/pnl-unreadable+netliq-unreadable/long-100/prompt', 1, '4b4c97e7760f3cb7',
         '88718cb3ac77637333a7d96b0ef76f19285796a3240604b0e1d28b9e4c91d92c',
         50, (3, 2, 3, 1, 1, 0, 0, 0, 10, 1, 0, 8),
         (), '',
         '66a9c340da8d162e7634fbaa0eff80ea476d3c7d65c5c4f86cda059bbb49c4ef6a52bb5533bcc89ffde523829a12b57f'
         '27d66381e92f08df6eab487b8f87ac4d19ed5650dd01bdd54aa974d7a2d871e99445e53f1d083a93976fba302b6569e4'),
        ('refused-from-flat/margin-refused/flat/prompt', 1, 'bd6c2aace02bdc9b',
         '89ae77a8fbcf25a7e3d23828de807d2fc03f7a6a7e15809ea73aeb8167d752a0',
         52, (0, 0, 2, 1, 2, 0, 0, 0, 6, 2, 0, 14),
         (), '',
         '1b7bba8b8e6fb3bd5351b67aa5e2b523cc7041a944983fa1dd772be51af9a7430e8ab1e735796ee2c29ddbf969b3f0cc'
         'ec8f61212aa15b201ed899a1902ef8c4a7ce2381b1a0dcd5b0b0af4399dbafb71ff441227ebebe9389cdb6c45c3e9a8b'),
        ('every-class.unacknowledged/nominal/long-100/ack-held', 1, '145efc0e95f26914',
         '6601fdf742b13ec0348d842647cb87af49063ddcd7c6312a49374d9f936024a5',
         61, (24, 4, 2, 2, 0, 0, 0, 2, 0, 1, 0, 23),
         (('FN-B', 4), ('FN-C', 2), ('FN-H', 18)), '',
         '09ce2cba660676ff48e05caebdaf1901f2fafe9b776e2c132b8cc04cdb169f65fbb545117e73b9825df79eb0f439ee87'
         '4373978473036f02bcc3fa7b52811a042c92f79105bbc94f9580da5f77830db2d8046cb29af54f436eac5227e819535e'),
        ('two-owners/nominal/long-100/prompt', 1, '8f4228667fc01677',
         '623aa57bc3a416dd86dbe5e0abd2cd24b8449071fbfee0c9da20bacb03707d5f',
         49, (6, 2, 1, 0, 2, 0, 0, 1, 8, 2, 0, 9),
         (), '',
         '5c1451987d49b1b561e0d0c3ad8bfb45d08d9ba6c6e20fc3edcc058223d5045aa50b5409c068dfb4d29c5574dd78a73c'
         'bf76db79a040393c621148991ddb486acdffc35799c274d187ef2623413e3ea123346cf0e3b7087c4dbeb43c673c27bf'),
        ('approver-tier/approver-tier/long-100/prompt', 1, '9f027cc7869217ed',
         'c580fbb75d1555191be9ee34ea0fd67abcd49f62cdace14aa233d599ef20d8d4',
         48, (9, 10, 1, 1, 1, 0, 0, 1, 0, 2, 0, 14),
         (), '',
         '3a615a5bf7c5bb76156fd82d219dd21b0992497e48fe1380a14857c0170a2ad2f04c7404594024d695f9a7bd2b54e321'
         '011dfcab03d5fd9d6f4a11c6067bd1c5f72f37025c11abfb38b182ed941f3c9f188385e2ce530b46b5f9b42611708079'),
        ('slow-broker/nominal/long-100/ack-held', 1, '8a8db79e9aecec06',
         '89c29c5b8f62bb440da2b9c946e01e21282c44fe8a8d3fe205f8dfc685e49f27',
         55, (18, 4, 2, 2, 0, 2, 0, 2, 0, 1, 0, 19),
         (), '',
         '2edabf7a39c0f64ad56d3cb316c6bf7380eb1df7dfe282b9b14d758d72acc18c91db2819500c3608b20837c91cebbc3a'
         'e302f356135576fb6b3a415ce71fc2e1ba2102078e87d0a8b6b351da2d45dcd7c7cdeda99377f29cc445ff607158bc63'),
        ('link-and-process/nominal/long-100/prompt', 1, '3c5921cc54f98a49',
         'a643f4c2bf8aabb9444ec5828432728d3273379f6bdbbd465a938481a729fb1a',
         47, (8, 4, 2, 0, 1, 0, 0, 2, 5, 2, 0, 10),
         (), '',
         '5c1451f7c9e4a77f8c9b05cd9933fa794e4c0476ec063c1d6170258940f815cd02456750ee2d8705fc015b25b7399516'
         'c0ddf84b40589d43b8cfcc48013022ac2174bf39d554fdc98246af2059107cf67846bd07e6b162c61e1f8662753fbfe8'),
        ('every-class/nominal/long-100/prompt', 1, '0029c041829cbdfd',
         '5e330d9e5345b79c6a6d39b9eba9d03fb998edc376d571a43cc492877e61ee5d',
         52, (12, 4, 2, 1, 2, 0, 0, 1, 0, 2, 0, 16),
         (('FN-H', 8),), '',
         'edef0fa60aa52ded5f9265bb1dd136aa7c2882c24fa56c192e6728b3e7284b6d9663f14b1e733271c99167e787153429'
         '868b03a11757baedbd8b86a72d3b245dad8978ba14614c7f9889fd687457f98c4c31f5b30ec8d79dee80f5dd5d7ad68c'),
        ('beside-an-exit/daily-loss/long-100/prompt', 1, '22b2491e7796ff96',
         '16ce6d4224ac93e79b3d8023096454df0eaf792313d1e633082b56c63df6c0d1',
         55, (1, 3, 2, 1, 0, 0, 0, 0, 19, 0, 0, 3),
         (), '',
         '09db6714c1a30e1d03535f580c643b1c1e335980cb31e02a709ed2a98a7246ff1eb2bd5141d7513f47aac5d764ec94f3'
         'd091d1a3a4abec86722e4a664e19e1622f92a40bc40319888f965b7f36d02d4832fbb756f7121f269e5130120cc880b4'),
        ('proposals/approval-required/long-100/prompt', 1, '927903fb7ed6c4ae',
         '9eade39b0b87aeac27230be39c2ec393682ed75982aa0e7a5f3aab0c22052326',
         50, (7, 4, 2, 1, 3, 0, 3, 3, 7, 2, 0, 9),
         (('FN-AD', 1),), '',
         '90bcdbd43d2e29d64ccd7d815d3ddccaf103a2b96216c8d683fc8c36bf5c916329b06947b177445964f646ad28427267'
         '838d0964ced279bdf27cf50a4da91c7e64f81c766d0aade5407afbba37b25271a65e9c92c355e5bcba786de14cf852d3'),
        ('conversions/nominal/long-100/prompt', 1, '4fb547ee07d70549',
         '2f07953b311434797e5388ac8d716b593388c624a17fda3638cd16289a3f2235',
         48, (10, 7, 2, 2, 1, 0, 0, 1, 2, 1, 0, 12),
         (('FN-I', 1),), '',
         '5c1451ea60e4b10756a8ea9b320587aad2483c6b7ff028f8db49a8e459039333d549643812bcff481c3d520d2defe339'
         '672c63a97e59fc1a56fda16facd3a485917b5cec1288e456fadd6623f234769f6f67a269b5fa79dc2a2f7ef0795b95d1'),
        ('boot-interleavings/nominal/long-100/prompt', 1, '2bebda34462a2d7a',
         '398db67b0351d4f6a989b753dfe6ac7c5573856294cd91f120c799235f251d90',
         48, (10, 7, 1, 0, 4, 0, 0, 3, 5, 0, 0, 9),
         (('FN-I', 1),), '',
         '3864f888265746b85a6f6f8903473f036170ad7b8baef1cba9c139e26b958227fcdc5059014d9cd490cdacfa5dd1a641'
         'd98ef82b796470083537f6b6e4ef18b308199332784306ef8b68f507583e6874476bd52fd8a92701c991dc004dc4d507'),
        ('attached-legs/nominal/flat/prompt', 1, '2e78155cba396846',
         'a1a873fcae179205b85b6c84531af7b8f6ea7661156788e46369b95906ddf8b2',
         52, (19, 6, 3, 2, 1, 0, 0, 2, 2, 2, 0, 14),
         (('FN-AD', 1), ('FN-C', 6), ('FN-I', 1)), '',
         '212ffecbbe1e4a25c44f0e039cdcb41ef060b6293b69c5178807fd9837c141f4364e5527186a3f3dcacfb95505882ccc'
         '37aa8302cfd3a835fe0ff97a2073b7e76328acd45a9d2a7f73821824b701f1a4a0a27b640e73da29f77c8da6bb47c06a'),
        ('sessions/overnight/long-100/prompt', 1, '9d9e783f7e74cf63',
         '2426648f3dbea082507665b49b3f30dc22a86700dd3bb556c48cecff9ec517bf',
         55, (12, 6, 3, 3, 1, 0, 0, 4, 6, 2, 0, 13),
         (), '',
         'e01d1d308aa8b2b014d753e7043805a84c28015b594b2c743587baa623f57f2a30a44eaf6f4953b070f74668e80be2ad'
         'f39e3ac9daa9661a2453ac392387c85e4c7f0f66e96bfb3cba7c7bead3b06cedf534db9850392703846ace6c748dd0b7'),
        ('second-instrument/nominal/long-100+y/prompt', 1, 'e8032935902f3be4',
         '783f9b3fe7efa90a2385be60a5bb852ca068c0de5a704159a26915830a1369a5',
         51, (17, 2, 1, 1, 1, 0, 0, 0, 5, 2, 0, 14),
         (('FN-H', 13), ('FN-I', 2)), '',
         'e28d583bf48684076f6ec2638ac820e672bfee2a5b14bd51226d299eeaae1658a72b9ec812ea363069b0a0ea04998699'
         '574d212988c1215ae85b4a625796588227220b9c8f6f1451b05eeb82a3bf26818674511451fa184422f005bc5a1e6409'),
        ('turnover/turnover-cap/flat/prompt', 1, '901569c09db26cb3',
         '9da4bb2813fb02375b20db9202db5b161c29cfc8b720e35f815dc197f7be603a',
         53, (7, 4, 1, 1, 0, 0, 0, 1, 0, 1, 0, 19),
         (('FN-M', 10),), '',
         '26526d78a6ebe7a4235320c7a5404d234d9f6580ac0fdb7cb7e189a96bd971cc161d097a732ba10a7c3d06f61b09e997'
         '29d80e79e7bc7d94ddc21dfc0035e75e5278d4e6006dde72f19dca88eb97dcb8e711d5ea2e6127494de1d1087bc25d05'),
        ('outage/nominal/long-100/prompt', 1, '694632972956f4a0',
         '99a639d789687bffced5077c245d8955bd2ad34a9c449189de365c7ed61692a8',
         50, (15, 5, 1, 1, 2, 0, 0, 1, 0, 2, 0, 15),
         (), '',
         'b5bbaa8d2bb2a6a73f8c0cac971c2d8a5cf9bbb51df0f349c36b18b2a222b78ce239ce2e417cc6f248b47acc6f5ab57b'
         '57db393c6bc3d050c24936a12a9d2483938be767a6add2a26091ac8172756a9b327439f59fc7f704c195b4c179cd73c0'),
        ('unreadable-quote/quote-silent/long-100/prompt', 1, 'b8c224e563b1f113',
         '461f4dd8c6bbff98d07cec41c76bf2d9146485afef63405d6df6b6b052345c7f',
         54, (0, 0, 2, 2, 0, 0, 0, 0, 21, 1, 0, 1),
         (('FN-I', 15),), '',
         '55cfab5eee88acfca5fd5e408fe8de385035a2684d90cbb0d45081309dd29c14f7ec85cb0a8a17e45581a8c07eb29b6b'
         '2f58c06f12345136b380dd3645021967a3ce99bbe4ea13bfbe4f144beb5bf3a7911a66c84a8b7864fada0770a62962c8'),
        ('every-class.fill-unreported/nominal/long-100/position-held', 1, 'cf99b97ca4719230',
         '98de71217f4caef7df9b8ee553e85631616a644f0458f422d04f9a3d363755c3',
         54, (15, 5, 2, 2, 3, 2, 0, 2, 4, 2, 0, 13),
         (('FN-A', 7), ('FN-I', 1)), '',
         '1c5e10bca86e68e49df9b5a839c878623219f51de39587f75dd8e7973d31d29fa2bbdea669276446c08647c38b149657'
         '01954045cccf8818b5b0e036307a295bda96fb609b6d12884869f820705b311b66a6088bde8e5354e0c79373771a42a8'),
        ('every-class.cancel-outstanding/nominal/long-100/cancel-held', 1, 'd29f516ca7246de9',
         '81b482c6f99dc3a5087a5d6454cd196cd6202e6be022cee03e7eefc06417d52e',
         58, (7, 7, 4, 3, 2, 0, 2, 5, 6, 2, 0, 10),
         (('FN-AD', 3), ('FN-I', 1)), '',
         '555fb0b3a37ffc062019e7ce4a4be3bac35be3f0068c2b7acc9d6d0a75beb0297b3cf3e59650f6adc2bfcbd0eefa4316'
         '36bb47ebcd24fea8efb005357501f271bf761d466c0044ca977e3cb1220cc90a806485d49df92e89f1d6d61d67dd37bf'),
        ('contract-shapes/nominal/long-100/prompt', 1, 'e8c7f3a1409cfead',
         '8914baaab8d6899b0f8cd188d7902dc6e087fe1ebe264da607d125d0a0400867',
         52, (12, 5, 3, 3, 0, 0, 0, 3, 3, 1, 0, 13),
         (), '',
         '5c14513add1eca178c69477056b5e41165bdc847c2f3bc466792069cdf15a00049f941efba8fe9c842b22a4003566436'
         'cadb91973065f75b53c71cac98c3bdc5949edcb410cc1e9974d47386b2842699c816ca0f14edac5ce40ba6afd4a58b57'),
        ('concentration/concentration-cap/flat/prompt', 1, '48926e396ad85181',
         '8e4e9a2c356036d974bdd4a2144e69957f7e54d8670ace726544c5e684409eda',
         49, (5, 3, 3, 2, 0, 0, 0, 3, 10, 1, 0, 7),
         (), '',
         '093081a31746e4f41c8a167abd86c5ab2b7679babdda7c5dd360df8be61c513b2c0f5bc7d699f0899c12ce7a1bd75449'
         'f2632abd13f46551f658ec383e2ed9b86e870fe771c64cb2312bdee77ea064284ea1d8f02384221a8b7dc0046e3ab7a2'),
        ('malformed/nominal/flat/prompt', 1, '34c91d71e7d03df9',
         'e8496ec5c20214350ce278820f9d81484a5e099382deb7aed9644ff067a38337',
         51, (2, 1, 2, 2, 2, 0, 0, 0, 7, 2, 0, 12),
         (), '',
         '212ffeba055f05b9511a6edad227a77615a0be1418664db67197ee94f96adc0b9fdfa199a28ee97c1cb55674b21fe4de'
         '20309c24fbf7c9802f770d225adc67ca48f5e730e2daca7ef745179aef7bee2bd097f0166d335cf0a196b678c6380c5a'),
        ('blank-statuses/nominal/long-100/prompt', 1, 'a948723e6a0fc902',
         '9e28fab83a76605d5fdcec0b4097aaf5befbe5e3fda8058b0357cb9521e05357',
         50, (13, 2, 1, 1, 0, 0, 0, 1, 1, 1, 0, 17),
         (('FN-I', 1),), '',
         '5c145118b7e7b90627e53f4a706e546df23ef2c96a2d36427e659545fb6aff953c9770d15bf0fc6cf8537fa322532c23'
         '730e5b129b625e0381e19eaa84bb68a23937415ca98ca917218338086123dc16faf19b9accdfd827f3e76da9fae5b86f'),
        ('rejections/nominal/long-100/ack-held', 1, 'f588b19f04246a16',
         '76ef589b3646d773d97cd57948da47da0a1d3b0ae6f358bf30fdec6238a9ba53',
         55, (8, 1, 1, 1, 1, 0, 0, 0, 19, 2, 0, 4),
         (('FN-C', 2), ('FN-I', 12)), '',
         '2edabf9696fa6259b6558f4d91bb170bda0e25b02b26537a9f2b49b5310654161eeb73cc9135b11aedfd925c01bfb6e2'
         '36b95f007410d017633f710f29624dbfae05c7c60f80e58e45a268921f8ac4d91254e55d80ca7d78c0ad97d88832002f'),
        ('out-of-a-short/overnight/short-100/prompt', 1, '450b333bdceabfbc',
         'b6de3efb29bebbdf468bbe5a707d7075f378dfecc09319dc7ca6448d471683df',
         46, (0, 0, 2, 1, 0, 0, 0, 0, 12, 1, 0, 2),
         (('FN-I', 9),), '',
         'f56248cbfdd9c8bf050f83c726f07b66f9fbc0ab8fa422bdc7a5fa2b6f6f00a191b6b6e8157189cb9243d1b7fb8af2af'
         'f034ed366721753fda3adb246cff9dc5ee196ab282f42980fc06de4059c64cc580c533dfcc3ad1d378fdb90083c76f1a'),
        ('asked-again/nominal/long-100/prompt', 1, '872bfdd68a18bc18',
         '8e994d7526d212f6e1dbae6320072396eb9af06b35bb6c826aa104eb5ff6876a',
         49, (13, 2, 1, 0, 1, 0, 0, 0, 1, 1, 0, 16),
         (('FN-AE', 1), ('FN-I', 1)), '',
         '5c145112b05f966d113d0d846832a987d826a2adc5329c0ba3d9511394666788ef52b97e47aa0a3033da700ecf171e10'
         '8b778509726557fb94eb4a0a64f369796bd1d8f84cb7c1055224577cee64dc06f540cf9b5e7fdacbfd22a9667fc28a77'),
        ('in-from-flat/positions-unanswered/flat/prompt', 2, 'e47578a3592033e9',
         'ac9630c7f41930e2deb016b6bc287b4d27af196ace2b1b36aaf51316cd358669',
         51, (0, 0, 5, 4, 2, 0, 0, 0, 16, 0, 0, 3),
         (), '',
         'f6f7bf97b6f93744faffdb2c8c922c152ca56acd1035cba1f1dbcc8a456347a9eb6154c2a039609d195e7733aec1ecf4'
         '83bd94143112f075634a136da9eda9e4aa4d7d3e03c678957a461f9972f1409998d514289271470718125f57d19d6356'),
        ('lag/nominal/long-100/position-late', 2, 'f2d85cebe251c46e',
         'ec604b99c47da8c7cad639cbcf82d3b32c7f1ac03710eddb8c5194b779bce7a1',
         50, (12, 11, 3, 2, 1, 11, 0, 2, 1, 1, 0, 13),
         (('FN-I', 1),), '',
         'ed2d0c1a2852c34152ea3354e206323c541b54a0a9e06fd6e8df2eaebae479ba2bdac7035dd7c3c14c34187d93b85a04'
         '41641c652e6c3c02c1e4a99af9e0450c97c62472bb7ef3d09437162166bca7ed8501d7a297f7433304789aeed5fa802a'),
        ('out-of-a-long/filter-denies/long-100/prompt', 2, '9fc23ffdd96fd64c',
         '64c56e470fbe8639524a2c9aef07b64a55670e53b1ef70d9d4d1bfb689914ae7',
         54, (2, 2, 2, 1, 0, 0, 0, 0, 12, 1, 0, 10),
         (), '',
         '6d54ccf0e2a2476999af7866b1afe8b7b7e754d5c1c495c86b8d8d659a7aa125620d2a06a77efcb3c80530ce0f7037af'
         '8150f0c34d124b94ba398e3e6c408b2927ca27a8f96b961bbe37d9b57d4fafb3054ec850537c36c0591ccd46d7c89b14'),
        ('refused-from-flat/no-gate/flat/prompt', 2, '80847656e2d12666',
         'cc6ec5a6e77459f8e94d2dd4ba24adbdb987a9117cfd3eca322b7243612edb83',
         55, (0, 0, 2, 2, 0, 0, 0, 0, 15, 1, 0, 8),
         (), '',
         'bbf1a248ebd1a36db35b5b76d6677e0d3ea43a1202bbcbec0503c23c7125a2c2a94eb8d7bc3331d0481cd65618cdf7ee'
         '2427447bd977259e565e7f1a91b2bffc3004902f3ef9433b6f20f4ebd7dea7558dd1152a8529655f0c99e417a39a095e'),
        ('every-class.unacknowledged/nominal/long-100/ack-held', 2, 'fe6c61750cc1164d',
         'b11cced069c5ed0a08a0e0035d87869c896e4b4b68420217da5451aeec840bd2',
         54, (18, 1, 2, 2, 2, 3, 0, 2, 0, 3, 0, 16),
         (('FN-C', 3), ('FN-H', 4)), '',
         '09ce2c9b25b83d591ee202e55a95ebd27d6cdd9e97bf88fd14167fdeebf0d381586dad5e5f126ec6ea329fad87058aec'
         'ef8dc42913273a09c28ae833d3066c6f44c09fec702edcd513e1e58fe3241d6ff643561f79520cad4889caf2b9841584'),
        ('two-owners/nominal/long-100/prompt', 2, 'c3bd7ef32e081f80',
         'f3d641d27670b90dbe81296ac3a801a7c14c02962810053990a96ff05c0e7000',
         48, (10, 3, 2, 2, 2, 0, 0, 0, 6, 1, 0, 10),
         (), '',
         '5c145118b7e75844b6644e0b91b6cc6b632e542f0774379f22cc84ae918638c6f84e2077e26389a26227daa099a4e7cd'
         '8feb67cf6d735cdad01a60f434ab878be15890c9bfb8b21ccdb7355714b298eaa9402b102e1246fcc7397f66b18aeed3'),
        ('approver-tier/approver-tier/long-100/prompt', 2, '98e61f5e76447d9e',
         '2ef8ac9d0d9c9089e6582715c5987de8b8a0ac14d95cd69b6d1eb872a1dbaf1c',
         50, (10, 6, 1, 0, 3, 0, 0, 0, 2, 0, 0, 16),
         (), '',
         '3a615a91a88f4cc5b96ecb4c4914d58f610cc73cb6eff69ead1cf86ba7961338d4ff5c39366d43f66e801f54bf16a82d'
         '07ea7ac652222326b67785b26ca2fbf7c460267953cebc183647b53797132de45078e49324328f271a716611ea4d639e'),
        ('slow-broker/nominal/long-100/quiet', 2, '98ffebfe1540f611',
         'e295767cf0f17228425539c5020f2fea5616369c44453583e9c686b67e0ecb30',
         48, (11, 3, 0, 0, 2, 2, 0, 0, 0, 3, 0, 16),
         (('FN-K', 1),), '',
         'fe205948cc9e65294941a4299abe50be6ce2cb79f1539526d700114166ce816603a452f32a936b47bc27b6c3f430a327'
         'f6a5cdfea2560df2031e64da782b92320d9ff448ecd97e344e404dba243a83ec79425a0c367e3cc1c45c1d504f3c407d'),
        ('link-and-process/no-gate/long-100/prompt', 2, '65f63af628090b06',
         'f17b9fc0a6435489fd1d65e9440792b11a98e4aea6f03a0256d2dcf6ded29d2e',
         51, (6, 3, 2, 1, 3, 0, 0, 1, 2, 1, 0, 17),
         (), '',
         'e25f22c81a957bdd6394cbbad1c7ebddfbbd3e0f6c13b415f2881e37059f72a7697d30939f108e898324c13d64b86c00'
         'af4f4878883a0081d9558ba4968700fb5529e9648c94d051aaf853cc234a046aaa4814b57a63323c2fcc764aa4ace8e5'),
        ('every-class/nominal/long-100/prompt', 2, '4620d41ed7b82cd5',
         'ec4c225db279034aee59269b90da161843b79ad907eea5a4fd0a24141615a626',
         56, (17, 4, 2, 1, 0, 0, 1, 3, 3, 1, 1, 17),
         (('FN-C', 1), ('FN-H', 7), ('FN-I', 2)), '',
         'edef0f99183259c8644e26c09d9ac440a2dbb0d7e90f5fab1605beecc429096689a385ea8caf2243a2a4c9a0ae3bdcfe'
         '9814c7a04a35bd85ef15dc5e3e2be3fe51639f375bdff6b80d65bc144415bc526d64d5d26afd5ab4434c6698f9431ec5'),
        ('beside-an-exit/open-orders-unanswered/long-100/prompt', 2, 'c18b7ac9e3642002',
         'f208dec1e54178897e1d8390c59e3892c4cfa0992931a363947fd80209fc63ad',
         49, (1, 1, 4, 4, 2, 0, 0, 0, 8, 1, 0, 8),
         (), '',
         'ee82261b4405aeeb3fe58dc341dde3fd61421fbffbd2c4e7f65261be05ec6b4e125c47c07442018e9450ef7d949ad91b'
         'd6d933a7f7c5ddf1f9c4dea5f30b0090428c21552666bd7e6b3c6d1d015fd8e4bb9d09743e5fc9a65f60dc0e238c70fd'),
        ('proposals/approval-required/flat/prompt', 2, '3aa3f6b11b349e38',
         '7f16d88543b8d65273d53e74b8138cfb283512cb7f9bc73e64424067d1561467',
         50, (6, 10, 2, 2, 0, 0, 0, 1, 0, 1, 0, 16),
         (), '',
         '0c9f33616f01b0feab6caf95ab0cdcba98f590c6789bf59c9379f70c4c7c7266f0bade27cf7cf4216ebe72b52f3c2d97'
         'b2a2fca26c9647ad4dc2d4a0c20c83c067f11674fb3c9e07a21f22bdd06c0c55983147e407cbc44159da3b8646182004'),
        ('conversions/nominal/long-100/cancel-late', 2, 'fd5fbfed88cba2cf',
         'd9fc6c56502082dede8d2bc27828584bb1ab5014e432a167b15e6cb182415973',
         53, (14, 4, 2, 1, 3, 10, 1, 1, 1, 1, 0, 18),
         (('FN-C', 2),), '',
         '22b9e61b8a977f8f43b493d09864f98924ce9da0cba86008740c4154d823b9529c0e81c703297f866bc3deb5ac8e32e5'
         'c5134ac1811a89ae06324bf26b8de071e10ee8dc0cf5a06d3d8151ee7e61b02d869316a95b3a7edc5b050b3b783105fa'),
        ('boot-interleavings/nominal/long-100/prompt/zmq-2s', 2, '7cf86174c7c661c8',
         '5c5eeefa098f4bd90f57036c4537c5a3acaf5a45c4ca343f7ced5f5e5f700acd',
         57, (8, 4, 1, 0, 1, 0, 0, 0, 13, 0, 0, 10),
         (('FN-T', 4),), '',
         'dac1eede57a71954c6e3e8da2990841b89cdaf3f0ebfe4368cd49479f3a4cf3b079f2f963278f53db089df6ef568f567'
         '1fd0d7ac8ca338ec892bbfe327428deda53fb4e15a50cbb67dde0273692100ec2a03805f03ecfbadfb9f910ce98df789'),
        ('attached-legs/nominal/long-100/prompt', 2, 'd50f253b30ab785d',
         'c917fe8aedb4e2767607d2e53d816d1e69a553e85bfb5fd83ef41339e02f83a1',
         52, (5, 1, 2, 1, 0, 0, 0, 1, 13, 1, 0, 5),
         (('FN-AD', 4),), '',
         '5c145118b7e7dd7f08cb771bbe7efeff4d391bfe151e0b78af35099c0d9462d016fd99a244303884df38b285214d7482'
         '1572e00fced63e90dca96501aae54611687720c344e37072f58c3aee21df232133086fd3964f38f05fd595d525ae622f'),
        ('sessions/extended/long-100/prompt', 2, 'acfb6ce2aa30a21d',
         'e42030fbedaa2b971452db69b4de3ea0e04d904640823e5505ce3022d555ebf3',
         53, (18, 9, 2, 1, 1, 0, 0, 1, 1, 1, 0, 18),
         (), '',
         'b73bf5d5226af5c9bf36b866508dfc94111ba1ec4455f94b285b24420e8a4d6bb153ba7a49df5ff3e7b1cbd9dda5cc89'
         '70772f1bafa7ade42aa3ccf2fcd5a780cf8c04db49f92f009250239d140e7c25c80c17e445085415c274708e936f7355'),
        ('second-instrument/nominal/long-100+y/prompt', 2, 'ceb4d23d3d55c5fd',
         '78551637d29f9e30b7fec149ce953240061a84615575b3f7ea894ba8cbf093fe',
         49, (15, 6, 0, 0, 0, 0, 0, 0, 0, 1, 0, 17),
         (), '',
         'e28d58e6e00ac86a65e9793ba37e7f88aad0bb526a2170bb9387fed52e23a9b1873b707c8c827f262bcb8de0543e4930'
         '4affb8b3b6c908119bdb0d9482107cea14d3283cd0582772a84682a5065c9ab8bc77eb48bcaa00addbcf88f3632b4363'),
        ('turnover/turnover-cap/flat/prompt', 2, '9913921aa932c1ad',
         'f78c76c033252f68f2ce4fa3275dba78faca80955966ad8e53a9ab162a5c6b82',
         45, (3, 3, 2, 1, 3, 0, 0, 1, 8, 1, 0, 5),
         (('FN-AD', 2), ('FN-I', 1), ('FN-M', 1)), '',
         '26526d794c809dfdddabcd9378198decd766fcdfc898304d348710304cdc55e3cd4d796781a58f133c693611e4a74e40'
         '51a57a935f96e4a2cba0b4e8323e3fa312626ac5e607579c2600474b5e35a392a67aeb207215dc2bd64f2b709227fe53'),
        ('outage/nominal/long-100/prompt', 2, '619aa3ff647a6392',
         '12a37a9917d74affd8647927215f7ff98386c25b275b99777f3f0fe0cbeb4d91',
         55, (10, 5, 3, 1, 1, 0, 0, 2, 10, 1, 0, 10),
         (), '',
         'b5bbaa8177db0c4f2ea692f31cc3eab026413f7b08e5c5bdd472e0584388cb562f284b65c22e47a15f87ec6f313824a8'
         '14d786a07f118853481f3dad833dc5ad268abd7865bed31076e9fb443b7029416270d27b0531670fd35bfb47e8e86371'),
        ('unreadable-quote/quote-minus-one/long-100/prompt', 2, 'c2baff44079a87f5',
         '1f469043f918f5f7396bdc201a69d9b17e4cf9db5e8076c16c9364ace72ffb8e',
         49, (3, 3, 2, 0, 3, 0, 0, 0, 11, 2, 0, 6),
         (('FN-I', 3),), '',
         'dc95d5f10da631a7fc5ae8ddb04a5ec6730fe63764c3bed1508c0193c01e32d6bc7c30c018027fdb1c8903541b5a75f0'
         'c45ce64f2db529974d0666f5b0baf2592775522cdc4aa38d2001ad914608e76ccaab23dddc0deed3af141d4bcfceb375'),
        ('every-class.fill-unreported/nominal/long-100/position-held', 2, '4fb7bc5a0e844f61',
         'b5944a5f039d79de6c96da5718e4343e636649628641e97b8b6997bff2acf136',
         54, (24, 9, 1, 1, 0, 1, 1, 3, 3, 1, 1, 16),
         (('FN-A', 17), ('FN-C', 2), ('FN-H', 10)), '',
         '1c5e10051987451fe27f8fc8aa9d2c066ca4b96e543b24cfd5667c8cccb4c69662caa6ded5d2d2da60e2597443011aa6'
         '26f2f7dbe8d941cf6a15962ac75581abf12fe88ac3b73a619d5d39a59aa0a35e62e7e4646c2aae68523ab19aed9b9fa4'),
        ('every-class.cancel-outstanding/nominal/long-100/cancel-held', 2, '0c7b62485961d215',
         '4060410ac731c555238531245b8a67a5c136bdf5f6c5221bbe7b60e7320fda8d',
         55, (10, 6, 2, 2, 0, 1, 0, 2, 2, 1, 0, 15),
         (('FN-I', 1),), '',
         '555fb0a3f3d7112acced582dd51b1776bb2b41e03026a20ce8389c5c51784e7bde5f858db9860f32be649ee2e14fdfa8'
         '889ddb0f69a23ff2394c6870f013234af57cd52e8e9eadbc23a299930361a37f0fef0afaff56b8170093e9babf176874'),
    ),
}
# --- THE RECORD OF THE FIXED SEED: end ---


if __name__ == '__main__':
    command, *rest = sys.argv[1:] or ['walks', str(FIXED)]
    {'record': record_command, 'walks': walks_command, 'transcript': transcript_command, 'replay': replay_command,
     'minimize': minimize_command}[command](rest)
