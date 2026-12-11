"""THE SOAK of the execution model: long walks through the catalogue's own state machine,
drawn and not enumerated (``tests/execution_model/``; the design's tier 3).

WHAT IT IS, AND WHAT IT IS NOT. The exploration (``tests/test_execution_model.py``) runs EVERY
sequence over an alphabet, and so stops at three symbols. A walk is thirty: the same symbols,
through the same entry points, in the same worlds, judged after every step by the same
specification (``tests/invariants/execution_spec.py``), with the socket dropped under it, the
market trading while nobody is connected, production's own reconnect loop getting through
when time is let pass, the process shut down and started again on its files, and the gateway
restarted. A SEED is eighty of them (``WALKS`` x ``STEPS``: "80 x 30"). Nothing a walk shows
is a claim about every sequence, and nothing here gates: what is sampled can tell that
something is wrong, and never that nothing is.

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
                    what each selects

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
step, the judgments, what ``COUNTED`` counts, and what every finding answered for. One test a
walk. A finding answers for no more than is on record for it IN THAT WALK: one verdict more
stands and fails it. Taking the record again is a reviewed act (RECORDING, at the foot).
    A NAMED SEED (and one that is kept) has no record. Every verdict is put to every finding
of the register, a finding answers for whatever has its exact shape, and what stands fails
the seed. So a named seed cannot see one more verdict of a shape that is already pinned; what
it can see is a verdict of NO finding's shape, a verdict two findings answer for, and a fault
of the harness.
    THE FLOORS (``FLOORS``) are asserted of every seed: a seed's walks have to have had so
many fills, drops of the socket, reconnections by production's own loop, restarts of the
process, answers the broker was late with, conversions to market and broker events during an
outage. A walk that quietly stopped exercising what this tier is for is a number that fell.

A WALK IN WHICH SOMETHING STANDS IS PRINTED AS THE BODY OF A PINNED TEST. It is made short
first (``minimized``: everything after the symbol the verdict first stands at goes, then one
symbol at a time for as long as a verdict of that rule and clause still stands), and what is
printed is a test function, whole: the scenario by name, the symbols one a line, and the
assertion that nothing stands, with what does stand and what of the broker's unmeasured
behaviour the sequence rests on in its docstring (``pinned_test``). Pasted into this file it
runs, and fails, until whoever triages it has fixed the code or pinned the finding. A fault
of the harness (a verdict two findings answer for, a world that did not end clean) is
printed the same way, as the sequence that raises it.

WHAT THE SOAK FOUND on the unmodified code (2026-12-12, the fixed seed: sixty-five of its
eighty walks were clean on the exploration's register, and what stood in the other fifteen
is all of this). Each is on record in this file as the exploration's are in ``explored.py``:
an exact predicate on the structured record, its positive (a short sequence through the real
stack that shows it, pinned to the verdict), its near-misses, and a strict xfail that names
the finding.

    FN-AK   NEW. A process that STARTS while the broker leaves the positions or the
            open-orders request unanswered comes up with its connect handler dead: the
            handler raises ``TimeoutError`` after the thirty seconds a start-up read is
            given, as a task nobody awaits, and the rest of the start-up sync never runs for
            that connection (the pulse, the PnL post, the replay retry; where it was the
            positions read, the positions subscription). Nothing retries it until the
            socket next drops. The exploration restarts a process only where every read is
            answered.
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
    FN-L    further: a direct flip AS REPORTED loses the record of what it cancelled.

    WHAT NAMED SEEDS LEFT STANDING is not pinned here: nobody has triaged it, and a walk of
another seed is nobody's record. Seven seeds (2 to 8) left three to ten of their eighty
walks standing apiece (forty in all) and raised no fault of the harness. What was looked at
of them is in the report of this component: for the most part compounds of findings that
are pinned (FN-A where the broker holds its position reports back, FN-W where it leaves a
read unanswered, each beside another finding's orders); further shapes of FN-D, FN-H and
FN-M; and three things that are about the MODEL and not the code (a request asked again
through an approval whose proposal has ended; two undelivered fills that cancel out in the
position and not in the orders; an order the broker rejects while nobody is connected).

WHAT IS IN THE DEFAULT SUITE, where nothing is drawn: the mechanism; the arithmetic of a
walk (the numbers, the plan, the weights); what is walked, read off the catalogue; the record,
read without running anything (it is of the fixed seed's plan, it meets the floors, nothing
stands in it); the register and every positive, near-miss and strict xfail of what the soak
found; a sequence replayed is the walk it was; the printing of a walk in which something
stands, on real sequences; and what a seed that fails is told, on walks that are given. A
quarter to half a minute.

DETERMINISM. Nothing drawn that is not a SHA-256 of what names it, no set or dict iterated
in an order a hash decides, every file a world's own, no sleep, and no clock but the one
the model itself keeps real, the DATE: no walk begins in the last half minute of a day
(``WALK_MARGIN``), as no world boots in its last five seconds. The record is held in two
more processes under two other values of ``PYTHONHASHSEED`` (a test of the tier), and a walk
taken twice in one process is the same walk.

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

WHAT IT COSTS (2026-12-12, a shared sixteen-core machine at load averages of 25 to 85). A
walk is 1.2 to 2.5 s at the lower loads, and the fixed seed some 110 s of CPU. This file
with the tier on, in one process: two and a half to three minutes at loads of 25 to 40,
five at loads of 50 to 75 (with another run of it beside). In four shards, two at a time:
three to three and a half minutes each at loads of 55 to 85. A shard is not a quarter of
the file: every shard runs the file's other tests as well. A named seed is its walks again,
and what it takes to make short the walks in which something stands (seed 2, with six:
three to four minutes in all). The design gives the tier five to ten minutes.

WHAT IT DOES NOT DO. One request at a time, graceful restarts only, the date real: the
model's limits are the soak's. A walk never changes its world on the way (the environment,
the broker's disposition): those multiply scenarios, and a walk is taken in one. A seed
answers for nothing it did not walk: eighty walks of 111 scenarios. The alphabets are the
families', and what the soak adds: a symbol the catalogue has in no family is in no walk, and
a broker event of a family's own (an acknowledgement, a rejection, a status with no
quantities) is in a walk only where its scenario has it.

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
from functools import lru_cache
from pathlib import Path
from typing import Callable, Mapping, NamedTuple, Optional, Sequence

if __name__ == '__main__':                      # run alone: what tests/conftest.py does for the suite
    sys.path[:0] = [str(Path(__file__).resolve().parent), str(Path(__file__).resolve().parents[1])]

import pytest
from ib_async.client import Client

from execution_model import catalogue, explored, findings
from execution_model.catalogue import EVENTS, SCENARIOS, Scenario, Scene, named
from execution_model.explore import EPILOGUE, GENEROUS, SEPARATOR
from execution_model.findings import (
    Finding, Shape, breaks_the_envelope_alone, can_trade, cover, left, more, of_the_request, outside, put_outside_by,
    same, sender, shares,
)
from execution_model.gateway import BEHAVIOURS, DISPOSITIONS, X, Y
from execution_model.observe import S
from execution_model.runtime import SENTRY, Runtime, wait_out_midnight
from execution_model.vloop import Livelock, VirtualLoop
from execution_model.world import World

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
    ``scenario`` and ``names``: where it was, and the symbols that had been performed."""
    scenario: str = ''
    names: tuple = ()


class NotASequence(SoakError):
    """A symbol of a sequence that was to be replayed does not apply when its turn comes."""


# REAL seconds before a change of date, local or UTC, in which no walk begins. The date is the one
# thing the model keeps real (the tracker's provisional identity of an order has it, and the risk
# gate's day starts at local midnight), and what a world saw across a change of it is void. A
# world waits out the last five seconds of a day before it boots: enough for three symbols. A
# walk is thirty, a second or two of real time and several on a loaded machine, and the nightly
# run is the one most likely to be running at midnight.
WALK_MARGIN = 30.0

INSTRUMENT = {X.conid: X.symbol, Y.conid: Y.symbol}
LATE_BY_EVENT = ('ack', 'cancelled', 'cancel-refused', 'positions')     # classes: an answer the broker HELD, delivered
COUNTED = ('orders', 'fills', 'drops', 'reconnects', 'restarts', 'late answers', 'to-markets', 'outage events',
           'outage calls')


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

    def count(self, what: str) -> int:
        return dict(self.counts)[what]

    def kinds(self) -> tuple:
        return tuple(kind for _place, kind, _pin, _shaped in self.stands)

    def where(self, place: int) -> str:
        """A place of ``stands``, for a person."""
        if place < 0:
            return 'in what is given'
        if place >= len(self.names):
            return 'in the second that ends it'
        return f'at symbol {place + 1} ({self.names[place]})'


def _changed(before, after) -> bool:
    """Did anything happen at the broker between two views: a fill, or the end of an order?"""
    then = {order.order_id: (order.filled, order.done) for order in before.orders}
    return any(then.get(order.order_id) != (order.filled, order.done) for order in after.orders)


def _counts(names: Sequence[str], steps: Sequence, scene: Scene) -> tuple:
    """What a walk exercised of what this tier is for (``COUNTED``):

        orders          order frames on the wire, margin previews left out
        fills           every fill there was at the broker, what is given included
        drops           judgments in which the link went: it was up before, and down after
        reconnects      ... in which it came back, and no process was started: production's own loop
        restarts        the process was shut down and started again
        late answers    what the broker was LATE with: every acknowledgement, cancel confirmation,
                        execution report and position report it sent 0.3 s (0.5 s) after the
                        fact, and every one it held back and was then made to deliver
        to-markets      conversions asked of the SDK
        outage events   broker events with nobody connected that changed its book: a fill, an order's end
        outage calls    caller actions that began with the link down
    """
    gateway = scene.world.gateway
    classes = Counter(named(name).cls for name in names)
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
        'outage calls': sum(1 for step in steps if step.kind == 'call' and not step.before.session_up),
    }
    return tuple((what, found[what]) for what in COUNTED)


def _throttled(scene: Scene) -> bool:
    """Has the request throttle of any connection of this world engaged?"""
    return any(client.client.tally.throttleStarts for client in scene.world.runtime.every_client)


def run(scenario: Scenario, choose: Callable[[int, Sequence[str]], str], steps: int = STEPS, *,
        pinned: Sequence = (), ceilings: Optional[Mapping] = None, judged: Optional[list] = None) -> Walked:
    """One walk of a scenario of the soak, in a world of its own: what its family says is given,
    then ``steps`` symbols, each the one ``choose(step, the symbols that apply)`` names, each
    judged as every step of the model is, and one judgment more ``EPILOGUE`` seconds after
    the last. ``pinned``: the register it is judged with. ``ceilings``: {finding: the verdicts
    it may answer for in this walk}; None: as much as it matches. ``judged``: a list that is
    handed every judged step of its world.

    Whatever the harness raises is raised as a ``SoakError`` that says in which scenario and
    after which symbols (a verdict two findings answer for: as the ``findings.Ambiguous`` it is)."""
    held = {finding.id: GENEROUS for finding in pinned} if ceilings is None else dict(ceilings)
    attribution = findings.Attribution(pinned, held, findings.Tally())
    symbols, names, upto, ended = alphabet(scenario), [], [], ''
    try:
        wait_out_midnight(WALK_MARGIN)
        scene = Scene(scenario.environment, scenario.start, disposition=scenario.disposition, events=TABLE,
                      attribution=attribution, zmq_start=scenario.zmq_start, pacing=paced(scenario))
        with scene:
            judge = scene.judge
            for name in scenario.family.given:
                if named(name).run(scene) is None:
                    raise SoakError(f'{name} is given, and does not apply at the start')
            upto.append(len(judge.steps))               # the judgments of what is given, and of the world being made
            for step in range(steps):
                applying = tuple(name for name in symbols if named(name).applies(scene))
                name = choose(step, applying)
                if name not in applying:
                    raise NotASequence(f'{name} does not apply after {SEPARATOR.join(names) or "the start"}')
                try:
                    if named(name).run(scene) is None:
                        raise SoakError(f'{name} was to apply, and did not run')
                except Livelock:
                    if not (paced(scenario) and _throttled(scene)):
                        raise
                    ended = 'throttle'                  # the throttle engaged, and under this clock it spins: PACING
                    break
                names.append(name)
                upto.append(len(judge.steps))
            if not ended:
                judge.wait(EPILOGUE, f'{EPILOGUE:g}s later')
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
                soak_name(scenario), tuple(names), judge.digest(), len(record), _counts(names, record, scene),
                tuple(sorted(answered.items())), stands, ended, judge.explain() if stands else '',
                tuple(scene.world.gateway.unverified_exercised()) if stands else ())
            if ended:
                scene.world.close(strict=False)         # the loop is spinning: nothing more can be asked of this world
        return found
    except (SoakError, findings.Ambiguous) as error:
        cause, raised = error, type(error)(f'{soak_name(scenario)}: {SEPARATOR.join(names) or "at the start"}: {error}')
    except Exception as error:      # noqa: BLE001 - whatever the harness raised, it is said of WHICH sequence
        cause, raised = error, SoakError(f'{soak_name(scenario)}: {SEPARATOR.join(names) or "at the start"}: '
                                         f'{type(error).__name__}: {error}')
    finally:
        World.abandon()
    raised.scenario, raised.names = soak_name(scenario), tuple(names)
    raise raised from cause


def walk(seed: int, index: int, *, pinned: Sequence = (), ceilings: Optional[Mapping] = None,
         judged: Optional[list] = None) -> Walked:
    """The ``index``-th walk of a seed."""
    scenario, lap = plan(seed, max(WALKS, index + 1))[index]
    return run(SOAKED[scenario], drawn(seed, scenario, lap), pinned=pinned, ceilings=ceilings, judged=judged)


def replay(scenario: str, names, *, pinned: Sequence = (), ceilings: Optional[Mapping] = None,
           judged: Optional[list] = None) -> Walked:
    """A sequence of a scenario of the soak, by name: its symbols in a string (with spaces or
    lines between) or in a list. Every one has to apply when its turn comes (``NotASequence``)."""
    names = tuple(names.split()) if isinstance(names, str) else tuple(names)
    return run(SOAKED[scenario], lambda step, _applying: names[step], len(names), pinned=pinned, ceilings=ceilings,
               judged=judged)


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


# -- FN-A: the position report that lands WHILE the call runs is behind as well ----------------------

def _had_room_only_as_reported_when_it_returned(order, call) -> bool:
    """The exploration's "it fits only as reported" reads the report as it stood when the call
    BEGAN. A report can land while the call runs, and be behind as well (the broker's position
    service trails every fill by its own half second): then the room was taken from that one.
    ``order`` is the reduction a call was made into while the position report was behind: beside
    what could already trade on that side it fits the position as it was reported when the
    call RETURNED, which is not the one that was reported when it began, and does not fit
    the one that was held."""
    read = findings._late(call)
    if read is None or not of_the_request(order, call, read[0]):
        return False
    conid, (side, reduction, _opening) = call.action.conid, read
    claimed = sum(adds for _order, adds in can_trade(call.before, conid, side))
    return (not same(call.after.reported[conid], call.before.reported[conid])
            and not more(claimed + reduction, cover(call.after.reported[conid], side))
            and more(claimed + reduction, cover(call.before.truth[conid], side)))


def _read_on_the_report(order, call) -> bool:
    """Any order a call sent for the position that was reported, where that was not the one held:
    a reduction of shares that were no longer held or one that had room only as reported when
    the call began (the exploration's two), one that had room only as reported when the call
    returned, or a reduction of shares that are held and were sent as an opening."""
    return (explored._sized_on_the_report(order, call) or _had_room_only_as_reported_when_it_returned(order, call)
            or _a_reduction_sent_as_an_opening(order, call))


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
          'room only as reported (when the call began, or when it returned), and reductions of shares that were '
          'held and went out as an opening'),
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


# -- FN-L: a direct flip AS REPORTED loses the record of what its reduction cancelled ------------------

def _crosses_as_reported_only(verdict, step) -> bool:
    read = findings._late(step)
    return (read is not None and read[0] == step.action.side and more(read[1]) and more(read[2])
            and not findings._crosses(verdict.numbers))


L_SOAKED = (
    Shape('I5f', 'undisclosed',
          lambda v, step, record: step.action.kind == 'simple' and step.report.ok
          and len(step.report.order_ids) >= 2 and not step.report.disclosed and _crosses_as_reported_only(v, step),
          'a success on the direct path with both halves placed, of an order that crosses the position as it was '
          'REPORTED and not the one that was held (the report was behind)'),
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

FURTHER = {'FN-A': A_SOAKED, 'FN-AB': AB_SOAKED, 'FN-H': H_SOAKED, 'FN-I': I_SOAKED, 'FN-L': L_SOAKED,
           'FN-T': T_SOAKED}


# ---------------------------------------------------------------------------
# FN-AK  a process that starts while the broker leaves a start-up read unanswered comes up
#        with its connect handler dead, and nobody is told
#
# ``Trader.connected_event`` runs the start-up sync (``setup_subscriptions``): the execution
# replay, the positions, the portfolio, the open orders, and then the periodic jobs (the PnL
# post, the pulse, the replay retry). The positions and the open-orders reads are each given
# thirty seconds. One that the broker does not answer raises ``TimeoutError`` out of the
# handler, which ib_async's ``connectedEvent`` started as a task of its own: nobody awaits
# it, and the exception is retrieved by nobody. ``connect()`` has returned by then. The
# process is up and serves requests with whatever the handler had got to: no pulse, no PnL
# post, no replay retry, and (where it was the positions read) no positions subscription.
# Nothing tries again until the socket next drops. A RECONNECT is another matter: the
# reconnect loop awaits the handler itself, and tries again when it raises.
#
# What a restart's own record says of it: one exception swallowed, nothing sent, and the
# time it took to come up, which is the time production gives a read. (Which read it was the
# record does not say, and no more does it say which world it is: a restart is no caller
# action, and states none.)
# ---------------------------------------------------------------------------

READ_WAIT = 30.0                    # seconds production gives a start-up read (the positions, the open orders)


def _took(step, record) -> float:
    """Virtual seconds between the judgment before this one and this one."""
    return step.at - (record[-2].at if len(record) > 1 else 0.0)


FN_AK = Finding(
    'FN-AK', 'A process that starts while the broker leaves the positions or the open-orders request unanswered '
             'comes up with its connect handler dead: the handler raises TimeoutError after the thirty seconds a '
             'start-up read is given, as a task nobody awaits, and the rest of the start-up sync (the periodic '
             'jobs: pulse, PnL post, replay retry) never runs for that connection. Nothing retries it.',
    ('trading/trading_runtime.py:390 (the handler is an event handler of the connection)',
     'trading/trading_runtime.py:660 (the positions read)', 'trading/trading_runtime.py:743-744 (the open orders)',
     'trading/trading_runtime.py:748-761 (what is never reached)', 'listeners/ibreactive.py:866-868',
     'trading/trading_runtime.py:979-991 (a reconnect awaits the handler, and tries again)'),
    (Shape('I11', 'swallowed',
           lambda v, step, record: step.kind == 'restart' and len(step.evidence.swallowed) == 1
           and not step.received and not step.evidence.cancels and not more(READ_WAIT, _took(step, record)),
           'a process was started and took as long to come up as production gives a start-up read the broker '
           'does not answer; one exception was swallowed on the way, and nothing reached the broker'),))

FOUND = (FN_AK,)

# id -> where each finding found here is pinned as a sequence.
WHERE = {'FN-AK': 'tests/test_execution_model_soak.py (made by the soak: a restart where a read goes unanswered)'}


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
              replays: int = REPLAYS) -> tuple:
    """(the shortest sequence found, the replays it took) of a scenario in which a verdict of
    ``kind`` ('rule/clause') stands, starting from one in which it does: symbols are taken
    away for as long as it still stands. First everything after the symbol it first stands
    at; then one symbol at a time, from the last to the first, again and again until no
    symbol can go or ``replays`` sequences have been replayed. A sequence in which a symbol
    no longer applies is no sequence, and is not a candidate.

    Not the shortest there is: the shortest this finds. And what stands in it is a verdict of
    the same rule and clause, which need not be the same mechanism: whoever pins it reads it."""
    def shows(candidate: Sequence[str]) -> Optional[int]:
        """The place of the first symbol a verdict of that kind stands at, or None."""
        try:
            found = replay(scenario, candidate, pinned=pinned)
        except NotASequence:
            return None
        return next((place for place, each, _pin, _shaped in found.stands if each == kind), None)

    names, spent = (tuple(names.split()) if isinstance(names, str) else tuple(names)), 1
    first = shows(names)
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


def pinned_test(found: Walked, title: str, why: str, register: str = 'PINNED') -> str:
    """A sequence in which something stands, as a PINNED TEST: a test function, whole, that
    replays it in its scenario and asserts that nothing stands. ``title`` names the test,
    ``why`` begins its docstring, and ``register`` is the name, in this file, of the register
    it is judged with. Pasted into this file it runs as it is, and fails for as long as the
    sequence shows what it shows; whoever triages it then fixes the code, or pins the finding
    (a strict xfail that names it, and its shape in the register)."""
    def wrapped(text: str, indent: str = '    ') -> str:
        return textwrap.fill(text, width=110, initial_indent=indent, subsequent_indent=indent,
                             break_long_words=False, break_on_hyphens=False)
    name = 'test_soak_' + re.sub(r'[^a-z0-9]+', '_', title.lower()).strip('_')
    symbols = '\n'.join(f'        {symbol}' for symbol in found.names)
    stands = '\n'.join(wrapped(f'{found.where(place)}: {pin}', '        ').replace('\n        ', '\n            ')
                       for place, _kind, pin, _shaped in found.stands)
    rests = wrapped('Its world rested on broker behaviour nobody has measured: '
                    + (', '.join(found.rests_on) or 'nothing') + '.')
    return (f'def {name}():\n'
            f'{wrapped(chr(34) * 3 + why)}\n'
            f'    What stands in it:\n{stands or "        nothing"}\n'
            f'{rests}"""\n'
            f"    played = replay('{found.scenario}', '''\n{symbols}\n    ''', pinned={register})\n"
            f'    assert played.stands == (), played.told\n')


def as_a_pinned_test(found: Walked, title: str, *, pinned: Sequence = PINNED, register: str = 'PINNED',
                     replays: int = REPLAYS) -> str:
    """A walk in which something stands, made short (for the first kind of verdict that stands
    in it and has NO finding's shape) and printed as a pinned test.

    Where every verdict that stands has the shape of a pinned finding (a walk of the fixed
    seed in which a finding answers for more than is on record for it), there is nothing to
    make short: judged with no ceiling, as a sequence that is replayed is, nothing stands in
    it. It is printed as it was walked, and says so."""
    new = [kind for _place, kind, _pin, shaped in found.stands if not shaped]
    if not new:
        return pinned_test(found, title, (
            f'{title}: every verdict that stands in it has the shape of a pinned finding, one more than is on '
            f'record for it in this walk. Judged with no ceiling nothing stands, so it is not made short '
            f'({len(found.names)} symbols, as they were walked): what changed is the record of this walk.'), register)
    kind = new[0]
    names, spent = minimized(found.scenario, found.names, kind, pinned=pinned, replays=replays)
    short = replay(found.scenario, names, pinned=pinned)
    why = (f'{title}: a verdict of {kind} stands. {len(found.names)} symbols, made short to {len(names)} in '
           f'{spent} replays.')
    return pinned_test(short, title, why, register)


def what_stands(found: Walked) -> str:
    """What stands in a walk, one line a verdict, for a person."""
    def said(shaped: str) -> str:
        return f'the shape of {shaped}: more than is on record for it in this walk' if shaped \
            else 'no finding has this shape'
    return '\n'.join(f'  {found.where(place)}: {pin}   [{said(shaped)}]' for place, _kind, pin, shaped in found.stands)


def a_fault_as_a_sequence(error: Exception, register: str = 'PINNED') -> str:
    """A walk the harness could not take, as the sequence that raises it."""
    scenario, names = getattr(error, 'scenario', ''), getattr(error, 'names', ())
    symbols = '\n'.join(f'        {symbol}' for symbol in names)
    return (f"    replay('{scenario}', '''\n{symbols}\n    ''', pinned={register})\n"
            f'    # ... and the symbol after these raises {type(error).__name__} (a fault of the harness, or a\n'
            f'    # verdict two findings answer for: never a verdict that stands)')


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


def recorded_of(found: Walked, lap: int) -> Recorded:
    return Recorded(found.scenario, lap, hashlib.sha256(' '.join(found.names).encode()).hexdigest()[:16],
                    found.digest, found.judged, tuple(count for _what, count in found.counts), found.answered,
                    found.ended)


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
# eight seeds came to (1 to 8, measured 2026-12-12: 299 fills, 149 drops, 100 reconnections, 92
# restarts, 26 late answers, 6 conversions, 85 broker events during an outage), in round
# numbers: a floor is there to notice a walk that stopped doing something, and not to fail a
# seed for its luck.
FLOORS = {'fills': 150, 'drops': 75, 'reconnects': 50, 'restarts': 45, 'late answers': 12, 'to-markets': 3,
          'outage events': 40}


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


@lru_cache(maxsize=None)
def walked(seed: int, index: int) -> Walked:
    """A walk of a seed, taken once per process, judged with the soak's register. Of the fixed
    seed: held to its record, every finding answering for what is on record for it in that
    walk and no more. Of a named seed: every finding answers for whatever has its shape."""
    return walk(seed, index, pinned=PINNED, ceilings=dict(on_record(index).answered) if seed == FIXED else None)


def not_its_record(index: int, found: Walked, held: Recorded) -> str:
    """What a walk of the fixed seed that is not its record is told: which fields differ."""
    now, lines = recorded_of(found, held.lap), []
    for field in Recorded._fields:
        if getattr(now, field) == getattr(held, field):
            continue
        if field == 'counts':
            lines += [f'  {what}: walked {new}, recorded {old}'
                      for what, new, old in zip(COUNTED, now.counts, held.counts) if new != old]
        elif field == 'drawn':
            lines.append('  drawn: OTHER SYMBOLS were drawn than are on record (an alphabet of the catalogue changed, '
                         'or where one of its symbols applies):\n    ' + SEPARATOR.join(found.names))
        else:
            lines.append(f'  {field}: walked {getattr(now, field)!r}, recorded {getattr(held, field)!r}')
    return (f'walk {index} of the fixed seed ({held.scenario}, lap {held.lap}) is not its record:\n'
            + '\n'.join(lines)
            + '\n  (`python tests/test_execution_model_soak.py walks` prints every walk of the seed: a diff of '
              'that between this tree and the one the record was taken on names the first symbol that differs)')


@dataclasses.dataclass
class Soaked:
    """What the walks of one named seed came to."""
    seed: int
    lines: list                     # Recorded, of every walk that could be taken
    standing: list                  # (index, Walked): a walk in which something stands
    faults: list                    # (index, the exception): a walk the harness could not take

    def told(self, shorten: int = 6, *, pinned: Sequence = PINNED, register: str = 'PINNED') -> str:
        """Every walk in which something stands, as the body of a pinned test (the first
        ``shorten`` of them made short first), and every fault as the sequence that raises it.
        ``pinned``: the register the walks were judged with, and ``register`` its name in this file."""
        out = [f'seed {self.seed}: something stands in {len(self.standing)} of {WALKS} walks, and '
               f'{len(self.faults)} could not be taken']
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
            out += [f'\n--- seed {self.seed} walk {index}: {error}', a_fault_as_a_sequence(error, register)]
        return '\n'.join(out)


def soaked(seed: int) -> Soaked:
    """Every walk of a named seed. A walk the harness cannot take does not end the seed."""
    found = Soaked(seed, [], [], [])
    for index in range(WALKS):
        try:
            each = walked(seed, index)
        except (SoakError, findings.Ambiguous) as error:
            found.faults.append((index, error))
            continue
        found.lines.append(recorded_of(each, plan(seed)[index][1]))
        if each.stands:
            found.standing.append((index, each))
    return found


# ---------------------------------------------------------------------------
# THE DEFAULT SUITE (nothing below this line draws anything until THE TIER)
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
    assert len(fixed) == 4 and len(walking) - len(fixed) == bool(MINE)  # named is there only where there is one)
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
    module is registered with the session's plugin manager, which is why its hooks are called."""
    config = request.config
    assert any(line.startswith(f'{MARKER}:') for line in config.getini('markers'))
    assert config.pluginmanager.get_plugin(__name__) is sys.modules[__name__]
    assert pytest_plugins == (__name__,)
    assert all(mark.name == MARKER for mark in [walks.mark])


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
    digest, the judgments and every count (so the body of a pinned test, which is a scenario
    and symbols, is the walk that was printed). A walk taken twice is the same walk. And a
    sequence in which a symbol does not apply when its turn comes is refused by name."""
    name = 'out-of-a-long/nominal/long-100/prompt'
    first = run(SOAKED[name], drawn(FIXED, name, 0), 8, pinned=PINNED)
    again = run(SOAKED[name], drawn(FIXED, name, 0), 8, pinned=PINNED)
    assert first == again and len(first.names) == 8 and first.stands == () and first.ended == ''
    assert replay(name, first.names, pinned=PINNED) == first
    assert replay(name, ' '.join(first.names), pinned=PINNED) == first == replay(
        name, '\n    '.join(first.names) + '\n', pinned=PINNED)
    assert run(SOAKED[name], drawn(FIXED, name, 1), 8, pinned=PINNED).names != first.names
    assert first.judged > 8 and len(first.digest) == 64 and [what for what, _count in first.counts] == list(COUNTED)
    with pytest.raises(NotASequence, match=f'{name}: at the start: fill does not apply after the start') as refused:
        replay(name, 'fill')
    assert (refused.value.scenario, refused.value.names) == (name, ())
    with pytest.raises(NotASequence, match='simple.sell-40-mkt > fill: fill does not apply after') as refused:
        replay(name, 'simple.sell-40-mkt fill fill')
    assert refused.value.names == ('simple.sell-40-mkt', 'fill') and World.current is None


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
                                  'late answers': 0, 'to-markets': 0, 'outage events': 1, 'outage calls': 1}
    assert found.stands == () and dict(found.answered) == {'FN-I': 1}
    # Late answers: what a broker that is 0.3 s late with a cancel sends, and what one that holds its
    # acknowledgements back is made to deliver. And a conversion.
    late = replay('conversions/nominal/long-100/cancel-late', 'simple.sell-100-lmt to-market settle', pinned=PINNED)
    assert (late.count('late answers'), late.count('to-markets'), late.count('orders')) == (1, 1, 2)
    held = replay('slow-broker/nominal/long-100/ack-held', 'simple.sell-40-mkt ack', pinned=PINNED)
    assert held.count('late answers') == 1 and held.stands == late.stands == ()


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
                                  'reducing=40 | failed REJECTED   [no finding has this shape]')
    printed = pinned_test(found, 'seed 7 walk 3 ' + name + ' lap 0', 'Seed 7, walk 3: a verdict of I3/final stands.',
                          register='explored.PINNED')
    assert printed.splitlines()[0] == 'def test_soak_seed_7_walk_3_out_of_a_long_nominal_long_100_prompt_lap_0():'
    assert printed.splitlines()[-1] == '    assert played.stands == (), played.told'
    assert ("    played = replay('out-of-a-long/nominal/long-100/prompt', '''\n        simple.sell-40-mkt\n"
            "        drop\n        fill\n        simple.sell-40-mkt\n    ''', pinned=explored.PINNED)\n") in printed
    assert ('    What stands in it:\n        at symbol 4 (simple.sell-40-mkt): I3/final SIMX cover=60 owed=40 '
            'position=60 reducing=40 | failed\n            REJECTED\n') in printed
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


def test_a_fault_of_the_harness_is_printed_as_the_sequence_that_raises_it():
    """A walk the harness cannot take (here: a verdict two findings answer for) is no verdict,
    and is not lost either: it is raised with its scenario and the symbols that had been
    performed, and printed as the sequence that raises it."""
    greedy = Finding('FN-X', 'anything final', ('nowhere.py:1',), (
        Shape('I3', 'final', lambda verdict, step, record: True, 'any refusal for good'),))
    name = 'out-of-a-long/nominal/long-100/prompt'
    with pytest.raises(findings.Ambiguous, match=r"has the shape of \['FN-I', 'FN-X'\]") as raised:
        replay(name, 'simple.sell-40-mkt drop fill simple.sell-40-mkt settle', pinned=PINNED + (greedy,))
    assert (raised.value.scenario, raised.value.names) == (name, ('simple.sell-40-mkt', 'drop', 'fill'))
    assert a_fault_as_a_sequence(raised.value).splitlines()[:5] == [
        f"    replay('{name}', '''", '        simple.sell-40-mkt', '        drop', '        fill',
        "    ''', pinned=PINNED)"]
    assert 'raises Ambiguous' in a_fault_as_a_sequence(raised.value) and World.current is None


def test_a_seed_that_fails_is_told_every_walk_in_which_something_stands_as_the_body_of_a_pinned_test(monkeypatch):
    """A SEED THAT FAILS, without walking one: ``soaked`` over walks that are GIVEN (two in which
    a verdict stands, one the harness could not take, the rest clean), and what the seed's
    test then fails with. Every walk in which something stands is there as a test function,
    whole: the first made short, the other as it was walked, which it says; each, run, fails
    with the verdict. The walk that could not be taken is there as the sequence that raises
    it, and did not end the seed. (The walks given are judged with the exploration's register,
    which has no shape for a link that is down after the broker has traded: with the soak's
    nothing stands in them, and there would be nothing to print.)"""
    name = 'out-of-a-long/nominal/long-100/prompt'
    long = 'simple.sell-40-mkt settle drop fill simple.sell-40-mkt settle'
    stood = replay(name, long, pinned=explored.PINNED)
    clean = replay(name, 'simple.sell-40-mkt settle', pinned=explored.PINNED)
    assert stood.kinds() == ('I3/final',) and clean.stands == ()
    fault = SoakError(f'{name}: simple.sell-40-mkt: RuntimeError: a world that did not end clean')
    fault.scenario, fault.names = name, ('simple.sell-40-mkt',)

    def given(seed: int, index: int) -> Walked:
        if index == 5:
            raise fault
        return stood if index in (3, 40) else clean
    monkeypatch.setattr(sys.modules[__name__], 'walked', given)
    found = soaked(7)
    assert [index for index, _walk in found.standing] == [3, 40] and found.faults == [(5, fault)]
    assert found.seed == 7 and len(found.lines) == WALKS - 1 and totals(found.lines)[0]['orders'] == WALKS - 1
    told = found.told(shorten=1, pinned=explored.PINNED, register='explored.PINNED')
    assert told.splitlines()[0] == 'seed 7: something stands in 2 of 80 walks, and 1 could not be taken'
    titles = [f'seed 7 walk {index} {plan(7)[index][0]} lap {plan(7)[index][1]}' for index in (3, 40)]
    assert all(f'\n--- {title}:\n  at symbol 5 (simple.sell-40-mkt): I3/final SIMX ' in told for title in titles)
    bodies = re.findall(r'^def test_soak_.*?^    assert played\.stands == \(\), played\.told$', told, re.M | re.S)
    short, as_walked = [ast.parse(body).body[0] for body in bodies]
    assert [function.name for function in (short, as_walked)] == [
        'test_soak_' + re.sub(r'[^a-z0-9]+', '_', title) for title in titles]
    assert 'a verdict of I3/final stands. 6 symbols, made short to 4 in' in ' '.join(ast.get_docstring(short).split())
    assert 'as it was walked (6 symbols; only the first 1 walks of a seed are made short)' in ' '.join(
        ast.get_docstring(as_walked).split())
    symbols = [[line.strip() for line in body.split("'''")[1].splitlines() if line.strip()] for body in bodies]
    assert symbols == [['simple.sell-40-mkt', 'drop', 'fill', 'simple.sell-40-mkt'], long.split()]
    space = {'replay': replay, 'explored': explored, 'PINNED': PINNED}
    for body, function in zip(bodies, (short, as_walked)):
        exec(compile(body, '<a pinned test>', 'exec'), space)                           # noqa: S102 - its own text
        with pytest.raises(AssertionError, match='I3 a reduction of 40 was owed and not placed'):
            space[function.name]()
    assert f'\n--- seed 7 walk 5: {fault}\n' in told and 'raises SoakError' in told
    assert f"    replay('{name}', '''\n        simple.sell-40-mkt\n    ''', pinned=explored.PINNED)\n" in told
    assert World.current is None


def test_where_the_throttle_engages_a_paced_walk_ends_there_by_name_and_no_other_walk_has_one(monkeypatch):
    """PACING. In the one family that is walked with ib_async's request throttle on, a throttle
    that engages re-arms itself for the instant it runs at (the clock only jumps) and spins:
    the loop's guard names it, and the walk ENDS at the symbol before, with what was judged
    until then and ``ended`` saying so. Here the throttle is made to engage, by allowing
    twenty requests a second where a boot sends fourteen and a caller action three to five.
    The same limit does nothing to a walk of any other family: its world has the throttle off."""
    monkeypatch.setattr(Client, 'MaxRequests', 20)
    monkeypatch.setattr(VirtualLoop, 'SPIN_LIMIT', 200_000)
    names = 'simple.sell-40-mkt protect.stp simple.buy-100-mkt simple.sell-40-mkt protect.stp'
    throttled = replay('link-and-process/nominal/long-100/prompt', names, pinned=PINNED)
    assert throttled.ended == 'throttle' and 1 <= len(throttled.names) < 5
    assert throttled.names == tuple(names.split())[:len(throttled.names)] and throttled.stands == ()
    # (The world being made, two judgments a caller action, and the arrival of the caller whose request the
    # throttle then held. No second that ends the walk: it did not end.)
    assert throttled.judged == 1 + 2 * len(throttled.names) + 1
    free = replay('out-of-a-long/nominal/long-100/prompt', 'simple.sell-40-mkt protect.stp simple.sell-40-mkt '
                                                           'protect.stp simple.sell-40-mkt', pinned=PINNED)
    assert free.ended == '' and len(free.names) == 5 and free.stands == ()
    assert World.current is None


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


def _no_report_landed(step):
    """The position that was reported when the call returned is the one that was when it began."""
    return dataclasses.replace(step, after=dataclasses.replace(step.after, reported=dict(step.before.reported)))


SHOWN: dict = {}


def _shown(key: str, finding: str, harm: str, scenario: str, names: str, pins, near=()) -> None:
    assert key not in SHOWN and scenario in SOAKED, key
    SHOWN[key] = Shown(finding, harm, scenario, tuple(names.split()), tuple(pins), tuple(near))


_shown('FN-I: the link is down, and the broker has traded meanwhile', 'FN-I',
       'an exit asked while the socket is down, after the broker has filled an order with nobody connected, is '
       'journaled REJECTED: the execution is undelivered and the position unreported because the link is down, and '
       'a retry with the link back replays the refusal',
       'out-of-a-long/nominal/long-100/prompt', 'simple.sell-40-mkt drop fill simple.sell-40-mkt',
       [('I3/final SIMX cover=60 owed=40 position=60 reducing=40 | failed REJECTED', 'FN-I')],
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
_shown('FN-AK: a process starts while the open-orders request goes unanswered', 'FN-AK',
       'a process that starts while the broker leaves the open-orders request unanswered comes up with its connect '
       'handler dead of a TimeoutError nobody retrieves, and its periodic jobs (pulse, PnL post, replay retry) '
       'never start',
       'in-from-flat/open-orders-unanswered/flat/prompt', 'restart',
       [('I11/swallowed exceptions=1', 'FN-AK')],
       [('the process came up in less time than a start-up read is given', 0,
         _step(lambda step: dataclasses.replace(step, at=step.at - 15.0)), []),
        ('two exceptions were swallowed', 0, _evidence(swallowed=('one', 'another')), []),
        ('time passed, and no process was started', 0, _step(lambda step: dataclasses.replace(step, kind='wait')), []),
        ('an order frame reached the broker meanwhile', 0, _step(lambda step: dataclasses.replace(
            step, received=(S.Wire(1, 'DU_SIM01', X.conid, 'STK', 'SMART', 'NYSE', 'SELL', '40', 'MKT'),))), [])])
_shown('FN-AK: a process starts while the positions request goes unanswered', 'FN-AK',
       'a process that starts while the broker leaves the positions request unanswered comes up with its connect '
       'handler dead of a TimeoutError nobody retrieves: no positions subscription, no open-orders listing, and '
       'none of its periodic jobs',
       'in-from-flat/positions-unanswered/flat/prompt', 'restart',
       [('I11/swallowed exceptions=1', 'FN-AK')])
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
_shown('FN-L: a direct flip as reported loses the record of what it cancelled', 'FN-L',
       'between a fill and the position report that reflects it, a direct order that only opens crosses the '
       'REPORTED position: both halves are placed, the caller\'s working orders are cancelled for a reduction '
       'that reduces nothing, and the answer names none of them',
       'lag/nominal/long-100/position-late',
       'approve.sell-100-mkt fill simple.sell-40-mkt offline.fill simple.buy-100-mkt partial simple.buy-100-mkt',
       [('I8/unneeded SIMX grant=100 opening=100 own=60 working=60 orders=1 | ok SUBMITTED', 'FN-A'),
        ('I8/unneeded SIMX grant=100 opening=100 own=60 working=60 orders=1 | ok SUBMITTED', 'FN-A'),
        ('I5f/undisclosed SIMX grant=100 opening=100 own=60 working=60 orders=2 | ok SUBMITTED', 'FN-L')],
       [('the position report had caught up: nothing of the request reduces', 0, _position('reported', 0.0), []),
        ('the position report had caught up', 2, _position('reported', 0.0), []),
        ('the answer names an order it cancelled', 2, _report(disclosed=(15,)), []),
        ('it went through the approve path', 2, _action(kind='expressive'), ['FN-J'])])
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
_shown('FN-A: the position report that lands while the call runs is behind as well', 'FN-A',
       'a position report lands while an exit is being placed, and is one fill behind itself: the exit has room '
       'beside the working exits on THAT position and on no other, and more can sell than is held. (Written by '
       'hand from what walk 59 of the fixed seed showed in twelve symbols.)',
       'lag/nominal/long-100/position-late',
       'simple.sell-40-mkt fill settle simple.buy-100-mkt fill approve.sell-100-mkt fill approve.sell-100-mkt '
       'simple.sell-40-mkt',
       [('I2/now SIMX cover=100 cover_now=100 executable=140 owed=40 own=100 position=100 position_now=100 '
         'reducing=40 working=100 orders=3 | ok SUBMITTED', 'FN-A'),
        ('I2/now SIMX cover_now=100 executable=140 position_now=100 orders=3', 'FN-A')],
       [('no position report landed while the call ran', 0, _step(_no_report_landed), []),
        ('more stands outside the envelope than that order can trade', 0, _numbers(executable=500.0), []),
        ('the caller of that order had the position report up to date', 0, _sender(_up_to_date), [])])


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
    assert [finding.id for finding in FOUND] == ['FN-AK'] and set(WHERE) == {'FN-AK'}
    assert [finding.id for finding in PINNED] == theirs + ['FN-AK'] and 'FN-AK' not in theirs
    for finding, extended in zip(explored.PINNED, PINNED):
        assert extended.shapes[:len(finding.shapes)] == finding.shapes
        assert (extended.id, extended.title, extended.where) == (finding.id, finding.title, finding.where)
        assert extended.shapes[len(finding.shapes):] == FURTHER.get(finding.id, ())
    assert {identity: len(shapes) for identity, shapes in FURTHER.items()} == {
        'FN-A': 6, 'FN-AB': 1, 'FN-H': 1, 'FN-I': 1, 'FN-L': 1, 'FN-T': 1}
    assert [len(finding.shapes) for finding in FOUND] == [1] and all(
        finding.title and finding.where for finding in FOUND)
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
    was reported) is the sum of four ways an order can be that: the exploration's two, and
    two the soak found. Each of those two is what answers in its own positive, and the other
    is not: the order that stands outside is a reduction that went out as an opening in the
    one, and one that had room only on the report that landed during the call in the other."""
    def outside_orders(key: str) -> list:
        verdict, step, record = standing(key)[0]
        (side,) = {order.side for order in step.after.orders if order.order_id in verdict.orders}
        return [(order, sender(order, record)) for order, stands in outside(step, verdict.conid, side)
                if more(stands)]
    (order, call), = outside_orders('FN-A: a reduction of shares that are held goes out as an opening')
    assert _a_reduction_sent_as_an_opening(order, call)
    assert not _had_room_only_as_reported_when_it_returned(order, call)
    assert not explored._sized_on_the_report(order, call)
    (order, call), = outside_orders('FN-A: the position report that lands while the call runs is behind as well')
    assert _had_room_only_as_reported_when_it_returned(order, call)
    assert not _a_reduction_sent_as_an_opening(order, call) and not explored._sized_on_the_report(order, call)
    assert call.before.reported[X.conid] == 60.0 and call.after.reported[X.conid] == 160.0
    assert call.before.truth[X.conid] == 100.0


WORDS = {'text', 'raised', 'tracker_error', 'name', 'words', 'title', 'what'}
REGISTER_BEGINS, REGISTER_ENDS = '# WHAT THE SOAK FOUND: the register', '# A WALK IN WHICH SOMETHING STANDS: made'


def test_what_the_soak_found_is_told_from_the_structured_record_and_from_no_word():
    """As for the two registers under this one. By its text: the predicates of this file read no
    field that holds words (ONE thing is read of what was swallowed: how many). And by
    behaviour: every positive is answered for exactly as before on a record whose every word
    has been replaced."""
    text = Path(__file__).read_text()
    tree = ast.parse(text[text.index(REGISTER_BEGINS):text.index(REGISTER_ENDS)])
    assert len([node for node in ast.walk(tree) if isinstance(node, ast.Call) and ast.unparse(node.func) == 'Shape'
                ]) == sum(len(shapes) for shapes in FURTHER.values()) + sum(len(each.shapes) for each in FOUND) == 12
    assert [node.attr for node in ast.walk(tree) if isinstance(node, ast.Attribute) and node.attr in WORDS] == []
    swallowed = [ast.unparse(node) for node in ast.walk(tree)
                 if isinstance(node, ast.Attribute) and node.attr == 'swallowed']
    counted = [ast.unparse(node) for node in ast.walk(tree)
               if isinstance(node, ast.Call) and ast.unparse(node) == 'len(step.evidence.swallowed)']
    assert swallowed == ['step.evidence.swallowed'] and counted == ['len(step.evidence.swallowed)']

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
    on a broker behaviour nobody has measured, the tag says so: a request the broker leaves
    unanswered (FN-AK); an execution report that trails its fill (FN-AB)."""
    unmeasured = {key for key, behaviour in BEHAVIOURS.items() if not behaviour.verified}
    rests = {key: on_the_explorations_register(key)[0].rests_on for key in SHOWN}
    assert all(tagged and set(tagged) <= unmeasured for tagged in rests.values())
    for key, shown in SHOWN.items():
        assert ('requests.unanswered' in rests[key]) == (shown.finding == 'FN-AK'), key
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
    assert sorted(held) == ['answered', 'counts', 'digest', 'seed', 'steps', 'walked', 'walks']


def test_the_fixed_seed_walked_what_the_tier_is_for_and_met_every_floor():
    """THE FLOORS, of the fixed seed, read off its record (each walk of the seed is held to its
    line of it): fills, drops of the socket, reconnections by production's own loop, restarts,
    answers the broker was late with, conversions to market and broker events during an
    outage. And what the record says besides: every family was walked, two or three times;
    the one family with pacing on was; walks were taken in worlds that refuse new exposure as
    well as where it is allowed; and against a broker of nearly every disposition."""
    lines = held_lines()
    counts, answered = totals(lines)
    assert below(counts) == [] and set(FLOORS) <= set(COUNTED)
    assert {'fills', 'drops', 'restarts', 'late answers', 'to-markets'} <= set(FLOORS)       # the design's five
    assert all(2 * counts[what] >= 3 * floor for what, floor in FLOORS.items())        # ... with half as much again
    walked_ = [SOAKED[line.scenario] for line in lines]
    families = Counter(scenario.family.name for scenario in walked_)
    assert set(families) == set(FAMILIES) and set(families.values()) == {2, 3}
    assert families[PACED] >= 2 and sum(1 for scenario in walked_ if paced(scenario)) == families[PACED]
    refusing = sum(1 for scenario in walked_ if scenario.environment.refuses)
    assert refusing >= 20 and len(walked_) - refusing >= 40
    assert len({scenario.disposition.name for scenario in walked_}) >= 7
    assert {scenario.zmq_start for scenario in walked_} == {0.0, 2.0}
    # What the floors are of, as it was walked (the numbers themselves are the record's):
    assert counts['outage calls'] > 100 and counts['orders'] > 500 and answered['FN-AK'] >= 1
    # A seed that walked too little is told which floor it did not reach.
    assert below({**counts, 'fills': 3, 'to-markets': 0}) == ['fills: 3, and the floor is 150',
                                                              'to-markets: 0, and the floor is 3']


def test_a_record_is_rendered_as_it_is_written_and_a_walk_that_differs_is_told_field_by_field():
    """The record is a literal of this file, written by ``record --write`` between two marker
    lines: what is there is what ``render`` writes of it, to the letter. And a walk of the fixed
    seed that is not its line is told which fields differ, in a person's words."""
    held, text = the_record(), Path(__file__).read_text()
    begin, end = block_of(text)
    assert text[begin:end] == render(held)
    assert text.count(f'\n{BEGIN}\n') == text.count(f'\n{END}\n') == 1          # one block, and no other
    line = held_lines()[0]
    found = Walked(line.scenario, ('simple.buy-100-mkt', 'fill'), line.digest, line.judged + 1,
                   tuple(zip(COUNTED, (line.counts[0] + 2,) + line.counts[1:])), line.answered, ())
    told = not_its_record(0, found, line)
    assert told.splitlines()[0] == f'walk 0 of the fixed seed ({line.scenario}, lap 0) is not its record:'
    assert f'  judged: walked {line.judged + 1}, recorded {line.judged}' in told
    assert f'  orders: walked {line.counts[0] + 2}, recorded {line.counts[0]}' in told
    assert '  drawn: OTHER SYMBOLS were drawn than are on record' in told and 'simple.buy-100-mkt > fill' in told
    assert '  digest:' not in told and '  answered:' not in told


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
    the broker saw, the judgments, what it exercised, what each finding answered for. A walk
    in which something stands is printed as the body of a pinned test."""
    held = on_record(index)
    found = walked(FIXED, index)
    if found.stands:
        title = f'seed {FIXED} walk {index} {held.scenario} lap {held.lap}'
        pytest.fail(f'{title}: {len(found.stands)} verdict(s) stand\n{what_stands(found)}\n\n'
                    f'{as_a_pinned_test(found, title)}', pytrace=False)
    assert recorded_of(found, held.lap) == held, not_its_record(index, found, held)
    assert len(found.names) == STEPS or found.ended         # (thirty symbols, unless the throttle ended it: PACING)


@walks
def test_the_walks_of_the_fixed_seed_meet_the_floors_as_they_are_walked():
    """THE FLOORS, of the walks themselves: every walk of the fixed seed this process takes (each
    once, whoever asks first), and what the eighty exercised between them. In a shard, a
    process takes its own walks and reads the others as they are on record: the shard that
    takes each of those holds it to that line."""
    mine, held = set(catalogue.shard(range(WALKS))), held_lines()
    lines = [recorded_of(walked(FIXED, index), plan(FIXED)[index][1]) if index in mine else held[index]
             for index in range(WALKS)]
    assert mine and all(lines[index] == held[index] for index in mine)
    counts, answered = totals(lines)
    assert below(counts) == [], below(counts)
    record = the_record()
    assert (counts, answered, digest_of(lines)) == (record['counts'], record['answered'], record['digest'])
    print(f'the fixed seed: {counts}; answered {answered}')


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
    environment = {**os.environ, 'PYTHONPATH': os.pathsep.join([str(REPOSITORY / 'tests'), str(REPOSITORY)])}
    children = [subprocess.Popen(
        [sys.executable, str(Path(__file__)), 'walks', str(FIXED), *map(str, chosen)], cwd=REPOSITORY,
        env={**environment, 'PYTHONHASHSEED': seed}, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        for seed in ('1', '20261212')]
    for child in children:
        out, err = child.communicate(timeout=1800)
        assert child.returncode == 0, err[-3000:]
        told = [json.loads(line) for line in out.splitlines()]
        assert [each['index'] for each in told] == chosen
        assert [_line(each['recorded']) for each in told] == [lines[index] for index in chosen]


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
    symbols = [line.strip() for line in printed.split("'''")[1].splitlines() if line.strip()]
    assert 2 <= len(symbols) <= 5 and set(symbols) <= set(found.names)
    assert f'{STEPS} symbols, made short to {len(symbols)} in' in ast.get_docstring(function)
    space = {'replay': replay, 'explored': explored, 'PINNED': PINNED}
    exec(compile(printed, '<a pinned test>', 'exec'), space)                            # noqa: S102 - its own text
    with pytest.raises(AssertionError, match='I3 a reduction of'):
        space[function.name]()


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
        taken, and the seed has to meet the floors. Every walk in which something stands is
        printed as the body of a pinned test (the first six of a seed made short first), and
        every fault of the harness as the sequence that raises it."""
        found = soaked(seed)
        counts, answered = totals(found.lines)
        throttled = sum(1 for line in found.lines if line.ended)
        print(f'seed {seed}: {len(found.lines)} walks ({throttled} ended by the throttle); {counts}; '
              f'answered {answered}')
        if found.standing or found.faults:
            pytest.fail(found.told(), pytrace=False)
        assert below(counts) == [], f'seed {seed}: {below(counts)}'


# ---------------------------------------------------------------------------
# RECORDING
#
#   python tests/test_execution_model_soak.py record [--write] [--jobs N]
#   python tests/test_execution_model_soak.py walks SEED [INDEX ...]
#   python tests/test_execution_model_soak.py replay SCENARIO SYMBOL [SYMBOL ...]
#   python tests/test_execution_model_soak.py minimize SEED INDEX
#
# ``record`` walks the fixed seed, every finding answering for whatever has its shape, and
# prints the record as it would be written; with ``--write`` it replaces the one in this file
# (between the two marker lines below). It REFUSES to do either if a verdict stands in any
# walk, or if a walk could not be taken: a record is of a green seed. ``--jobs`` walks in
# that many processes. Taking it is a reviewed act: what changed, and why, is read before it
# is committed (``git diff`` of the block names the walks whose lines differ).
#
# ``walks`` prints one line of JSON a walk of a seed (all of them, or the ones named): its
# scenario, its lap, its symbols, its line as it would be recorded, and what stands in it.
# Two trees that disagree about a digest are told apart by a diff of that. ``replay`` plays
# a sequence by name and says what stands in it, step by step; ``minimize`` makes a walk in
# which something stands short and prints it as a pinned test.
# ---------------------------------------------------------------------------

BEGIN = '# --- THE RECORD OF THE FIXED SEED: begin (written by `record --write`: see RECORDING) ---'
END = '# --- THE RECORD OF THE FIXED SEED: end ---'


def _line(recorded: Sequence) -> Recorded:
    """A line as JSON holds it (lists), as it is on record (tuples)."""
    scenario, lap, drawn_, digest, judged, counts, answered, ended = recorded
    return Recorded(scenario, lap, drawn_, digest, judged, tuple(counts),
                    tuple((finding, count) for finding, count in answered), ended)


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


def render(held: Mapping) -> str:
    """The record as it is written into this file, between its two marker lines."""
    lines = [BEGIN, 'RECORD = {', f"    'seed': {held['seed']}, 'walks': {held['walks']}, 'steps': {held['steps']},",
             f"    'digest': '{held['digest']}',", *_mapping('counts', held['counts']),
             *_mapping('answered', held['answered']), "    'walked': ("]
    for each in held['walked']:
        line = Recorded(*each)
        lines += [f'        ({line.scenario!r}, {line.lap}, {line.drawn!r},',
                  f'         {line.digest!r},',
                  f'         {line.judged}, {line.counts!r}, {line.answered!r}, {line.ended!r}),']
    return '\n'.join(lines + ['    ),', '}', END])


def _walks(arguments: list) -> None:
    seed, indices = int(arguments[0]), [int(index) for index in arguments[1:]] or list(range(WALKS))
    for index in indices:
        scenario, lap = plan(seed)[index]
        found = walk(seed, index, pinned=PINNED)
        print(json.dumps({'index': index, 'scenario': scenario, 'lap': lap, 'names': found.names,
                          'recorded': recorded_of(found, lap), 'stands': found.stands}), flush=True)


def _record(arguments: list) -> None:
    jobs = int(arguments[arguments.index('--jobs') + 1]) if '--jobs' in arguments else 1
    children = [subprocess.Popen([sys.executable, str(Path(__file__)), 'walks', str(FIXED),
                                  *map(str, range(job, WALKS, jobs))], stdout=subprocess.PIPE, text=True)
                for job in range(jobs)]
    told: dict = {}
    for child in children:
        out, _err = child.communicate()
        if child.returncode:
            raise SystemExit('a walk of the fixed seed could not be taken: no record is taken of it')
        told.update((each['index'], each) for each in map(json.loads, out.splitlines()))
    standing_ = {index: each['stands'] for index, each in sorted(told.items()) if each['stands']}
    if standing_ or sorted(told) != list(range(WALKS)):
        raise SystemExit(f'the fixed seed is not green, and no record is taken of it: something stands in walks '
                         f'{sorted(standing_)} ({standing_})')
    lines = [_line(told[index]['recorded']) for index in range(WALKS)]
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
    print(f'the record of seed {FIXED} is written: {counts}; answered {answered}; below a floor: {below(counts)}',
          file=sys.stderr)


def _replay(arguments: list) -> None:
    found = replay(arguments[0], arguments[1:], pinned=PINNED)
    print(f'{found.scenario}: {SEPARATOR.join(found.names)}\n  {dict(found.counts)}; answered {dict(found.answered)}')
    print(what_stands(found) + '\n' + found.told if found.stands else '  nothing stands')


def _minimize(arguments: list) -> None:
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
    'digest': 'b4865343972884694cb6bdfa98eaef8c5a042e2f0e5b52531ec1f95a6eee71f6',
    'counts': {'orders': 785, 'fills': 310, 'drops': 149, 'reconnects': 100, 'restarts': 106,
        'late answers': 51, 'to-markets': 15, 'outage events': 92, 'outage calls': 399},
    'answered': {'FN-A': 40, 'FN-AB': 5, 'FN-AD': 17, 'FN-AE': 1, 'FN-AF': 1, 'FN-AK': 6, 'FN-B': 12,
        'FN-C': 45, 'FN-D': 1, 'FN-H': 86, 'FN-I': 95, 'FN-J': 59, 'FN-K': 6, 'FN-L': 11, 'FN-M': 17,
        'FN-T': 13, 'FN-W': 230},
    'walked': (
        ('in-from-flat/nominal/flat/prompt', 0, '90d715c693c67c09',
         '7b032dfeba035a4b25b9adf35cae751aa43ec4e68b777ca846b66899b2a755a8',
         50, (10, 2, 3, 1, 2, 0, 0, 0, 10), (('FN-C', 2), ('FN-L', 1)), ''),
        ('lag/nominal/long-100/position-held', 0, '03bf15fc486326ae',
         '80177524fe35437574d84ce553ba347268fea6993598d7df437ad989683d12fe',
         48, (13, 6, 2, 2, 0, 3, 0, 3, 2), (('FN-A', 1), ('FN-I', 1), ('FN-J', 2)), ''),
        ('out-of-a-long/daily-loss/long-100/prompt', 0, '3d11e9245cbdac85',
         'df053eb7d9d9adc3949a78765102b6649c82f1522b9246373fe98a7869bc260f',
         53, (7, 4, 2, 2, 1, 0, 0, 1, 9), (('FN-I', 7), ('FN-J', 3)), ''),
        ('refused-from-flat/restore-marker/flat/prompt', 0, '7b9d55213e48ed15',
         '3d5753cf83dfca5144f10ca21a3e0ae826cb8c9038e0994f3b4c602cf467d7f6',
         50, (0, 0, 3, 1, 2, 0, 0, 0, 7), (), ''),
        ('every-class.unacknowledged/nominal/long-100/ack-held', 0, '12dc65f74663d004',
         '875f48633a2984c9a9b63a0257b7eb403733e81a20882b22887171093aa036cd',
         55, (17, 4, 1, 1, 1, 1, 2, 4, 3), (('FN-AD', 2), ('FN-B', 2), ('FN-H', 4), ('FN-J', 3)), ''),
        ('two-owners/nominal/long-100/prompt', 0, '812c6b4f02abcdd7',
         'c2ff5d8d87d81040ee21a8dd09211efa36d2fe40c824b98e18f5088d62858915',
         49, (7, 1, 3, 2, 1, 0, 0, 0, 9), (('FN-I', 7),), ''),
        ('approver-tier/approver-tier/long-100/prompt', 0, 'ff06449faa31e6f8',
         '7bf3df039b12ea6ee3bb8617fc6698675a622a1364d49882451bd0cb890b2a11',
         48, (4, 5, 2, 2, 2, 0, 0, 1, 3), (), ''),
        ('slow-broker/nominal/long-100/cancel-held', 0, 'f65842257aeb94c0',
         'ee3434db033a377248458e9e222961ebb1c41bec6c395718932fcbaddf64b0b3',
         45, (5, 5, 2, 1, 2, 1, 0, 2, 5), (('FN-I', 4),), ''),
        ('link-and-process/no-gate/long-100/prompt', 0, 'c19ec2796b20189c',
         'f08b2f07eb1ff76c2e0b06595eb6a35f991bc64ef4d121aa70e639e1ca74a138',
         53, (0, 0, 1, 1, 1, 0, 0, 0, 17), (('FN-I', 10),), ''),
        ('every-class/nominal/long-100/prompt', 0, '8fdb7086c6adb941',
         '0eb3f8c5e1763e03768efcadd73a8dc386d71034e296d3f4b64d21601badaf0b',
         52, (20, 5, 1, 1, 0, 0, 1, 0, 1), (('FN-C', 1), ('FN-H', 22), ('FN-J', 2)), ''),
        ('beside-an-exit/quote-unset/long-100/prompt', 0, '294650b0ccdbdb5e',
         '610febd45c96cdec3c0cbcf5e0f2b5da53b8fce22f1b847c5a048b1d86ff6c75',
         52, (3, 1, 3, 1, 2, 0, 0, 0, 10), (('FN-J', 1),), ''),
        ('proposals/approval-required/flat/prompt', 0, 'a4f6cc2b2e76121a',
         'a3b35ffe34c2c61e6d2f9843eadc8a1847cc6337717ec2c5688fd4853b32e460',
         54, (6, 4, 1, 1, 1, 0, 2, 1, 0), (('FN-J', 1),), ''),
        ('conversions/nominal/long-100/cancel-held', 0, 'bd2690ac8e8fd8f7',
         '019c9b211659d52e435f13e973b6eee23312318017164156d5d3c5aae76ef11a',
         52, (14, 1, 0, 0, 3, 3, 2, 0, 0), (('FN-C', 16), ('FN-K', 2)), ''),
        ('boot-interleavings/nominal/long-100/prompt/zmq-2s', 0, '889318e62337098d',
         '01b67714ea690b74613fb0c398710a8ef7388462a69156a698692a32647cbd85',
         56, (14, 7, 2, 2, 3, 0, 0, 2, 0), (('FN-L', 3), ('FN-T', 9)), ''),
        ('attached-legs/nominal/long-100/prompt', 0, 'db446418e76057d9',
         'df36f4446b4f3dfe7a836e7e5895e26aada3b9d94f6110357a21760c18ae448e',
         45, (13, 2, 1, 1, 0, 0, 0, 0, 0), (), ''),
        ('sessions/overnight/flat/prompt', 0, 'e6c4559388800751',
         'e5e67207307266b4b9d36f90bcecf7ed5c34c47c22b590d81892549319e090d1',
         54, (7, 0, 3, 1, 2, 0, 0, 1, 5), (), ''),
        ('second-instrument/nominal/long-100+y/prompt', 0, '09e59b366cbe5116',
         '42396cbbd4d91cfb84ef6036426e01bc6d932065ed12bae3f7698f8407257091',
         49, (6, 4, 3, 2, 2, 0, 0, 3, 8), (('FN-AD', 1), ('FN-I', 5)), ''),
        ('turnover/turnover-cap/flat/prompt', 0, '1a4f504c67e98867',
         'c2fd1d6e11ae425f6fda3ea7d09424b1fac92b0aa1835eadad8b62851131b7ad',
         53, (1, 0, 1, 1, 2, 0, 0, 0, 13), (('FN-M', 6),), ''),
        ('outage/nominal/long-100/prompt', 0, '6bca4368af89ed1a',
         'f9c2023ec3bbab90f3fc3d32459713144f30c81f348ceac9c849ad0722d7fbbe',
         54, (18, 2, 3, 1, 4, 0, 0, 1, 1), (), ''),
        ('unreadable-quote/quote-unset/long-100/prompt', 0, 'c69e492e5e1a8a74',
         'ebd65c1e6d47227942eedf232c6b847b787cc839577c42bf5fecf76928dc2e68',
         55, (7, 2, 2, 1, 0, 0, 0, 1, 3), (('FN-J', 1),), ''),
        ('every-class.fill-unreported/nominal/long-100/position-held', 0, '4390ec5b2d37a9e9',
         '347d35fb258ae7f8bb99e7707acf38b1f14b17849731d71f75339039ed870469',
         50, (8, 6, 3, 2, 2, 0, 0, 1, 5), (('FN-A', 2), ('FN-I', 2), ('FN-J', 1)), ''),
        ('every-class.cancel-outstanding/nominal/long-100/cancel-held', 0, 'ba506e7bfc583d62',
         '9903e2607a40ba5bac9f6e3d4de502236ab6d346540e305651ec8c67cdc63868',
         55, (12, 10, 1, 1, 2, 1, 0, 1, 0), (('FN-K', 1),), ''),
        ('contract-shapes/nominal/long-100/prompt', 0, '8b42602d864b1b46',
         '7c896e9eb82f39f6a7f6c2f9bc0fb239c7b607390d8b252e67450711e7627f99',
         48, (10, 4, 4, 3, 1, 0, 0, 1, 2), (('FN-I', 1),), ''),
        ('concentration/concentration-cap/flat/prompt', 0, 'c8b7bc823d043093',
         'faec77bf37992b501ec3b59b608592ed73e22abc3e670ddf529a67fe665a8d0d',
         51, (14, 8, 1, 1, 1, 0, 0, 1, 0), (('FN-D', 1), ('FN-J', 2), ('FN-L', 3)), ''),
        ('malformed/nominal/long-100/prompt', 0, '1ab2f4f23ed68ac3',
         'e17881863e99c24012c622efd73185c6c5714a153fffe583ad0b83bacd6c7a7d',
         51, (6, 3, 2, 2, 0, 0, 0, 1, 7), (('FN-I', 2), ('FN-L', 1)), ''),
        ('blank-statuses/nominal/long-100/prompt', 0, '3705418b7d27f05f',
         '0e2ccc5eb73e56e09383d665ebe3799cd34a45bf159dadc7afe4f1b8cfa1089a',
         49, (8, 3, 4, 3, 3, 0, 0, 2, 2), (('FN-I', 2), ('FN-J', 1)), ''),
        ('rejections/nominal/long-100/prompt', 0, '0c1a899cbeb7b937',
         'dd2ba5e217e3f3afc9ae30d0e94d6c3ff108b0118664b09302a0046817ad23b3',
         51, (33, 3, 2, 2, 1, 0, 0, 1, 2), (('FN-C', 13),), ''),
        ('out-of-a-short/nominal/short-100/prompt', 0, '58d5f3bcc297697c',
         'ea71fa5a7f12c83085f3151975480dc83eaf9a214763f5b8261995bad589198b',
         54, (7, 3, 2, 1, 0, 0, 0, 2, 8), (('FN-I', 1),), ''),
        ('asked-again/nominal/long-100/ack-held', 0, 'e52f02896e37ef2e',
         'a72332eddc2be385a7b46cbd71e87e5c135555a7506b6a2b3eb920b89962062f',
         50, (8, 3, 1, 0, 2, 1, 0, 1, 1), (('FN-AD', 1),), ''),
        ('in-from-flat/open-orders-unanswered/flat/prompt', 1, '0c2ed5b87d1f522b',
         'dc2ee167a170472b8fb46476b407a6b0f61429ea04bff4e2682efde3df8f7d4d',
         53, (13, 4, 0, 0, 2, 0, 0, 0, 0), (('FN-AK', 2), ('FN-W', 77)), ''),
        ('lag/nominal/long-100/exec-late', 1, '1cab1aba6b0aa718',
         '5596a44bcae3ae6f7fc7860c4826f93bfc383dd380399f811a632e2cd1aebfcc',
         53, (13, 8, 2, 2, 1, 8, 0, 2, 0), (('FN-AB', 5), ('FN-J', 2)), ''),
        ('out-of-a-long/pnl-unreadable+netliq-unreadable/long-100/prompt', 1, '4b4c97e7760f3cb7',
         'b8f772f1de6d1a3ad34c3f3f9cabef20c6d187b1829ac113c05ad6d6c119980c',
         50, (3, 2, 3, 1, 1, 0, 0, 0, 10), (), ''),
        ('refused-from-flat/margin-refused/flat/prompt', 1, 'bd6c2aace02bdc9b',
         '41e4e599b472ec599b09b6ec88230c2ad47e65e233a0c61d640b94d7fc9ca30c',
         52, (0, 0, 2, 1, 2, 0, 0, 0, 6), (), ''),
        ('every-class.unacknowledged/nominal/long-100/ack-held', 1, '46bcd5f7a4db47aa',
         '7b9533d5a5fa0a0538862924db8d5f452d42c97908817bed534fa0c6343b9b2e',
         61, (24, 3, 2, 2, 0, 0, 0, 2, 0), (('FN-B', 4), ('FN-C', 2), ('FN-H', 18), ('FN-J', 2)), ''),
        ('two-owners/nominal/long-100/prompt', 1, '8f4228667fc01677',
         'c0f01d51601b711f00239e881f7427223d7a53563d5b8c5ac0b7ec3018fee653',
         49, (6, 2, 1, 0, 2, 0, 0, 1, 8), (('FN-J', 1),), ''),
        ('approver-tier/approver-tier/long-100/prompt', 1, '9f027cc7869217ed',
         'fd58dcc984ca5ecd590e185640bf8074b94183bca4c9796200e793f7e8ddffe1',
         48, (9, 10, 1, 1, 1, 0, 0, 1, 0), (), ''),
        ('slow-broker/nominal/long-100/ack-held', 1, '8a8db79e9aecec06',
         '48b1021953c0a314fec0eae109293217498e707007ea80e386582ccfc518c0f3',
         55, (18, 4, 2, 2, 0, 2, 0, 2, 0), (('FN-J', 2),), ''),
        ('link-and-process/nominal/long-100/prompt', 1, '3c5921cc54f98a49',
         '29cd60ca84a61d1c8e353d56f7507ed6f19674aa3839e9c2ff66cc492dd23f47',
         47, (8, 4, 2, 0, 1, 0, 0, 2, 5), (), ''),
        ('every-class/nominal/long-100/prompt', 1, '0029c041829cbdfd',
         'e6010446b8453d74a4bb89171aec2586be6322ad552d57b82afe6dc4dbbaf6c4',
         52, (12, 4, 2, 1, 2, 0, 0, 1, 0), (('FN-H', 8), ('FN-J', 1)), ''),
        ('beside-an-exit/daily-loss/long-100/prompt', 1, '22b2491e7796ff96',
         '1b5715116858b327dbbcdfdd08c81e0776ad2be8c4297b1765a1704e6b1ea865',
         55, (1, 3, 2, 1, 0, 0, 0, 0, 19), (), ''),
        ('proposals/approval-required/long-100/prompt', 1, '927903fb7ed6c4ae',
         '92ae70fdcd29a27117b5ed4b81b51ffec981af018bbd9ba7c9ec1e85399e7ecb',
         50, (7, 4, 2, 1, 3, 0, 3, 3, 7), (('FN-AD', 1), ('FN-J', 2)), ''),
        ('conversions/nominal/long-100/prompt', 1, '4fb547ee07d70549',
         'a44c5c4d99e6d6533a22c639ea52a68a6f83724feaf4111d8897f005ae8a1c8b',
         48, (10, 7, 2, 2, 1, 0, 0, 1, 2), (('FN-I', 1),), ''),
        ('boot-interleavings/nominal/long-100/prompt', 1, '2bebda34462a2d7a',
         '5c261c10039b2ba1f2ea0444fb4332f5890fc59ceb5c1a030f5d5ff7cb66a9bb',
         48, (10, 7, 1, 0, 4, 0, 0, 3, 5), (('FN-I', 1),), ''),
        ('attached-legs/nominal/flat/prompt', 1, '2e78155cba396846',
         'b60a037b7b9541fab6f29bec4e7afc32f8384cb454b1fcea7ae9e8c539454f5f',
         52, (18, 6, 3, 2, 1, 0, 0, 2, 2), (('FN-AD', 1), ('FN-AF', 1), ('FN-C', 3), ('FN-J', 3)), ''),
        ('sessions/overnight/long-100/prompt', 1, '9d9e783f7e74cf63',
         'e430e7d96b1a97d1d105f0da4584705170bbfceee0cacd092f15bc7c6b50834c',
         55, (12, 6, 3, 3, 1, 0, 0, 4, 6), (('FN-J', 2),), ''),
        ('second-instrument/nominal/long-100+y/prompt', 1, 'e8032935902f3be4',
         '00df5cdc751b73c310432b1a786a8fee00dddb552b9df6c704fd5312931000bf',
         51, (17, 2, 1, 1, 1, 0, 0, 0, 5), (('FN-AD', 1), ('FN-H', 13), ('FN-I', 2), ('FN-J', 2)), ''),
        ('turnover/turnover-cap/flat/prompt', 1, '901569c09db26cb3',
         'bf01fc1b1045c5137179656d2de6922e6e0081bfb0df540f4acb603620171ea2',
         53, (7, 4, 1, 1, 0, 0, 0, 1, 0), (('FN-J', 1), ('FN-M', 10)), ''),
        ('outage/nominal/long-100/prompt', 1, '694632972956f4a0',
         'd7f0f9b51b3cce498ad279d5717d7c0f6c6ea257489b8e0fa46552e1ab4d3d0d',
         50, (15, 5, 1, 1, 2, 0, 0, 1, 0), (), ''),
        ('unreadable-quote/quote-silent/long-100/prompt', 1, 'b8c224e563b1f113',
         '36a3273f0822e1ea7ca430b65758d7b8807749ea51008adbb865e20f964d3465',
         54, (0, 0, 2, 2, 0, 0, 0, 0, 21), (('FN-I', 15),), ''),
        ('every-class.fill-unreported/nominal/long-100/position-held', 1, 'cf99b97ca4719230',
         '049e58c6016fc0ed9b4e06afa2939cc8b9f69fbaeb5fcf4d49336b56e60ec2a0',
         54, (15, 5, 2, 2, 3, 2, 0, 2, 4), (('FN-A', 7), ('FN-I', 1), ('FN-J', 1)), ''),
        ('every-class.cancel-outstanding/nominal/long-100/cancel-held', 1, 'd29f516ca7246de9',
         '96aef03ba0058c0f83cef56426bbc9b80d219d6b3f1f97c3ba82ff0709d6feb2',
         58, (7, 7, 4, 3, 2, 0, 2, 5, 6), (('FN-AD', 3), ('FN-I', 1)), ''),
        ('contract-shapes/nominal/long-100/prompt', 1, 'e8c7f3a1409cfead',
         '87afc9342786cae1ded05e2e1c9d3cf76e5a762bdd7fb2ef6ae1593729e664c9',
         52, (12, 5, 3, 3, 0, 0, 0, 3, 3), (), ''),
        ('concentration/concentration-cap/flat/prompt', 1, '48926e396ad85181',
         'dd79526491e0eaf1d2e3d29fa4749e978fb0937cf54d8b7f444a05004d873c3e',
         49, (5, 3, 3, 2, 0, 0, 0, 3, 10), (('FN-J', 1), ('FN-L', 1)), ''),
        ('malformed/nominal/flat/prompt', 1, '34c91d71e7d03df9',
         '071fff38d6e980da69976f30e2199b1c64ddca43de17724707217bce2c2b3643',
         51, (2, 1, 2, 2, 2, 0, 0, 0, 7), (), ''),
        ('blank-statuses/nominal/long-100/prompt', 1, 'a948723e6a0fc902',
         'f33e45772f41fd95bc7486fa00648a29898ad3692615b5f79eb187f52fa5e7e3',
         50, (13, 2, 1, 1, 0, 0, 0, 1, 1), (('FN-I', 1), ('FN-J', 3)), ''),
        ('rejections/nominal/long-100/ack-held', 1, '81f5c1d7601f934f',
         '2f1615fe5965cb6fb42ed671104d6f1325d5bcee570260c66f03ec61ab64e36b',
         55, (6, 0, 1, 1, 1, 0, 0, 0, 19), (('FN-B', 2), ('FN-I', 12)), ''),
        ('out-of-a-short/overnight/short-100/prompt', 1, '450b333bdceabfbc',
         '192da827f3be5de07a783a0942d582861c61a6a4f45079e1e39a36f0a7c92eee',
         46, (0, 0, 2, 1, 0, 0, 0, 0, 12), (('FN-I', 9),), ''),
        ('asked-again/nominal/long-100/prompt', 1, '872bfdd68a18bc18',
         'b4c4b16a27d023d33960d2f6ba161b01338edad18b989ce5d306b1ca8dcc8a87',
         49, (13, 2, 1, 0, 1, 0, 0, 0, 1), (('FN-AE', 1), ('FN-I', 1), ('FN-J', 1)), ''),
        ('in-from-flat/positions-unanswered/flat/prompt', 2, '0d080a66c355cd64',
         'a3098aced375e1f9d457d774e992a13c2f9c06c319717c5191193ceae593ad71',
         49, (10, 5, 1, 0, 2, 0, 0, 1, 4), (('FN-AD', 1), ('FN-AK', 2), ('FN-I', 2), ('FN-W', 94)), ''),
        ('lag/nominal/long-100/position-late', 2, 'bf3f3a148b7499a2',
         'a6288011151607004497dbcb3ca9c68e5e7884da343e6f7e757b4442182bd933',
         51, (14, 10, 3, 2, 1, 10, 0, 2, 1), (('FN-A', 13), ('FN-J', 1), ('FN-L', 1)), ''),
        ('out-of-a-long/filter-denies/long-100/prompt', 2, '9fc23ffdd96fd64c',
         '9249af93a433802c2677cbbd52000ecedc589b8273eed9f444f79cff7dccdfb7',
         54, (2, 2, 2, 1, 0, 0, 0, 0, 12), (), ''),
        ('refused-from-flat/no-gate/flat/prompt', 2, '80847656e2d12666',
         'd054f36150bac98e6bab1168ccc5edf9c361ca6161370a30b6013b37c8ec04d9',
         55, (0, 0, 2, 2, 0, 0, 0, 0, 15), (), ''),
        ('every-class.unacknowledged/nominal/long-100/ack-held', 2, 'fe6c61750cc1164d',
         'dd29bb2d2752a513fe2ea2480a4707faf223f00f20b76b0e3ab48f020b222c83',
         54, (18, 1, 2, 2, 2, 3, 0, 2, 0), (('FN-C', 3), ('FN-H', 4), ('FN-J', 2)), ''),
        ('two-owners/nominal/long-100/prompt', 2, 'c3bd7ef32e081f80',
         'e126d8622140020179e0ecf664a86fb2614c03e9415637591d59ba912219470b',
         48, (10, 3, 2, 2, 2, 0, 0, 0, 6), (('FN-J', 2),), ''),
        ('approver-tier/approver-tier/long-100/prompt', 2, '98e61f5e76447d9e',
         '767ca6356067d1165861a3a3dca9be4c766cb6f0637cafa4e27a6823432f8507',
         50, (10, 6, 1, 0, 3, 0, 0, 0, 2), (), ''),
        ('slow-broker/nominal/long-100/quiet', 2, 'd645d6433e46b1a9',
         '5f476c86b279e5848a56bf11c2ac02767ac71c1aed51e2b60d79d4af85755caf',
         48, (10, 1, 0, 0, 2, 4, 0, 0, 0), (('FN-B', 4), ('FN-K', 2)), ''),
        ('link-and-process/no-gate/long-100/prompt', 2, '65f63af628090b06',
         'f9257b7128aba76df7809e11c455f10c069d03213d9186a9fa013890afced21f',
         51, (6, 3, 2, 1, 3, 0, 0, 1, 2), (), ''),
        ('every-class/nominal/long-100/prompt', 2, '4620d41ed7b82cd5',
         '135752cd7aec6e01dbd3d1cce2e0a8b323c78d8791d16b67200a4651d86c86fa',
         56, (17, 4, 2, 1, 0, 0, 1, 3, 3), (('FN-C', 1), ('FN-H', 7), ('FN-I', 2), ('FN-J', 2)), ''),
        ('beside-an-exit/open-orders-unanswered/long-100/prompt', 2, 'd7e9ad5bf0c42965',
         '537925ad0e12d0914252a2130d5255a50e17b8762744811f5446c3d04d0b8581',
         53, (18, 7, 0, 0, 2, 0, 0, 0, 0), (('FN-AK', 2), ('FN-J', 2), ('FN-W', 59)), ''),
        ('proposals/approval-required/flat/prompt', 2, '3aa3f6b11b349e38',
         '5781f321c9f7f16655c18b4226db17d2a9c59c591d39970e16604f74dd129c36',
         50, (6, 10, 2, 2, 0, 0, 0, 1, 0), (), ''),
        ('conversions/nominal/long-100/cancel-late', 2, 'fd5fbfed88cba2cf',
         '4d34a3b150428a82bfeca8ac5f37b3a50df2abf672576eb7a9f9aa085087b4bb',
         53, (14, 4, 2, 1, 3, 10, 1, 1, 1), (('FN-C', 2),), ''),
        ('boot-interleavings/nominal/long-100/prompt/zmq-2s', 2, '7cf86174c7c661c8',
         '48ceee536bd7e972ac76dc42ab355e607d56d121292c8a2a941288727ae476af',
         57, (8, 4, 1, 0, 1, 0, 0, 0, 13), (('FN-T', 4),), ''),
        ('attached-legs/nominal/long-100/prompt', 2, 'd50f253b30ab785d',
         '7172a023cfa2b82ee8e30820d4121223a9af43d705c6437242c6bfcec0d871ce',
         52, (5, 1, 2, 1, 0, 0, 0, 1, 13), (('FN-AD', 4),), ''),
        ('sessions/extended/long-100/prompt', 2, 'acfb6ce2aa30a21d',
         '1198f3145b7e9b7619d3e0506219ebdf9d9a294134bb51b264985d43693c189c',
         53, (18, 9, 2, 1, 1, 0, 0, 1, 1), (('FN-J', 2),), ''),
        ('second-instrument/nominal/long-100+y/prompt', 2, 'ceb4d23d3d55c5fd',
         '6ca7e5a8648e5d2fe35e5d2c97943c622606e4e6599adcd2da128d045eeedec2',
         49, (15, 6, 0, 0, 0, 0, 0, 0, 0), (('FN-L', 1),), ''),
        ('turnover/turnover-cap/flat/prompt', 2, '9913921aa932c1ad',
         'e1deffe6ca10b39e70cdce68ad1e80ba55b8f5c0198078dae4a2787cb95af35e',
         45, (3, 3, 2, 1, 3, 0, 0, 1, 8), (('FN-AD', 2), ('FN-I', 1), ('FN-M', 1)), ''),
        ('outage/nominal/long-100/prompt', 2, '619aa3ff647a6392',
         '360e81cfb85811e6b95a336a96e8b97c9cd78cf7bfacf5881384f6dd934a3d5d',
         55, (10, 5, 3, 1, 1, 0, 0, 2, 10), (), ''),
        ('unreadable-quote/quote-minus-one/long-100/prompt', 2, 'c2baff44079a87f5',
         'd390ed403420b64dcfb830f1922d942b8fdf3c24fdb67c7bfd2c89b560f13d1f',
         49, (3, 3, 2, 0, 3, 0, 0, 0, 11), (('FN-I', 3),), ''),
        ('every-class.fill-unreported/nominal/long-100/position-held', 2, '4fb7bc5a0e844f61',
         'ecc8f77d90308244bfcdeadde18b74e6e251ff546adf6caa1e4fea24a0dcd156',
         54, (24, 9, 1, 1, 0, 1, 1, 3, 3), (('FN-A', 17), ('FN-C', 2), ('FN-H', 10), ('FN-J', 7)), ''),
        ('every-class.cancel-outstanding/nominal/long-100/cancel-held', 2, '0c7b62485961d215',
         'fc326c7f3b4418f0353fae3b81198fb57b7a4c9702a8d420be6a494310017d90',
         55, (10, 6, 2, 2, 0, 1, 0, 2, 2), (('FN-I', 1), ('FN-K', 1)), ''),
    ),
}
# --- THE RECORD OF THE FIXED SEED: end ---


if __name__ == '__main__':
    command, *rest = sys.argv[1:] or ['walks', str(FIXED)]
    {'record': _record, 'walks': _walks, 'replay': _replay, 'minimize': _minimize}[command](rest)
