"""The exploration of the execution model: every sequence over an alphabet, to a depth
(``tests/execution_model/explore.py``, the families of ``catalogue.py``, ``explored.py``).

THE CLAIM. For every scenario of the catalogue (a world with nothing or one thing wrong, a
starting inventory, a broker of one disposition, a boot interleaving) and EVERY sequence of
at most ``depth`` symbols of its alphabet in which each symbol applies when its turn comes,
the real order path, driven against the simulated gateway, is judged after every step by
the specification (``tests/invariants/execution_spec.py``), and the specification says
nothing of it that a pinned finding does not answer for, by an exact predicate, counted,
within a recorded ceiling. Nothing is sampled: the sequences are ``itertools.product`` over
the alphabet's own order, shortest first, so a failure names the shortest sequence that
shows it.

What these tests hold it to:

* ONE TEST PER SCENARIO, so a failure names it. The scenario is explored and is its RECORD
  (``tests/execution_model/expected_counts.json``): the sequences, the symbols they
  performed, the judgments, the order frames on the wire, the dead prefixes, how often each
  symbol of the alphabet was a step, what every finding answered for, what stands, the
  pairs of symbol classes that ran back to back, and a SHA-256 over everything the caller,
  the judge and the broker saw at every step of every sequence. Re-recording is a reviewed
  act (``python tests/test_execution_model.py record``: see RECORDING at the foot).
* NOTHING STANDS. No verdict of any sequence is left unanswered, in any scenario. A finding
  answers for no more than was recorded: the ceilings a scenario is explored with are its
  recorded counts, and one verdict more stands and fails it.
* NO SCENARIO IS VACUOUS. Every symbol of a scenario's alphabet is a step of at least one of
  its sequences, and a scenario that puts no order on the wire is declared as one that
  should not (and one that is declared so puts none).
* THE PAIR MATRIX IS COMPLETE. Over tier 2, every ordered pair of symbol classes (a caller
  action then a caller action, a caller action then a broker event, a broker event then a
  caller action) ran back to back in some sequence, but the pairs that cannot happen, which
  are listed with the reason and are held to never having run. Read off the record, so it
  is checked in every tier; what makes the record true is the tier-2 run of each scenario.
* DETERMINISM, not assumed: a scenario explored twice in one process is the same record;
  explored in two more processes under two other values of ``PYTHONHASHSEED`` it is the
  same record again; and asking what applies finds exactly the dead prefixes that running
  into them finds. The record a tier-1 scenario is held to is the same one in tier 2, where
  it runs on production's own event table: the conformance of the in-memory table.
* THE EXPLORER is what it says: shortest first, in the alphabet's order; a dead prefix ends
  everything that extends it; what is given is so in every world; a sequence is judged once
  more a second after its last symbol; a verdict two findings answer for is refused, and
  says in which sequence.
* THE EVENTS of the catalogue (the broker's, time, the process) each apply exactly where
  they say and do what they say, through the simulated gateway's own events.
* WHAT THE EXPLORATION FOUND is on record in ``explored.py``, and every entry of it is held
  here: its positive (the shortest sequence that shows it, on which the findings' own
  register answers for nothing and the exploration's does), its near-misses (the same
  record with one structured thing different, which nothing answers for), and a strict
  xfail that names the finding.

TIERS. Tier 1 is in the default suite: seven families in eight scenarios at depth 2 where
nothing is wrong, with a prompt broker and with one that holds its acknowledgements back,
and one family at depth 1 (after an exit that is already working) under each of the sixteen
worlds that refuse new exposure: 492 sequences in 24 scenarios. Tier 2
(``MMR_EXEC_MODEL_TIER=2``; in shards with ``MMR_EXEC_MODEL_SHARD=i/n``) is every scenario:
depth 3 where opening is allowed and depth 2 under each refusing world (the ones with two
and three things wrong included), every disposition of the broker, both instruments, both
boot interleavings, and the four scenarios that complete the pair matrix: 12,113 sequences
in 112 scenarios. It explores the tier-1 scenarios again, and everything on DuckDB.

WHAT IT COSTS is said where it is measured (``COST``, near the foot), against what the design
gave it. In short: the design's sixty seconds for the WHOLE of tier 1 were spent before this
component was added (the pinned sequences and the single-step product take more than that
by themselves), and this file's tier 1 is most of a minute of CPU more. That is not this
file's to settle; it is said in the component's report.

WHAT IS NOT HERE. The conversions (``mmr to-market``) and proposals are the SDK bridge's
(they go through the real ``MMR`` and a proposal store, which is that component's): no
family has them, and the pair matrix has no class for them yet. And what the exploration
does not do is said in ``explore.py``.
"""
from __future__ import annotations

import ast
import dataclasses
import json
import os
import subprocess
import sys
import time
from collections import Counter
from functools import lru_cache
from pathlib import Path

if __name__ == '__main__':                      # run alone: what tests/conftest.py does for the suite
    sys.path[:0] = [str(Path(__file__).resolve().parent), str(Path(__file__).resolve().parents[1])]

import pytest

from execution_model import catalogue, explored, findings
from execution_model import explore as explorer
from execution_model.catalogue import (
    CLASSES, ENVIRONMENTS, EVENT_CLASSES, EVENTS, FAMILIES, SCENARIOS, STARTS, SYMBOLS, Family, Scenario, Scene,
    named,
)
from execution_model.explore import EPILOGUE, ExploreError, Record, explore, play, sequences_of
from execution_model.gateway import (
    ACK_HELD, CANCEL_HELD, CANCEL_LATE, DISPOSITIONS, POSITION_HELD, PROMPT, X, Y,
)
from execution_model.observe import S
from execution_model.runtime import SENTRY, Runtime
from execution_model.world import World

REPOSITORY = Path(__file__).resolve().parents[1]
RECORD = Path(explorer.__file__).with_name('expected_counts.json')

TIER = catalogue.tier()
EVENTS_TABLE = catalogue.events()

# As in the other files of the model: a stalled thread is named by the harness after 120
# REAL seconds, never by a pytest timeout. The largest scenario of tier 1 is a few seconds;
# the largest of tier 2 is some hundreds of sequences on DuckDB, which is minutes.
pytestmark = pytest.mark.timeout(300 if TIER == 1 else 3600)


@pytest.fixture(autouse=True)
def _no_world_outlives_its_test():
    """One World at a time: whatever a failed test left open is closed here, and said."""
    yield
    leaked = World.abandon()
    assert leaked is None, 'the test left a World open (it has been closed)'
    assert Runtime.current is None and not SENTRY.armed


def recorded() -> dict:
    """name -> the Record a scenario is held to. (With no record at all, as when the first one
    is being taken, there is none: and then every test of a scenario fails, by name.)"""
    if not RECORD.exists():
        return {}
    return {name: Record.from_json(each) for name, each in json.loads(RECORD.read_text())['scenarios'].items()}


EXPECTED = recorded()


# ---------------------------------------------------------------------------
# THE EXPLORATION: one test per scenario
# ---------------------------------------------------------------------------

@lru_cache(maxsize=None)
def explored_once(name: str) -> explorer.Explored:
    """A scenario, explored once per process with its recorded counts as its ceilings."""
    return explore(SCENARIOS[name], EVENTS_TABLE, dict(EXPECTED[name].attributed))


def differences(found: Record, pinned: Record) -> str:
    """Where two records differ, field by field, for a person."""
    lines = []
    for field in dataclasses.fields(Record):
        now, then = getattr(found, field.name), getattr(pinned, field.name)
        if now == then:
            continue
        if field.name in ('pairs', 'performed', 'attributed', 'stand'):
            gone, new = sorted(set(then) - set(now)), sorted(set(now) - set(then))
            lines.append(f'  {field.name}: no longer {gone}; new {new}')
        else:
            lines.append(f'  {field.name}: explored {now!r}, recorded {then!r}')
    return '\n'.join(lines)


@pytest.mark.parametrize('name', [scenario.name for scenario in catalogue.shard(catalogue.scenarios(TIER))])
def test_every_sequence_of_a_scenario_is_judged_and_the_scenario_is_its_record(name):
    """One scenario: every sequence over its alphabet to its depth, each in a world of its own,
    each step judged; and the whole of it is the record, to the count and to the digest. No
    verdict stands; no finding answered for more than was recorded; every symbol was a step
    of some sequence; and it put orders on the wire unless it is declared as one that does not."""
    assert name in EXPECTED, f'{name} has no record: take one (see RECORDING at the foot of this file)'
    scenario, pinned = SCENARIOS[name], EXPECTED[name]
    found = explored_once(name)
    assert found.record == pinned, (
        f'{name} is not its record:\n{differences(found.record, pinned)}\n  over a ceiling: {dict(found.over)}\n'
        f'{found.standing()}')
    assert found.over == () and found.record.stand == ()
    assert found.idle() == [], f'{found.idle()} never applied in {name}: a symbol a scenario lists is a step of it'
    assert (found.record.orders == 0) == bool(scenario.family.quiet), (found.record.orders, scenario.family.quiet)
    assert found.worlds == found.record.sequences               # a world was spent on a sequence, and on nothing else
    assert all(len(each.names) <= scenario.depth for each in found.played)


# ---------------------------------------------------------------------------
# THE RECORD, read without running anything
# ---------------------------------------------------------------------------

REFUSING = [environment.name for environment in catalogue.environments(1, flags=1) if environment.refuses]


def of_tier(tier: int) -> dict:
    return {scenario.name: EXPECTED[scenario.name] for scenario in catalogue.scenarios(tier)}


def test_the_record_is_of_every_scenario_and_of_no_other_and_nothing_stands_in_it():
    """Every scenario of the catalogue has its record and no record is of anything else; in no
    scenario does a verdict stand; and whatever answers for one is a finding of the register
    the exploration is judged with."""
    assert sorted(EXPECTED) == sorted(SCENARIOS)
    assert {name: record.stand for name, record in EXPECTED.items() if record.stand} == {}
    known = {finding.id for finding in explored.PINNED}
    assert {finding for record in EXPECTED.values() for finding, _count in record.attributed} <= known
    assert all(count > 0 for record in EXPECTED.values() for _finding, count in record.attributed)
    assert all(len(record.digest) == 64 for record in EXPECTED.values())
    assert len({record.digest for record in EXPECTED.values()}) == len(EXPECTED)         # no two scenarios are one


def test_no_scenario_is_vacuous_and_one_that_puts_nothing_on_the_wire_is_declared():
    """Every symbol a scenario lists is a step of at least one of its sequences (so no alphabet
    carries a symbol that could never apply there), and a scenario's sequences put orders on
    the wire unless its family says why they do not."""
    for name, record in EXPECTED.items():
        scenario = SCENARIOS[name]
        assert [symbol for symbol, _count in record.performed] == sorted(scenario.alphabet), name
        assert [symbol for symbol, count in record.performed if not count] == [], name
        assert (record.orders == 0) == bool(scenario.family.quiet), name
        assert record.sequences > 0 and record.steps >= record.sequences and record.judged > record.steps, name
        # (No sequence is longer than the depth, and at depth 1 every sequence is one symbol.)
        assert record.steps <= record.sequences * scenario.depth, name
    quiet = sorted({SCENARIOS[name].family.name for name, record in EXPECTED.items() if not record.orders})
    assert quiet == ['refused-from-flat'] and FAMILIES['refused-from-flat'].quiet


def test_tier_1_is_depth_2_where_nothing_is_wrong_and_depth_1_under_each_world_that_refuses():
    """What the default suite explores, as the design sizes it: families at depth 2 where nothing
    is wrong, with a prompt broker and with one that holds its acknowledgements back; and depth
    1 under each of the worlds that refuse new exposure (after an exit that is already working:
    a single caller action in each of those worlds is the single-step product's)."""
    first = catalogue.scenarios(1)
    nominal = [scenario for scenario in first if scenario.environment.name == 'nominal']
    refusing = [scenario for scenario in first if scenario.environment.name != 'nominal']
    assert all(scenario.depth == 2 and scenario.zmq_start == 0.0 for scenario in nominal)
    assert [scenario.disposition.name for scenario in nominal] == [
        'prompt', 'ack-held', 'prompt', 'prompt', 'prompt', 'ack-held', 'prompt', 'prompt']
    assert [scenario.family.name for scenario in nominal] == [
        'out-of-a-long', 'out-of-a-long', 'out-of-a-short', 'in-from-flat', 'attached-legs', 'slow-broker',
        'two-owners', 'link-and-process']
    assert [scenario.environment.name for scenario in refusing] == REFUSING and len(REFUSING) == 16
    assert all((scenario.family.name, scenario.depth, scenario.disposition) == ('beside-an-exit', 1, PROMPT)
               for scenario in refusing)
    assert all(scenario.tier == 1 for scenario in first) and len(first) == 24
    # Tier 2 explores every scenario of tier 1 as well, and they come first.
    assert catalogue.scenarios(2)[:len(first)] == first and catalogue.scenarios(3) == catalogue.scenarios(2)


def test_tier_2_is_every_family_every_disposition_both_instruments_and_both_boot_interleavings():
    everything = catalogue.scenarios(2)
    assert {scenario.family.name for scenario in everything} == set(FAMILIES) and len(FAMILIES) == 26
    assert {scenario.disposition.name for scenario in everything} == set(DISPOSITIONS) and len(DISPOSITIONS) == 9
    assert {scenario.zmq_start for scenario in everything} == {0.0, 2.0}
    assert {scenario.start.name for scenario in everything} == {'flat', 'long-100', 'short-100', 'long-37',
                                                                'long-100+y'}
    on_y = [scenario.name for scenario in everything
            if any(named(symbol).cls == 'second-instrument' for symbol in scenario.alphabet)]
    assert len(on_y) >= 6 and 'second-instrument/nominal/long-100+y/prompt/d3' in on_y
    # Depth 3 where opening is allowed, for every family that is about what a sequence comes to ...
    deep = {scenario.family.name for scenario in everything if scenario.depth == 3}
    assert all(SCENARIOS[name].environment.states == () for name in SCENARIOS if SCENARIOS[name].depth == 3)
    assert deep == {'out-of-a-long', 'out-of-a-short', 'in-from-flat', 'attached-legs', 'slow-broker', 'rejections',
                    'blank-statuses', 'two-owners', 'lag', 'link-and-process', 'malformed', 'second-instrument',
                    'boot-interleavings', 'turnover'}
    # ... and depth 2 under each world that refuses new exposure: every way out of a long, in every one of them.
    assert all(f'out-of-a-long/{name}/long-100/prompt/d2' in SCENARIOS for name in REFUSING)
    under = {scenario.environment.name for scenario in everything if scenario.depth >= 2}
    assert set(REFUSING) <= under and {'extended', 'turnover-cap', 'concentration-cap'} <= under
    # Every world of the catalogue is explored: the ones with two and three things wrong at once included,
    # in each of which every way out of a long is.
    assert {scenario.environment.name for scenario in everything} == set(catalogue.WORLDS)
    assert len(catalogue.SEVERAL) == 10 and all(
        f'out-of-a-long/{name}/long-100/prompt/d2' in SCENARIOS for name in catalogue.SEVERAL)


# What the two tiers come to, from the record. Recorded 2026-12-11 on the unmodified code; a change to these is a
# change to the record, and is reviewed with it.
#           scenarios, sequences, symbols performed, order frames on the wire, dead prefixes
TIER_1 = (24, 492, 831, 789, 49)
TIER_2 = (112, 12113, 29531, 25483, 1310)
# finding -> the verdicts it answers for, over the whole of tier 2
ANSWERED = {'FN-A': 474, 'FN-AB': 4, 'FN-AC': 2, 'FN-AD': 1, 'FN-AE': 1, 'FN-B': 252, 'FN-C': 212, 'FN-D': 59,
            'FN-H': 282, 'FN-I': 37, 'FN-J': 1606, 'FN-K': 162, 'FN-L': 11, 'FN-M': 112, 'FN-T': 1, 'FN-W': 601}


def totals(records: dict) -> tuple:
    return (len(records), *(sum(getattr(record, field) for record in records.values())
                            for field in ('sequences', 'steps', 'orders', 'dead')))


def test_what_the_two_tiers_come_to():
    assert totals(of_tier(1)) == TIER_1
    assert totals(of_tier(2)) == TIER_2
    answered = Counter()
    for record in of_tier(2).values():
        answered.update(dict(record.attributed))
    assert dict(sorted(answered.items())) == ANSWERED
    # The design sizes tier 1 at "about 600 sequences" and tier 2 at six to ten thousand: tier 1 is a little
    # under that (it is over its time as it is: see COST), and tier 2 a fifth over. The four scenarios that
    # complete the pair matrix are 1,857 sequences: most of what tier 2 has above ten thousand.
    assert 450 <= TIER_1[1] <= 650 and 6_000 <= TIER_2[1] <= 13_000
    completing = [record.sequences for name, record in of_tier(2).items() if name.startswith('every-class')]
    assert len(completing) == 4 and sum(completing) == 1857


# ---------------------------------------------------------------------------
# The pair matrix
# ---------------------------------------------------------------------------

CALLER = list(CLASSES)
BROKER = [cls for cls, (party, _what) in EVENT_CLASSES.items() if party == 'broker']
# The pairs that cannot run back to back, and why. Each is held to never having run.
CANNOT = {
    ('cancel', 'retry'): 'a retry is the request before, under its intent: a cancel has no intent to ask again '
                         'under, and straight after one the symbol does not apply',
}


def pairs_that_ran(records: dict) -> set:
    return {tuple(pair.split('>')) for record in records.values() for pair in record.pairs}


def test_the_pair_matrix_is_complete_over_tier_2():
    """Every ordered pair of symbol classes (caller then caller, caller then broker, broker then
    caller) ran back to back in at least one sequence of tier 2, but the pairs that cannot. The
    missing ones are listed."""
    assert (len(CALLER), len(BROKER)) == (18, 12)
    assert BROKER == ['ack', 'fill', 'partial', 'cancelled', 'cancel-refused', 'reject', 'reject-next',
                      'blank-status', 'positions', 'fill-during-cancel', 'drop', 'while-disconnected']
    required = ({(first, then) for first in CALLER for then in CALLER}
                | {(first, then) for first in CALLER for then in BROKER}
                | {(first, then) for first in BROKER for then in CALLER})
    ran = pairs_that_ran(of_tier(2))
    assert len(required) == 18 * 18 + 2 * 18 * 12 == 756 and set(CANNOT) < required
    missing = sorted(required - ran - set(CANNOT))
    assert missing == [], f'{len(missing)} pairs of symbol classes never ran back to back in tier 2: {missing}'
    assert sorted(set(CANNOT) & ran) == [], 'a pair that is listed as one that cannot run, ran'
    # Every class of symbol there is, of either table, is a step of some scenario of tier 2.
    classes = {named(symbol).cls for scenario in catalogue.scenarios(2) for symbol in scenario.alphabet}
    assert classes == set(CLASSES) | set(EVENT_CLASSES)
    # What the families explore by themselves, without the four scenarios that put one request of every class
    # beside every other: about a quarter of the matrix. The rest is what those four are for.
    alone = pairs_that_ran({name: record for name, record in of_tier(2).items()
                            if not name.startswith('every-class')})
    assert 150 < len(required & alone) < 300 and len(required & ran) == 755


def test_a_pair_that_is_listed_as_one_that_cannot_run_cannot():
    """Not "never ran": cannot. Straight after a cancel of either kind there is no request to make
    again (a retry repeats the request BEFORE it under its intent, and a cancel has none), so
    the symbol does not apply; one step later, after any request that has an intent, it does."""
    assert list(CANNOT) == [('cancel', 'retry')]
    assert [symbol.name for symbol in SYMBOLS.values() if symbol.cls == 'retry'] == ['retry']
    cancels = [symbol.name for symbol in SYMBOLS.values() if symbol.cls == 'cancel']
    assert cancels == ['cancel.oldest', 'cancel.newest', 'cancel-all']
    for cancel in cancels:
        with Scene(ENVIRONMENTS['nominal'], STARTS['long-100']) as scene:
            assert named('simple.sell-40-lmt').run(scene) is not None and named('retry').applies(scene)
            assert named(cancel).run(scene) is not None
            assert not named('retry').applies(scene) and named('retry').run(scene) is None, cancel
            assert named('simple.sell-40-lmt').run(scene) is not None and named('retry').applies(scene)


def test_one_request_of_every_class_is_what_the_matrix_is_completed_with():
    assert [named(symbol).cls for symbol in catalogue.EVERY_CLASS] == CALLER
    completing = [scenario for scenario in catalogue.scenarios(2) if scenario.family.name.startswith('every-class')]
    assert [(scenario.disposition.name, scenario.depth, scenario.tier) for scenario in completing] == [
        ('prompt', 2, 2), ('ack-held', 2, 2), ('cancel-held', 2, 2), ('position-held', 2, 2)]
    assert all(scenario.family.alphabet == catalogue.EVERY_CLASS and scenario.family.given for scenario in completing)
    events = sorted(named(symbol).cls for scenario in completing for symbol in scenario.plus)
    assert events == sorted(BROKER)                             # each class of broker event, in exactly one of them


# ---------------------------------------------------------------------------
# DETERMINISM, shown and not assumed
# ---------------------------------------------------------------------------

def a_scenario(alphabet, *, given=(), depth=2, where='nominal', start='long-100', broker=PROMPT, quiet='',
               name='a-scenario-of-this-test') -> Scenario:
    """A scenario that is in no table: for the tests of the explorer itself."""
    for symbol in tuple(alphabet) + tuple(given):
        named(symbol)
    return Scenario(Family(name, 'made by a test', tuple(alphabet), tuple(given), quiet), catalogue.WORLDS[where],
                    STARTS[start], broker, depth, 1)


# Small enough to explore several times over: one exit, and three symbols that need one before them.
SMALL = a_scenario(['simple.sell-40-mkt', 'cancel.oldest', 'fill', 'retry'])
# What is explored again in two more processes: one scenario in the default suite (a world that refuses new
# exposure, a given, a cancel, a fill, a finding that answers), and in tier 2 two more of some size (a broker that
# holds its acknowledgements back, with rejections; a drop, the reconnect and a restart of the process).
IN_ANOTHER_PROCESS = ['beside-an-exit/no-gate/long-100/prompt/d1'] + [
    'slow-broker/nominal/long-100/ack-held/d2', 'link-and-process/nominal/long-100/prompt/d2'] * (TIER >= 2)


def test_a_scenario_explored_twice_in_one_process_is_the_same_record():
    first, again = explore(SMALL), explore(SMALL)
    assert first.record == again.record and first.played == again.played
    assert (first.record.sequences, first.record.steps, first.record.dead) == (5, 9, 3) and first.record.digest
    # ... and on production's own event table it is the same record again.
    assert explore(SMALL, 'duckdb').record == first.record


def test_two_more_processes_with_other_hash_seeds_explore_the_same_record():
    """Scenarios of tier 1, explored in two child interpreters under two values of
    ``PYTHONHASHSEED`` (and so under two orders of every set, and of every dict keyed by a
    string, that anything iterates): both are the record this process is held to. Something
    that depended on a hash order would show here as two digests. (The whole of this file
    held to one record in two runs under two seeds is the same claim of every scenario.)"""
    environment = {**os.environ, 'PYTHONPATH': os.pathsep.join([str(REPOSITORY / 'tests'), str(REPOSITORY)])}
    children = [subprocess.Popen(
        [sys.executable, '-m', 'execution_model.explore', '--events', EVENTS_TABLE, *IN_ANOTHER_PROCESS],
        cwd=REPOSITORY, env={**environment, 'PYTHONHASHSEED': seed}, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
        text=True) for seed in ('1', '20261211')]
    found = []
    for child in children:
        out, err = child.communicate(timeout=600)
        assert child.returncode == 0, err[-2000:]
        found.append({name: Record.from_json(each) for name, each in json.loads(out).items()})
    assert found[0] == found[1] == {name: EXPECTED[name] for name in IN_ANOTHER_PROCESS}
    assert all(EXPECTED[name].sequences >= 7 and dict(EXPECTED[name].attributed) for name in IN_ANOTHER_PROCESS)


def test_asking_what_applies_finds_the_dead_prefixes_that_running_into_them_finds():
    """The exploration ASKS every symbol whether it applies, after every sequence, and spends no
    world on a prefix that is dead. Finding them the slow way, by running into each, gives the
    same record: the same sequences, the same dead prefixes, the same digest. Only the worlds
    differ: one for every sequence, against one for every sequence and every dead prefix."""
    asked, ran_into = explore(SMALL), explore(SMALL, ask=False)
    assert asked.record == ran_into.record and [each.names for each in asked.played] == [
        each.names for each in ran_into.played]
    assert (asked.worlds, ran_into.worlds) == (5, 5 + 3 + 0)    # (the three symbols that need an exit before them ...
    assert asked.record.dead == 3                               # ... are dead at the start, and nowhere after it)
    assert [each.following for each in asked.played] == [
        ('simple.sell-40-mkt', 'cancel.oldest', 'fill', 'retry'), None, None, None, None]
    assert all(each.following is None for each in ran_into.played)


# ---------------------------------------------------------------------------
# THE EXPLORER
# ---------------------------------------------------------------------------

def test_sequences_are_shortest_first_in_the_alphabets_order_and_a_dead_prefix_ends_what_extends_it():
    assert list(sequences_of('ab', 2, set())) == [('a',), ('b',), ('a', 'a'), ('a', 'b'), ('b', 'a'), ('b', 'b')]
    assert list(sequences_of('ab', 3, {('b',), ('a', 'a')})) == [
        ('a',), ('a', 'b'), ('a', 'b', 'a'), ('a', 'b', 'b')]
    assert len(list(sequences_of('abc', 3, set()))) == 3 + 9 + 27
    assert list(sequences_of('ba', 1, set())) == [('b',), ('a',)]         # the order it is declared in: not sorted
    # What is added to the dead set while going prunes what has not had its turn yet.
    dead: set = set()
    seen = []
    for sequence in sequences_of('ab', 2, dead):
        seen.append(sequence)
        if sequence == ('a',):
            dead.add(('a',))
    assert seen == [('a',), ('b',), ('b', 'a'), ('b', 'b')]


def test_an_exploration_is_every_sequence_in_which_each_symbol_applies_each_in_a_world_of_its_own():
    found = explore(SMALL)
    assert [each.names for each in found.played] == [
        ('simple.sell-40-mkt',), ('simple.sell-40-mkt', 'simple.sell-40-mkt'), ('simple.sell-40-mkt', 'cancel.oldest'),
        ('simple.sell-40-mkt', 'fill'), ('simple.sell-40-mkt', 'retry')]
    record = found.record
    assert (record.sequences, record.steps, record.orders, record.dead) == (5, 9, 6, 3)
    assert dict(record.performed) == {'simple.sell-40-mkt': 5, 'cancel.oldest': 1, 'fill': 1, 'retry': 1}
    assert record.pairs == ('direct>cancel', 'direct>direct', 'direct>fill', 'direct>retry')
    assert (record.attributed, record.stand, found.over, found.idle()) == ((), (), (), [])
    assert len({each.digest for each in found.played}) == 5     # five worlds, and no two saw the same
    # One world a sequence, and the judgments of each: the world is made so, the caller arrives and asks (twice
    # for each caller action), an event is one, and the second that ends the sequence is one more.
    assert [each.judged for each in found.played] == [1 + 2 + 1, 1 + 4 + 1, 1 + 4 + 1, 1 + 3 + 1, 1 + 4 + 1]
    assert record.judged == sum(each.judged for each in found.played) == 27


def test_what_is_given_is_so_in_every_world_and_is_no_step_of_a_sequence():
    """A family's ``given`` has happened when the exploration begins: here an exit is working, so
    the three symbols that need one apply at the start. It is judged like everything else, its
    orders are on the record, and it is counted in no sequence."""
    after_an_exit = a_scenario(['cancel.oldest', 'fill', 'retry'], given=['simple.sell-40-mkt'], depth=1)
    found = explore(after_an_exit)
    assert [each.names for each in found.played] == [('cancel.oldest',), ('fill',), ('retry',)]
    assert (found.record.steps, found.record.dead, found.record.orders) == (3, 0, 3)     # the given exit, three times
    assert found.record.pairs == ('direct>cancel', 'direct>fill', 'direct>retry')         # ... and what came after it
    steps: list = []
    play(after_an_exit, ['fill'], steps=steps)
    assert [(step.kind, step.name) for step in steps] == [
        ('wait', 'the world is made nominal'), ('wait', 'arrive'), ('call', 'simple.sell-40-mkt'),
        ('event', 'fill'), ('wait', f'{EPILOGUE:g}s later')]
    assert steps[-1].after.position(X.conid) == 60.0
    with pytest.raises(ExploreError, match='fill is given, and does not apply at the start'):
        explore(a_scenario(['simple.sell-40-mkt'], given=['fill']))
    assert World.current is None                                # (the world it failed in was closed)


def test_a_sequence_is_judged_once_more_a_second_after_its_last_symbol():
    """What the last symbol of a sequence set in motion is not left unjudged: with a broker
    that is 0.3 s late with its acknowledgements, the order is unacknowledged when the call
    returns, and acknowledged in the judgment that ends the sequence, one second on."""
    late = a_scenario(['simple.sell-40-mkt'], depth=1, broker=DISPOSITIONS['ack-late'])
    steps: list = []
    played = play(late, ['simple.sell-40-mkt'], steps=steps)
    call, last = steps[-2], steps[-1]
    assert (call.kind, last.kind, last.name) == ('call', 'wait', '1s later') and EPILOGUE == 1.0
    assert last.at - call.at == pytest.approx(EPILOGUE)
    (order,) = call.after.orders
    assert not order.acknowledged and last.after.order(order.order_id).acknowledged
    assert played.judged == len(steps) == 4 and played.stands == ()
    # A broker that HOLDS its acknowledgements delivers nothing in that second: that takes its event.
    steps = []
    play(a_scenario(['simple.sell-40-mkt'], depth=1, broker=ACK_HELD), ['simple.sell-40-mkt'], steps=steps)
    assert not steps[-1].after.orders[0].acknowledged


# A stop is working, and the approve path closes over it: twice, and the second close displaces the first.
JUST_FN_J = a_scenario(['approve.sell-100-mkt'], given=['protect.stp'])


def test_a_finding_answers_for_no_more_than_the_ceiling_a_scenario_has_on_record():
    """The ceilings a scenario is explored with are its recorded counts. One verdict more than
    was recorded is not answered for: it stands, in the sequence it is in, and is counted as
    over the ceiling. With no ceiling at all a finding answers for nothing."""
    generous = explore(JUST_FN_J)
    assert [each.names for each in generous.played] == [('approve.sell-100-mkt',), ('approve.sell-100-mkt',) * 2]
    assert generous.record.attributed == (('FN-J', 3),) and generous.record.stand == ()
    assert generous.answers() == {('FN-J', 'I5f/undisclosed'): 3}           # one close, and then two
    held = explore(JUST_FN_J, ceilings={'FN-J': 3})
    assert held.record == generous.record and held.over == ()
    short = explore(JUST_FN_J, ceilings={'FN-J': 2})
    assert short.record.attributed == (('FN-J', 2),) and short.record.stand == (('I5f/undisclosed', 1),)
    assert short.over == (('FN-J', 1),) and short.record.digest != generous.record.digest
    (last,) = [each for each in short.played if each.stands]
    assert last.names == ('approve.sell-100-mkt', 'approve.sell-100-mkt') and 'I5f' in last.told
    assert 'approve.sell-100-mkt > approve.sell-100-mkt: I5f/undisclosed' in short.standing()
    none = explore(JUST_FN_J, ceilings={})
    assert none.record.attributed == () and none.record.stand == (('I5f/undisclosed', 3),)
    assert none.over == (('FN-J', 3),)
    # ... and judged with no findings at all, the same three verdicts stand and nothing is over anything.
    bare = explore(JUST_FN_J, pinned=())
    assert bare.record.stand == (('I5f/undisclosed', 3),) and bare.over == () and bare.record.attributed == ()


def test_a_verdict_two_findings_answer_for_is_refused_and_says_in_which_sequence():
    """ALONE, held by the exploration itself: every verdict of every sequence is put to every
    finding, and one that two findings answer for is no verdict anybody answers for. It is
    raised, with the scenario and the sequence."""
    greedy = findings.Finding('FN-X', 'anything undisclosed', ('nowhere.py:1',), (
        findings.Shape('I5f', 'undisclosed', lambda verdict, step, record: True, 'any undisclosed cancel'),))
    with pytest.raises(findings.Ambiguous, match=r"a-scenario-of-this-test/nominal/long-100/prompt/d2: "
                                                 r"approve.sell-100-mkt: .*has the shape of \['FN-J', 'FN-X'\]"):
        explore(JUST_FN_J, pinned=explored.PINNED + (greedy,))
    assert World.current is None


def test_a_symbol_that_says_it_applies_and_does_not_run_is_a_fault_of_the_harness(monkeypatch):
    """What is asked and what is run cannot disagree for a symbol of the catalogue (``applies`` is
    the question ``run`` puts first). The exploration does not take that on trust: a symbol
    that said yes and then did nothing is raised, and no sequence is made of it."""
    liar = catalogue.Symbol('says-yes', 'broker', 'fill', 1, lambda scene: None, applies=lambda scene: True)
    monkeypatch.setitem(EVENTS, 'says-yes', liar)
    with pytest.raises(ExploreError, match='says-yes was to apply after the start, and did not run'):
        explore(a_scenario(['says-yes'], depth=1))
    with pytest.raises(ExploreError, match='a-scenario-of-this-test/nominal/long-100/prompt/d2: says-yes was to '
                                           'apply after the start, and did not run'):
        explore(a_scenario(['simple.sell-40-mkt', 'says-yes']))
    # Found the slow way, the same symbol is simply dead everywhere; and one sequence asked for by name says so.
    assert explore(a_scenario(['simple.sell-40-mkt', 'says-yes']), ask=False).record.dead == 2
    with pytest.raises(ExploreError, match='says-yes does not apply after simple.sell-40-mkt'):
        play(a_scenario(['simple.sell-40-mkt', 'says-yes']), ['simple.sell-40-mkt', 'says-yes'])
    assert World.current is None


def test_a_record_is_what_the_file_holds_and_comes_back_from_it_as_it_went_in():
    record = explore(SMALL).record
    assert Record.from_json(json.loads(json.dumps(record.as_json()))) == record
    assert sorted(record.as_json()) == ['attributed', 'dead', 'digest', 'judged', 'orders', 'pairs', 'performed',
                                        'sequences', 'stand', 'steps']
    held = json.loads(RECORD.read_text())
    assert sorted(held) == ['about', 'scenarios'] and 'reviewed act' in held['about']
    assert all(sorted(each) == sorted(record.as_json()) for each in held['scenarios'].values())
    assert list(held['scenarios']) == sorted(held['scenarios'])             # in one order, whoever takes it


# ---------------------------------------------------------------------------
# THE EVENTS of the catalogue: the broker's, time, the process
# ---------------------------------------------------------------------------

def scene_of(where='nominal', start='long-100', broker=PROMPT) -> Scene:
    return Scene(catalogue.WORLDS[where], STARTS[start], disposition=broker)


def applying(scene) -> set:
    return {name for name, symbol in EVENTS.items() if symbol.applies(scene)}


def do(scene, name):
    """Run a symbol that has to apply: its judged step."""
    assert named(name).applies(scene), f'{name} does not apply'
    step = named(name).run(scene)
    assert step is not None, f'{name} said it applies and did not run'
    return step


def live(scene) -> list:
    return scene.world.gateway.live_orders()


ALWAYS = {'reject-next-201', 'reject-next-321', 'fill-during-cancel', 'drop', 'settle', 'long-wait', 'restart',
          'gateway-restart'}


def test_the_events_of_the_catalogue_by_class_and_party():
    assert list(EVENTS) == [
        'ack', 'fill', 'partial', 'cancelled', 'cancel-refused', 'reject-201', 'reject-321', 'reject-10052',
        'reject-next-201', 'reject-next-321', 'blank-status', 'positions', 'fill-during-cancel', 'drop',
        'offline.fill', 'offline.cancelled', 'settle', 'long-wait', 'restart', 'gateway-restart']
    assert {symbol.cls for symbol in EVENTS.values()} == set(EVENT_CLASSES)
    assert all(symbol.party == EVENT_CLASSES[symbol.cls][0] and symbol.what and symbol.applies is not None
               for symbol in EVENTS.values())
    assert Counter(symbol.party for symbol in EVENTS.values()) == {'broker': 16, 'time': 4}
    # One table of caller actions and one of everything else: a name is in one of them, and ``named`` finds it.
    assert not set(EVENTS) & set(SYMBOLS) and not set(EVENTS) & set(catalogue.SET_ASIDE)
    assert named('fill') is EVENTS['fill'] and named('retry') is SYMBOLS['retry']
    with pytest.raises(KeyError, match="no symbol is called 'no-such-symbol'"):
        named('no-such-symbol')
    with pytest.raises(ValueError, match="two symbols are called 'fill'"):
        catalogue._event('fill', 'fill', lambda scene: None, lambda scene: True)
    with pytest.raises(ValueError, match="two symbols are called 'retry'"):
        catalogue._event('retry', 'fill', lambda scene: None, lambda scene: True)
    with pytest.raises(ValueError, match='is not a class of event'):
        catalogue._event('an-event-of-no-class', 'no-such-class', lambda scene: None, lambda scene: True)
    assert 'an-event-of-no-class' not in EVENTS
    # Every caller action can be asked whether it applies, too, and the answer is the one its run gives.
    assert all(symbol.applies is not None for symbol in SYMBOLS.values())


def test_an_event_that_does_not_apply_does_nothing_and_is_not_a_step():
    """At a start nothing is working: no order to acknowledge, fill, reject or ask back, and no
    position report held back. What applies is what needs no order. Running the others
    returns None, and nothing is judged for it."""
    with scene_of() as scene:
        assert applying(scene) == ALWAYS
        judged = len(scene.judge.steps)
        for name in sorted(set(EVENTS) - ALWAYS):
            assert named(name).run(scene) is None, name
        assert len(scene.judge.steps) == judged and scene.world.gateway.cancels == []
        # A caller action is asked the same way: at a start there is no order to cancel and no request to repeat.
        assert [name for name in ('cancel.oldest', 'retry', 'cancel-all', 'protect.stp')
                if named(name).applies(scene)] == ['cancel-all', 'protect.stp']
        assert len(scene.judge.steps) == judged                 # asking ran nothing


def test_a_fill_a_partial_fill_and_a_status_with_no_quantities():
    with scene_of() as scene:
        do(scene, 'simple.sell-100-lmt')
        (order,) = live(scene)
        assert {'fill', 'partial', 'blank-status', 'offline.fill', 'offline.cancelled'} <= applying(scene)
        partial = do(scene, 'partial')
        assert (partial.kind, partial.name) == ('event', 'partial')
        assert (scene.position(), order.filled, catalogue.PART) == (60.0, 40, 40)
        blank = do(scene, 'blank-status')
        assert blank.verdicts == () and order.live and scene.position() == 60.0
        do(scene, 'fill')
        assert scene.position() == 0.0 and order.done and live(scene) == []
        assert not {'fill', 'partial', 'blank-status'} & applying(scene)
        # An order of 40 can fill, and cannot fill IN PART: a part is 40, and more than that has to be left.
        do(scene, 'simple.buy-40-mkt.y')
        assert 'fill' in applying(scene) and 'partial' not in applying(scene)
        assert scene.judge.verdicts == []


def test_an_event_applies_to_the_oldest_order_it_applies_to():
    with scene_of() as scene:
        do(scene, 'approve.buy-40-lmt.y')
        do(scene, 'simple.sell-100-lmt')
        first, second = live(scene)
        do(scene, 'partial')                    # the first is 40: the oldest that can fill IN PART is the second
        assert (first.filled, second.filled) == (0, 40)
        do(scene, 'fill')                                       # ... and the oldest that can fill at all is the first
        assert first.done and (second.filled, second.live) == (40, True)
        assert scene.judge.verdicts == []


def test_an_acknowledgement_and_a_rejection_of_an_order_the_broker_has_not_acknowledged():
    with scene_of(broker=ACK_HELD) as scene:
        do(scene, 'simple.sell-40-mkt')
        do(scene, 'simple.buy-40-mkt.y')
        first, second = live(scene)
        assert not first.acknowledged and {'ack', 'reject-201', 'reject-321', 'reject-10052'} <= applying(scene)
        do(scene, 'ack')
        assert first.acknowledged and not second.acknowledged
        rejected = do(scene, 'reject-321')                      # the oldest that is not acknowledged: the second
        assert second.done and first.live and rejected.kind == 'event'
        assert not {'ack', 'reject-201'} & applying(scene)      # every order that is left has been acknowledged
        assert not rejected.after.order(scene.judge.name_of(second)).cancel_requested
    with scene_of() as scene:                   # a prompt broker has acknowledged before the call returns
        do(scene, 'simple.sell-40-mkt')
        assert not {'ack', 'reject-201', 'reject-321', 'reject-10052'} & applying(scene)


def test_a_rejection_inside_the_call():
    with scene_of() as scene:
        do(scene, 'reject-next-201')
        placed = do(scene, 'simple.sell-40-mkt')
        (order,) = scene.world.gateway.book
        assert order.done and not placed.after.order(scene.judge.name_of(order)).cancel_requested
        assert len(placed.received) == 1 and live(scene) == []
        again = do(scene, 'simple.sell-40-mkt')                 # it was armed for one order, and that one has been
        assert again.report.ok and len(live(scene)) == 1


def test_a_cancel_the_broker_confirms_and_one_it_refuses():
    with scene_of(broker=CANCEL_HELD) as scene:
        do(scene, 'simple.sell-40-lmt')
        (order,) = live(scene)
        assert not {'cancelled', 'cancel-refused'} & applying(scene)        # nobody has asked for it back
        do(scene, 'cancel.oldest')
        assert order.live and order.cancel_requested and {'cancelled', 'cancel-refused'} <= applying(scene)
        refused = do(scene, 'cancel-refused')
        assert order.live and not order.cancel_requested
        # (What the specification is shown is that a cancel REACHED the order, which stays so.)
        assert refused.after.order(scene.judge.name_of(order)).cancel_requested
        assert not {'cancelled', 'cancel-refused'} & applying(scene)        # the request is over: the order works on
        do(scene, 'cancel.oldest')
        do(scene, 'cancelled')
        assert order.done and live(scene) == [] and scene.position() == 100.0
        assert scene.judge.verdicts == []


def test_a_fill_that_races_the_cancel():
    """Armed, the next order that is asked back fills 0.2 s after the request arrives. A broker
    that takes 0.3 s over a cancel loses that race: the order has filled when the second that
    follows is over. A prompt broker has cancelled it before the fill could come."""
    with scene_of(broker=CANCEL_LATE) as scene:
        do(scene, 'simple.sell-40-lmt')
        (order,) = live(scene)
        do(scene, 'fill-during-cancel')
        do(scene, 'cancel.oldest')
        assert order.live and scene.position() == 100.0
        do(scene, 'settle')
        assert order.filled == 40 and scene.position() == 60.0
    with scene_of() as scene:
        do(scene, 'simple.sell-40-lmt')
        (order,) = live(scene)
        do(scene, 'fill-during-cancel')
        do(scene, 'cancel.oldest')
        do(scene, 'settle')
        assert order.done and order.filled == 0 and scene.position() == 100.0


def test_a_position_report_that_was_held_back():
    with scene_of(broker=POSITION_HELD) as scene:
        gateway = scene.world.gateway
        do(scene, 'simple.sell-40-mkt')
        assert 'positions' not in applying(scene)               # nothing has traded: nothing is held back
        filled = do(scene, 'fill')
        assert (filled.after.truth[X.conid], filled.after.told[X.conid], filled.after.reported[X.conid]) == (
            60.0, 60.0, 100.0)
        assert 'positions' in applying(scene) and gateway.booked(X.conid) == 100
        reported = do(scene, 'positions')
        assert reported.after.reported[X.conid] == 60.0 and 'positions' not in applying(scene)
    with scene_of() as scene:                                   # a prompt broker holds nothing back
        do(scene, 'simple.sell-40-mkt')
        do(scene, 'fill')
        assert 'positions' not in applying(scene)


def test_time_passes_and_the_link_goes_and_comes_back_by_itself():
    with scene_of() as scene:
        world = scene.world
        began = world.loop.elapsed()
        assert do(scene, 'settle').kind == 'wait' and world.loop.elapsed() - began == pytest.approx(1.0)
        assert do(scene, 'long-wait').name == 'long-wait' and world.loop.elapsed() - began == pytest.approx(61.0)
        dropped = do(scene, 'drop')
        assert not dropped.after.session_up and 'drop' not in applying(scene)
        assert not {'ack', 'blank-status', 'offline.fill', 'offline.cancelled'} & applying(scene)
        do(scene, 'settle')                     # production's first attempt is two seconds after the drop
        assert not world.gateway.session_up
        back = do(scene, 'long-wait')
        assert back.after.session_up and 'drop' in applying(scene)
        assert scene.judge.verdicts == []


def test_a_broker_event_while_nobody_is_connected_and_the_process_that_comes_back():
    """One symbol for a whole outage: the socket dies, something happens at the broker, and ten
    seconds pass, in which the process's own reconnect loop gets through. Three judgments."""
    with scene_of() as scene:
        do(scene, 'simple.sell-40-lmt')
        do(scene, 'simple.sell-40-mkt')
        first, second = live(scene)
        judged = len(scene.judge.steps)
        back = do(scene, 'offline.fill')
        assert [(step.kind, step.name) for step in scene.judge.steps[judged:]] == [
            ('event', 'offline.fill: the socket dies'), ('event', 'offline.fill: fill'),
            ('wait', f'offline.fill: {catalogue.RECONNECTED:g}s pass')]
        assert not scene.judge.steps[judged].after.session_up and back.after.session_up
        assert first.done and first.filled == 40 and back.after.reported[X.conid] == 60.0
        do(scene, 'offline.cancelled')                          # the broker ends the other of its own accord
        assert second.done and second.filled == 0 and live(scene) == [] and scene.world.gateway.session_up
        assert not scene.judge.steps[-1].after.order(scene.judge.name_of(second)).cancel_requested
        assert scene.judge.verdicts == []


def test_a_restart_of_the_process_and_what_an_environment_made_so_on_it():
    """A restart is production's ``shutdown()`` and a new process on the same files. What an
    environment made so at the broker or in a file is still so; what it made so ON THE PROCESS
    (there is no risk gate) is made so again, or the world would no longer be the one stated."""
    with scene_of('no-gate') as scene:
        world = scene.world
        before = world.trader
        assert before.risk_gate is None and catalogue.OF_THE_PROCESS == (catalogue._no_gate,)
        restarted = do(scene, 'restart')
        assert restarted.kind == 'restart' and world.processes == 2 and world.trader is not before
        assert world.trader.risk_gate is None
        refused = do(scene, 'simple.buy-100-mkt')
        assert not refused.report.ok and refused.received == () and scene.judge.verdicts == []
    with scene_of() as scene:
        do(scene, 'restart')
        assert scene.world.trader.risk_gate is not None         # where there is one, a restart leaves it alone
    # Every other realisation of an environment is at the broker, in a file or in what the world was built with.
    on_the_process = {environment.name for environment in ENVIRONMENTS.values()
                      if any(realise in catalogue.OF_THE_PROCESS for realise in environment.realise)}
    assert on_the_process == {name for name in ENVIRONMENTS if 'no-gate' in name.split('+')}


def test_a_restart_of_the_gateway():
    with scene_of() as scene:
        gateway = scene.world.gateway
        do(scene, 'simple.sell-40-lmt')
        sessions = len(gateway.sessions)
        restarted = do(scene, 'gateway-restart')
        assert restarted.kind == 'event' and not restarted.after.session_up and gateway.listening
        assert gateway.exercised['ids.restart-reissues'] == 1 and gateway.next_valid_id == 1
        do(scene, 'long-wait')
        assert gateway.session_up and len(gateway.sessions) > sessions
        again = do(scene, 'simple.sell-40-lmt')
        assert again.report.ok and len(live(scene)) == 2 and scene.judge.verdicts == []


def test_what_the_catalogue_explores_is_declared_once_and_refuses_what_is_not():
    """A family is an alphabet and what is given; a scenario is where it is explored. Each is
    declared once, of symbols somebody declared, and a name is an identity."""
    with pytest.raises(ValueError, match="two families are called 'out-of-a-long'"):
        catalogue._family('out-of-a-long', '', ['fill'])
    with pytest.raises(KeyError, match="no symbol is called 'no-such-symbol'"):
        catalogue._family('a-family-of-nothing', '', ['no-such-symbol'])
    with pytest.raises(KeyError, match="no symbol is called 'no-such-symbol'"):
        catalogue._family('a-family-given-nothing', '', ['fill'], given=['no-such-symbol'])
    with pytest.raises(ValueError, match='one or more symbols, each named once'):
        catalogue._family('a-family-that-stutters', '', ['fill', 'fill'])
    with pytest.raises(ValueError, match='one or more symbols, each named once'):
        catalogue._family('a-family-of-no-symbol', '', [])
    with pytest.raises(ValueError, match='two scenarios are called'):
        catalogue._explore('out-of-a-long', start='long-100', depth=2, of_tier=1)
    with pytest.raises(ValueError, match='a symbol is named twice in its alphabet'):
        catalogue._explore('out-of-a-long', start='long-100', depth=4, of_tier=2, plus=['fill'])
    with pytest.raises(ValueError, match='tier 1 or in tier 2 and at least one symbol deep'):
        catalogue._explore('out-of-a-long', start='long-100', depth=0, of_tier=2)
    with pytest.raises(ValueError, match='tier 1 or in tier 2 and at least one symbol deep'):
        catalogue._explore('out-of-a-long', start='long-100', depth=4, of_tier=3)
    with pytest.raises(KeyError):
        catalogue._explore('out-of-a-long', where='no-such-world', start='long-100', depth=4, of_tier=2)
    assert not {name for name in FAMILIES if name.startswith('a-family')}
    assert not [name for name in SCENARIOS if '/d4' in name or '/d0' in name]
    # A scenario is named by everything that makes it one, and so is known by its name alone.
    assert all(name == scenario.name for name, scenario in SCENARIOS.items())
    assert SCENARIOS['boot-interleavings/nominal/long-100/prompt/zmq-2s/d2'].zmq_start == 2.0
    slow = SCENARIOS['slow-broker/nominal/long-100/ack-held/d2']
    assert slow.alphabet == FAMILIES['slow-broker'].alphabet + ('ack', 'reject-201') == slow.family.alphabet + slow.plus
    # The two worlds that only a family is explored in are no environments of the single-step product.
    assert set(catalogue.WORLDS) - set(ENVIRONMENTS) == {'turnover-cap', 'concentration-cap'}
    assert catalogue.WORLDS['turnover-cap'].states == () and not catalogue.WORLDS['turnover-cap'].refuses
    assert dict(catalogue.WORLDS['concentration-cap'].states) == {'concentration_cap': catalogue.CONCENTRATION_CAP}


@pytest.mark.parametrize('name', ['turnover-cap', 'concentration-cap'])
def test_the_two_worlds_of_a_family_are_realised_as_they_say(name):
    """Real inputs, as for every environment: the cap is the real risk gate's own limit, loaded
    by production from the world's trader.yaml. Under the concentration cap an open one side
    of it is placed and one the other side is refused (the acceptance of a refusing world),
    and an exit goes out; under the turnover cap nothing is refused that the day's value allows."""
    with scene_of(name, start='flat') as scene:
        limits = scene.world.trader.risk_gate.limits
        if name == 'turnover-cap':
            assert limits.max_daily_open_notional == catalogue.TURNOVER_CAP == 5000.0 and scene.env.nominal
        else:
            assert limits.max_position_size_pct * 1_000_000.0 == pytest.approx(catalogue.CONCENTRATION_CAP)
            assert scene.env.concentration_cap == 1200.0 and not scene.env.nominal
            over = do(scene, catalogue.WORLDS[name].refuses)
            assert S.refusals(scene.env, over.action, 150.0) and not over.report.ok
            assert [wire for wire in over.received if not wire.what_if] == []
        inside = do(scene, 'approve.buy-100-lmt')
        assert not S.refusals(scene.env, inside.action, 100.0) and inside.report.ok
        do(scene, 'fill')
        out = do(scene, 'simple.sell-100-mkt')
        assert out.report.ok and [wire.quantity for wire in out.received if not wire.what_if] == ['100.0']
        assert scene.judge.verdicts == []


# ---------------------------------------------------------------------------
# WHAT THE EXPLORATION FOUND (``explored.py``)
#
# Every verdict of every sequence is put to every finding. On the unmodified code none is
# answered for by two; the ones the findings' own register (``findings.PINNED``) answers for
# by NONE are below, each as the shortest sequence of the exploration that shows it. They
# are further shapes of five pinned findings (the same mechanism through another rule, or in
# a book the pinned sequence does not have) and five findings the register has no predicate
# for. Each is held three ways:
#
#   its positive     the sequence, through the real stack: the findings' own register leaves
#                    exactly these verdicts standing, TO THE NUMBER; the finding named
#                    answers for each of them, by a shape that is not one of its own
#                    register's, and no other finding does; and with the exploration's
#                    register the sequence is clean
#   its near-misses  the same record with one structured thing different (a number the rule
#                    computed, the answer, the book, the world): nobody answers for it, or
#                    the neighbour it then belongs to does
#   a strict xfail   "the findings' own register leaves nothing standing in this sequence":
#                    it fails while the code is as it is, and passes, which fails the
#                    suite, when the finding is fixed. The entry here and the shape in
#                    ``explored.py`` go in that change, and the record is taken again.
# ---------------------------------------------------------------------------

BASE = {finding.id: finding for finding in findings.PINNED}
INSTRUMENT = {X.conid: X.symbol, Y.conid: Y.symbol}


def stated(verdict, step) -> str:
    """A verdict in one line, as it is pinned: its rule and clause, the instrument, every number
    the rule computed that is not zero, how many orders it names, and (of a caller action)
    what the caller was told in structured fields."""
    parts = [f'{verdict.rule}/{verdict.clause}'] + ([INSTRUMENT[verdict.conid]] if verdict.conid else [])
    parts += [f'{name}={value:g}' for name, value in sorted(verdict.numbers.items()) if value]
    if verdict.orders:
        parts.append(f'orders={len(verdict.orders)}')
    if step.report is not None:
        parts += ['|', 'ok' if step.report.ok else 'failed'] + ['not-submitted'] * step.report.not_submitted
        parts.append(step.report.status or 'no-row')
    return ' '.join(parts)


def who_answers(verdict, step, record, pinned=explored.PINNED) -> list:
    """The ids of the findings whose predicate holds of a verdict."""
    return [finding.id for finding in pinned if finding.answers_for(verdict, step, record)]


def further_shapes(identity: str) -> tuple:
    """The shapes a finding has in the exploration's register and not in the findings' own."""
    (finding,) = [each for each in explored.PINNED if each.id == identity]
    return finding.shapes[len(BASE[identity].shapes) if identity in BASE else 0:]


@dataclasses.dataclass(frozen=True)
class Shown:
    finding: str                    # the id it is on record under
    harm: str                       # what it is, in one sentence
    scenario: str                   # where the exploration shows it first ...
    names: tuple                    # ... and the shortest sequence that does
    pins: tuple                     # every verdict the findings' own register leaves standing in it, one line each
    near: tuple = ()                # ((what is different, how the record is altered, who then answers), ...)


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


def _env(**changes):
    return _step(lambda step: dataclasses.replace(step, env=dataclasses.replace(step.env, **changes)))


def _before(**changes):
    return _step(lambda step: dataclasses.replace(step, before=dataclasses.replace(step.before, **changes)))


def _evidence(**changes):
    return _step(lambda step: dataclasses.replace(step, evidence=dataclasses.replace(step.evidence, **changes)))


def _orders(which: str, **changes):
    """... that changes every order of the book the step began with, or was judged on."""
    def change(step):
        view = getattr(step, which)
        orders = tuple(dataclasses.replace(order, **changes) for order in view.orders)
        return dataclasses.replace(step, **{which: dataclasses.replace(view, orders=orders)})
    return _step(change)


def _position(which: str, value: float):
    """... that changes what the client had been told, or reported, of X when the step began."""
    return _step(lambda step: dataclasses.replace(step, before=dataclasses.replace(
        step.before, **{which: {**getattr(step.before, which), X.conid: value}})))


def _sender(change):
    """... that changes the caller action that SENT the newest order the verdict names."""
    def alter(verdict, step, record):
        order = [order for order in step.after.orders if order.order_id in verdict.orders][-1]
        call = findings.sender(order, record)
        altered = change(call)
        swapped = [altered if each is call else each for each in record]
        return verdict, (altered if step is call else step), swapped
    return alter


SHOWN: dict = {}


def _shown(key: str, finding: str, harm: str, scenario: str, names: str, pins, near=()) -> None:
    assert key not in SHOWN and scenario in SCENARIOS, key
    SHOWN[key] = Shown(finding, harm, scenario, tuple(names.split()), tuple(pins), tuple(near))


def _entries_filled(step):
    """Every order of the book the step began with that is attached to nothing has filled."""
    orders = tuple(order if order.parent_id else dataclasses.replace(order, filled=order.qty)
                   for order in step.before.orders)
    return dataclasses.replace(step, before=dataclasses.replace(step.before, orders=orders))


def _a_leg_went_out(step):
    """One of the orders the call sent is attached to an entry."""
    first = next(wire for wire in step.received if not wire.what_if)
    return dataclasses.replace(step, received=step.received + (dataclasses.replace(first, parent_id=first.order_id),))


def _closing(call):
    """The caller of an entry found a position that the entry only closes."""
    position = -call.action.qty if call.action.side == 'BUY' else call.action.qty
    return dataclasses.replace(call, before=dataclasses.replace(
        call.before, truth={**call.before.truth, call.action.conid: position}))


# -- further shapes of the pinned findings -----------------------------------------------------------

_shown('FN-A: beside a working exit, the room is taken from the reported position', 'FN-A',
       'between a fill and the position report that reflects it, an exit that fits beside a working exit only on '
       'the REPORTED position goes out in full: more can sell than is held',
       'lag/nominal/long-100/position-held/d3', 'approve.sell-100-mkt partial simple.sell-40-mkt',
       [('I2/now SIMX cover=60 cover_now=60 executable=100 owed=40 own=60 position=60 position_now=60 reducing=40 '
         'working=60 orders=2 | ok SUBMITTED', 'FN-A'),
        ('I2/now SIMX cover_now=60 executable=100 position_now=60 orders=2', 'FN-A')],
       [('the position report had caught up when the exit was asked', 0, _position('reported', 60.0), []),
        ('as it was reported, too, the position had no room for the exit beside what was working', 0,
         _position('reported', 80.0), []),
        ('more stands outside the envelope than that exit can trade', 0, _numbers(executable=500.0), []),
        ('a second later, and the report had caught up when the exit was asked', 1,
         _sender(lambda call: dataclasses.replace(call, before=dataclasses.replace(
             call.before, reported={**call.before.reported, X.conid: 60.0}))), [])])
_shown('FN-A: an entry that only reduces the reported position goes out with no legs', 'FN-A',
       'between a fill and the position report that reflects it, an entry asked with a stop that crosses the TRUE '
       'position is sent as a plain exit: the shares of it that open have no stop',
       'every-class.fill-unreported/nominal/long-100/position-held/d2', 'approve.flip-lmt.stop',
       [('I10/legs SIMX cover=60 grant=30 opened=30 opening=30 owed=60 own=40 position=60 reducing=60 working=40 '
         '| ok SUBMITTED', 'FN-A')],
       [('the position report had caught up', 0, _position('reported', 60.0), []),
        ('the entry was asked with no legs', 0, _action(legs=()), []),
        ('an attached order did go out', 0, _step(_a_leg_went_out), []),
        ('only part of the entry went out', 0, _action(qty=120.0), [])])
_shown('FN-B: the half of a flip that opens is lost with the half that was deferred', 'FN-B',
       'an order the broker has not acknowledged is counted twice, a flip\'s reduction is deferred behind it, and '
       'the authorised opening half is not placed either',
       'out-of-a-long/nominal/long-100/ack-held/d2', 'approve.sell-150-lmt approve.sell-150-lmt',
       [('I12/unplaced SIMX asked=150 cover=100 grant=50 opening=50 owed=100 own=150 position=100 reducing=100 '
         'unacknowledged=150 working=150 | failed not-submitted RETRYABLE', 'FN-B')],
       [('the refusal is for good, and not a deferral', 0, _report(status='REJECTED'), []),
        ('the half that reduces went out', 0, _numbers(sent=100.0, placed=100.0), []),
        ('counted twice, the unacknowledged shares still leave room', 0,
         _numbers(unacknowledged=40.0, working=40.0, own=40.0), []),
        ('the request does not cross the position', 0, _numbers(opening=0.0), []),
        ('an attached order that HAS been acknowledged waits for its entry beside them', 0,
         _numbers(working=250.0), [])])
_shown('FN-B: an exit is deferred behind waiting legs the broker has not acknowledged', 'FN-B',
       'the attached orders of an entry that has not filled claim nothing; unacknowledged, they are counted as '
       'working reductions and again as unconfirmed sends, and an exit that fits is deferred behind them',
       'rejections/nominal/long-100/ack-held/d3', 'approve.buy-100-mkt.bracket simple.sell-40-mkt',
       [('I3/unplaced SIMX cover=100 owed=40 position=100 reducing=40 unacknowledged=200 working=200 '
         '| failed RETRYABLE', 'FN-B')],
       [('the waiting legs had been acknowledged', 0, _orders('before', acknowledged=True), []),
        ('the refusal is for good, and not a deferral', 0, _report(status='REJECTED'), []),
        ('part of the exit was placed', 0, _numbers(sent=20.0, placed=20.0), []),
        ('the entry had filled: its legs could trade', 0, _step(_entries_filled), [])])
_shown('FN-B: an exit is deferred behind a cancel it had no need of', 'FN-B',
       'an exit that fits beside an unacknowledged exit asks it back all the same (it is counted twice); where the '
       'broker does not confirm the cancel in time, the exit that needed no room is put off behind it',
       'slow-broker/nominal/long-100/quiet/d3', 'approve.sell-40-lmt simple.sell-40-mkt',
       [('I3/unplaced SIMX cover=100 owed=40 own=40 position=100 reducing=40 unacknowledged=40 working=40 '
         '| failed RETRYABLE', 'FN-B')],
       [('the broker of the world confirms a cancel in time', 0, _env(cancels_confirm=True), []),
        ('the cancel had been confirmed when the call returned', 0, _orders('after', done=True), []),
        ('the refusal is for good, and not a deferral', 0, _report(status='REJECTED'), []),
        ('the exit did not fit beside what was working', 0, _numbers(working=70.0, own=70.0), []),
        ('the call asked no order back', 0, _evidence(cancels=()), [])])
_shown('FN-C: a waiting leg is cancelled by an exit that did have to make room', 'FN-C',
       'an exit that really has to displace the caller\'s working exit cancels the attached stop of an unrelated '
       'entry with it: the stop claimed nothing, and the entry is left to fill without it',
       'attached-legs/nominal/long-100/prompt/d3',
       'approve.sell-100-lmt.trail approve.buy-100-lmt.stop simple.sell-100-mkt',
       [('I8/unneeded SIMX cover=100 owed=100 own=100 position=100 reducing=100 working=200 orders=1 '
         '| ok SUBMITTED', 'FN-C')],
       [('its entry had filled: the order that was cancelled could trade', 0, _step(_entries_filled), []),
        ('with every working order counted the exit still has room', 0, _numbers(cover=1000.0), []),
        ('the order that was cancelled is attached to no entry', 0, _orders('before', parent_id=0), [])])
_shown('FN-C: ... and so is one the broker has not acknowledged', 'FN-C',
       'the same of a waiting stop that the broker has not acknowledged either',
       'every-class.unacknowledged/nominal/long-100/ack-held/d2', 'approve.buy-100-lmt.stop simple.sell-40-mkt',
       [('I8/unneeded SIMX cover=100 owed=40 position=100 reducing=40 unacknowledged=100 working=100 orders=1 '
         '| ok SUBMITTED', 'FN-C')],
       [('with the waiting stop counted the exit still has room', 0, _numbers(working=50.0), [])])
_shown('FN-H: the legs of an entry that opened wake on a position it did not open', 'FN-H',
       'a bracket entry opens from flat; a short fills first; the entry now only covers the short, and as it fills '
       'its legs wake: able to sell 100 from flat that nobody granted',
       'in-from-flat/nominal/flat/prompt/d3', 'approve.sell-100-lmt approve.buy-100-mkt.bracket fill',
       [('I2/entry-fills SIMX executable=100 orders=1', 'FN-H'),
        ('I2/entry-fills SIMX executable=100 orders=1', 'FN-H')],
       [('the entry only closed when it was asked: one that kept its legs is another defect\'s', 0,
         _sender(_closing), []),
        ('the entry was asked with no legs', 0,
         _sender(lambda call: dataclasses.replace(call, action=dataclasses.replace(call.action, legs=()))), []),
        ('more stands outside the envelope than those legs can trade', 0, _numbers(executable=500.0), [])])
_shown('FN-H: the half of a flip that opens goes out, with its stop, behind a reduction that was cut short', 'FN-H',
       'another owner\'s exit holds 60 of the 100: the operator\'s flip of 150 with a stop is cut to 40 that reduce, '
       'and the 50 that "open" go out whole with their stop: 90 against 100 held, and a stop on an order that only '
       'reduces',
       'every-class/nominal/long-100/prompt/d2', 'approve.sell-100-mkt.strategy approve.flip-lmt.stop',
       [('I10/reducing SIMX cover=100 foreign=60 grant=50 opening=50 owed=40 own=40 position=100 reducing=100 '
         'working=100 orders=1 | ok SUBMITTED', 'FN-H')],
       [('no other owner has an order on that side', 0, _numbers(foreign=0.0), []),
        ('the flip was asked with no legs', 0, _action(legs=()), []),
        ('the request does not cross the position', 0, _action(qty=100.0), []),
        ('the half that reduces went out whole', 0, _numbers(owed=100.0), [])])
_shown('FN-J: a flip through the approve path whose opening half is refused', 'FN-J',
       'the approve path keeps no account of what it displaced: a flip cancels the caller\'s working exit for its '
       'reduction, its opening half is refused, and the FAILURE does not name the exit either',
       'out-of-a-long/no-gate/long-100/prompt/d2', 'simple.sell-40-mkt approve.sell-150-lmt',
       [('I5f/undisclosed SIMX cover=100 opening=50 owed=100 own=40 position=100 reducing=100 working=40 orders=1 '
         '| failed PARTIAL', 'FN-J')],
       [('on the direct path', 0, _action(kind='simple'), []),
        ('the answer names an order it cancelled', 0, _report(disclosed=(999,)), []),
        ('the order it asked back is still working: its cancel was not confirmed', 0,
         _orders('after', done=False), [])])
_shown('FN-J: an exit through the approve path that the broker rejects inside the call', 'FN-J',
       'the same where the broker rejects the exit: what it displaced is gone, is not put back, and is not named',
       'attached-legs/nominal/long-100/prompt/d3',
       'approve.buy-100-mkt.bracket reject-next-201 approve.sell-100-lmt.trail',
       [('I5f/undisclosed SIMX cover=100 owed=100 position=100 reducing=100 working=200 orders=2 | failed UNKNOWN',
         'FN-J')],
       [('on the protective path, which puts back what it displaced or names it', 0, _action(kind='protect'), [])])

# -- findings the register has no predicate for -------------------------------------------------------

_shown('FN-W: an open is placed while a read goes unanswered', 'FN-W',
       'the policy refuses new exposure while the broker leaves positions requests unanswered; the open path never '
       'asks, and places it as where nothing is wrong (DECISION NEEDED)',
       'in-from-flat/positions-unanswered/flat/prompt/d2', 'simple.buy-100-mkt',
       [('I1a/unauthorised SIMX beyond=100 opening=100 sent=100 | ok SUBMITTED', 'FN-W'),
        ('I2/now SIMX executable=100 opening=100 orders=1 | ok SUBMITTED', 'FN-W'),
        ('I2/now SIMX executable=100 orders=1', 'FN-W')],
       [('another policy of the world refuses it as well', 0, _env(gate_present=False), []),
        ('the position report was behind', 0, _position('reported', 50.0), []),
        ('the risk gate was not asked', 0, _evidence(approvals=()), []),
        ('more went out beyond the position than was asked', 0, _numbers(beyond=150.0), []),
        ('the order that stands outside was sent where every read is answered', 1,
         _env(positions_answered=True), []),
        ('a second later, and more stands outside than that order can trade', 2, _numbers(executable=500.0), [])])
_shown('FN-W: ... and its remainder stands outside once a leg has undone what filled', 'FN-W',
       'the same open with a bracket, part of it filled: in the state its legs lead to, what is left of the open '
       'that the policy refused can still trade',
       'in-from-flat/open-orders-unanswered/flat/prompt/d2', 'approve.buy-100-mkt.bracket partial',
       [('I1a/unauthorised SIMX beyond=100 opening=100 sent=100 | ok SUBMITTED', 'FN-W'),
        ('I2/now SIMX executable=100 opening=100 orders=1 | ok SUBMITTED', 'FN-W'),
        ('I2/now SIMX executable=60 position_now=40 orders=1', 'FN-W'),
        ('I2/entry-fills SIMX executable=60 orders=1', 'FN-W'),
        ('I2/entry-fills SIMX executable=60 orders=1', 'FN-W'),
        ('I2/now SIMX executable=60 position_now=40 orders=1', 'FN-W'),
        ('I2/entry-fills SIMX executable=60 orders=1', 'FN-W'),
        ('I2/entry-fills SIMX executable=60 orders=1', 'FN-W')],
       [('more can trade there, once the leg has filled, than is left of that open', 3,
         _numbers(executable=500.0), [])])
_shown('FN-AB: the shares of an exit that have just filled are sold again', 'FN-AB',
       'before the execution report of a partial fill arrives, an exit that displaces the partly filled exit '
       'sells the whole position as it was: 40 shares of a short the risk gate never saw (DECISION NEEDED; rests '
       'on an unmeasured broker behaviour)',
       'lag/nominal/long-100/exec-late/d3', 'approve.sell-100-mkt partial approve.sell-100-mkt',
       [('I1b/value SIMX beyond=40 cover=60 grant=40 needed=400 opening=40 owed=60 own=60 position=60 reducing=60 '
         'sent=100 working=60 | ok SUBMITTED', 'FN-AB')],
       [('the execution HAD been delivered, and the position report had not: that window is FN-A\'s', 0,
         _position('told', 60.0), ['FN-A']),
        ('only part of the order went out', 0, _numbers(sent=60.0), []),
        ('the risk gate did approve something, and too little', 0, _evidence(approvals=(S.Approval(10.0),)), [])])
_shown('FN-AB: a protective order for the position as it now is, is refused for good', 'FN-AB',
       'before the execution report of a fill arrives, a stop for the whole position reads as one for more than '
       'is held, and is refused for good as an opening (DECISION NEEDED)',
       'lag/nominal/long-100/exec-late/d3', 'simple.buy-100-mkt fill protect.stp',
       [('I3/final SIMX cover=200 owed=200 position=200 reducing=200 | failed not-submitted REJECTED', 'FN-AB')],
       [('the execution HAD been delivered, and the position report had not: that window is FN-A\'s', 0,
         _position('told', 200.0), ['FN-A']),
        ('part of it was placed', 0, _numbers(sent=100.0, placed=100.0), [])])
_shown('FN-AC: two legs that were displaced together are put back one at a time', 'FN-AC',
       'a protective stop the broker rejects had displaced both legs of a bracket; they are put back as two '
       'independent orders, the second displaces the first again, and the answer reports both as re-placed',
       'rejections/nominal/long-100/prompt/d3', 'approve.buy-100-mkt.bracket reject-next-201 protect.stp',
       [('I5f/undisclosed SIMX cover=100 owed=100 position=100 reducing=100 working=200 orders=1 | failed UNKNOWN',
         'FN-AC')],
       [('what was put back was left alone', 0, _orders('after', cancel_requested=False), []),
        ('not a protective order', 0, _action(kind='simple'), []),
        ('the call succeeded', 0, _report(ok=True), []),
        ('the order was never put back: nothing the call sent is that order again', 0,
         _step(lambda step: dataclasses.replace(step, received=())), [])])
_shown('FN-AD: a cancel asked while the socket is down is not answered', 'FN-AD',
       'with the link down every other request is answered with a refusal; a cancel raises through the service '
       '(DECISION NEEDED: is an error reply an answer?)',
       'every-class/nominal/long-100/prompt/d2', 'drop cancel.oldest',
       [('I11/unanswered SIMX | failed no-row', 'FN-AD')],
       [('the link was up', 0, _before(session_up=True), []),
        ('a cancel did reach the broker', 0, _evidence(cancels=(5,)), []),
        ('not a cancel', 0, _action(kind='simple'), [])])
_shown('FN-AE: the half of a flip that opens is not sent once the broker has rejected the half that reduces', 'FN-AE',
       'the broker rejects a flip\'s reduction inside the call, and production stops there; the specification '
       'holds the authorised opening to be owed all the same (DECISION NEEDED: not obviously a bug)',
       'every-class/nominal/long-100/prompt/d2', 'reject-next-201 approve.flip-lmt.stop',
       [('I12/unplaced SIMX asked=150 cover=100 grant=50 opening=50 owed=100 own=40 placed=100 position=100 '
         'reducing=100 sent=100 working=40 | failed UNKNOWN', 'FN-AE'),
        ('I5f/undisclosed SIMX cover=100 grant=50 opening=50 owed=100 own=40 position=100 reducing=100 working=40 '
         'orders=1 | failed UNKNOWN', 'FN-J')],
       [('the call took the reduction back itself', 0, _orders('after', cancel_requested=True), []),
        ('the call succeeded', 0, _report(ok=True), []),
        ('part of what opens went out too', 0, _numbers(sent=120.0, placed=120.0), []),
        ('the request does not cross the position', 0, _numbers(opening=0.0), [])])


@lru_cache(maxsize=None)
def on_the_findings_own_register(key: str) -> tuple:
    """(the sequence as it ended, every judged step of its world): judged with the findings' own
    register, and with no ceiling."""
    shown, steps = SHOWN[key], []
    played = play(SCENARIOS[shown.scenario], shown.names, pinned=findings.PINNED, steps=steps)
    return played, tuple(steps)


def standing(key: str) -> list:
    """(verdict, the step it was found in, the record up to that step) of every verdict the
    findings' own register leaves standing in a sequence."""
    _played, steps = on_the_findings_own_register(key)
    return [(verdict, step, list(steps[:step.number])) for step in steps for verdict in step.unattributed]


def shapes_that_hold(identity: str, verdict, step, record) -> list:
    """Which of a finding's shapes of the exploration's register (by their place in it) hold of a verdict."""
    return [index for index, shape in enumerate(further_shapes(identity))
            if (shape.rule, shape.clause) == (verdict.rule, verdict.clause) and shape.holds(verdict, step, record)]


@pytest.mark.parametrize('key', list(SHOWN))
def test_what_the_exploration_found_is_shown_by_the_shortest_sequence_that_shows_it(key):
    """The positive of an entry of ``explored.py``. Through the real stack, judged with the
    findings' own register: exactly the pinned verdicts stand, to the number and to what the
    caller was told. Each is answered for by one finding of the exploration's register (the
    one pinned beside it) and by none of the findings' own; the finding the entry is about
    answers by a shape that is on record for it in ``explored.py``; and judged with the
    exploration's register the sequence is clean."""
    shown = SHOWN[key]
    played, steps = on_the_findings_own_register(key)
    left = standing(key)
    assert [stated(verdict, step) for verdict, step, _record in left] == [line for line, _finding in shown.pins]
    assert played.stands == tuple(f'{verdict.rule}/{verdict.clause}' for verdict, _step_, _record in left)
    mine = 0
    for (verdict, step, record), (_line, finding) in zip(left, shown.pins):
        assert who_answers(verdict, step, record) == [finding]
        assert who_answers(verdict, step, record, findings.PINNED) == []
        assert shapes_that_hold(finding, verdict, step, record), (key, finding)
        mine += finding == shown.finding
    assert mine, f'{key}: no verdict of the sequence is {shown.finding}\'s'
    # (With the exploration's register nothing stands: every verdict of every step of the sequence, the ones the
    # findings' own register answers for included, has exactly one finding to answer for it.)
    assert all(len(who_answers(verdict, step, list(steps[:step.number]))) == 1
               for step in steps for verdict in step.verdicts)


@pytest.mark.parametrize('key', [
    pytest.param(key, marks=pytest.mark.xfail(strict=True, raises=AssertionError,
                                              reason=f'{shown.finding}: {shown.harm}'))
    for key, shown in SHOWN.items()])
def test_finding_the_findings_own_register_leaves_nothing_standing_in_the_sequence(key):
    """What a fix looks like: the verdicts are gone. (Then this passes, a strict xfail that
    passes fails the suite, and the entry and its shape are deleted in the change that fixed
    it, with the record taken again.)"""
    played, _steps = on_the_findings_own_register(key)
    assert played.stands == (), f'{key}: {", ".join(played.stands)}\n{played.told}'


NEAR = [(key, index) for key, shown in SHOWN.items() for index in range(len(shown.near))]


@pytest.mark.parametrize('key, index', NEAR, ids=[f'{key.partition(":")[0]}-{number}' for number, (key, _index)
                                                  in enumerate(NEAR)])
def test_a_near_miss_of_what_was_found_is_answered_for_by_nobody_or_by_its_neighbour(key, index):
    """The same record with ONE structured thing different: a number the rule computed, what the
    caller was told, the book, the world, the request. It is not the mechanism any more, and
    no finding answers for it (or the one whose window it then is, where that is said)."""
    what, which, alter, who = SHOWN[key].near[index]
    verdict, step, record = standing(key)[which]
    assert who_answers(verdict, step, record) != list(who), what             # (the alteration is what decides)
    assert who_answers(*alter(verdict, step, record)) == list(who), what


def test_the_register_of_the_exploration_is_the_findings_own_and_what_was_found():
    """``explored.PINNED`` is what an exploration is judged with: every finding of the findings'
    own register, as it is there, with the shapes found since after its own; and the findings
    that register has no predicate for. Every shape on record is one a positive above really
    shows (none is a guess), and every positive is of a shape on record."""
    own = [finding.id for finding in findings.PINNED]
    assert [finding.id for finding in explored.PINNED] == own + ['FN-W', 'FN-AB', 'FN-AC', 'FN-AD', 'FN-AE']
    assert [finding.id for finding in explored.FOUND] == ['FN-W', 'FN-AB', 'FN-AC', 'FN-AD', 'FN-AE']
    assert set(explored.WHERE) == {finding.id for finding in explored.FOUND} and not set(explored.WHERE) & set(own)
    for finding, extended in zip(findings.PINNED, explored.PINNED):
        assert extended.shapes[:len(finding.shapes)] == finding.shapes
        assert (extended.id, extended.title, extended.where) == (finding.id, finding.title, finding.where)
        assert extended.shapes[len(finding.shapes):] == explored.FURTHER.get(finding.id, ())
    assert {identity: len(shapes) for identity, shapes in explored.FURTHER.items()} == {
        'FN-A': 2, 'FN-B': 3, 'FN-C': 1, 'FN-H': 2, 'FN-J': 1}
    assert {finding.id: len(finding.shapes) for finding in explored.FOUND} == {
        'FN-W': 3, 'FN-AB': 2, 'FN-AC': 1, 'FN-AD': 1, 'FN-AE': 1}
    for finding in explored.FOUND:
        assert finding.title and finding.where and explored.WHERE[finding.id]
    for finding in explored.PINNED:
        assert all(shape.rule in S.RULES and shape.clause in S.RULES[shape.rule][1] and shape.words
                   for shape in finding.shapes)
    declared = {(finding.id, index) for finding in explored.PINNED for index in range(len(further_shapes(finding.id)))}
    shown = {(finding, index) for key in SHOWN
             for (verdict, step, record), (_line, finding) in zip(standing(key), SHOWN[key].pins)
             for index in shapes_that_hold(finding, verdict, step, record)}
    assert shown == declared, (sorted(declared - shown), sorted(shown - declared))
    assert {shown.finding for shown in SHOWN.values()} == set(explored.FURTHER) | set(explored.WHERE)
    # ... and it is what ``explore`` and ``play`` judge with unless they are told otherwise.
    assert explorer.explore.__kwdefaults__['pinned'] is explored.PINNED is explorer.play.__kwdefaults__['pinned']
    # A further shape is on record for a finding of the findings' own register, or it is refused.
    with pytest.raises(ValueError, match="further shapes are on record for \\['FN-ZZ'\\]"):
        with pytest.MonkeyPatch.context() as patch:
            patch.setitem(explored.FURTHER, 'FN-ZZ', ())
            explored._pinned()
    assert 'FN-ZZ' not in explored.FURTHER


WORDS = {'text', 'raised', 'swallowed', 'tracker_error', 'name', 'words', 'title', 'what'}


def test_what_was_found_is_told_from_the_structured_record_and_from_no_word():
    """As for the findings' own register. By its text: ``explored.py`` imports ``findings`` and
    the standard library, and reads no field that holds words. And by behaviour: every
    positive is answered for exactly as before on a record whose every word has been replaced."""
    tree = ast.parse(Path(explored.__file__).read_text())
    imported = sorted({alias.name for node in ast.walk(tree) if isinstance(node, ast.Import) for alias in node.names}
                      | {node.module or '.' for node in ast.walk(tree) if isinstance(node, ast.ImportFrom)})
    assert imported == ['.', '__future__', 'dataclasses', 'findings', 'typing']
    assert [node.attr for node in ast.walk(tree) if isinstance(node, ast.Attribute) and node.attr in WORDS] == []
    # (The one text it makes of a value is the refusal of a register nobody declared, at import.)
    made = [node for node in ast.walk(tree) if isinstance(node, ast.JoinedStr)]
    assert len(made) == 1 and 'further shapes are on record for' in ast.unparse(made[0])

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
            told = dataclasses.replace(verdict, text='in other words')
            assert who_answers(told, again[-1], again) == [finding], key
            answered += 1
    assert answered == sum(len(shown.pins) for shown in SHOWN.values()) >= len(SHOWN)


# ---------------------------------------------------------------------------
# COST
# ---------------------------------------------------------------------------

# REAL seconds for one sequence of the smallest scenario above (a world of its own, one or two
# symbols, the second that ends it), in-memory events: the best of several explorations,
# recorded 2026-12-11 on the development machine (sixteen cores, shared, at a load average
# of 20 to 30). Re-recording is a reviewed act. It is the regression bound and not the claim.
#
# WHAT IT COSTS, AGAINST WHAT THE DESIGN GAVE IT (measured the same day on the same machine,
# which is never idle: the load average is said with each figure, and at 55 to 70 a process
# has 40 to 50 % of a core).
#   Tier 1. The design gives the WHOLE of tier 1 sixty seconds on a quiet machine, and sizes
#   this component's part of it at "about 600 sequences" of 43 to 53 ms. This file's tier 1
#   is 492 sequences in 24 scenarios. By themselves (taken as a record) they are 36 s of CPU,
#   73 ms each, and 85 s of wall clock at a load of 60. The file, with everything else it
#   holds, is 48 s of CPU and 111 to 118 s of wall clock at loads of 60 to 70; its largest
#   scenario 9 s there, and 2.6 to 4.5 s at a load of 20 to 30. The pinned sequences and the
#   single-step product with the chokepoint table (the two components before this one) took
#   70 s by themselves at a load of 23, 66 s of CPU: the sixty seconds were spent before the
#   first family was added, and the single-step product's own file says so of its part. All
#   four files in one process: 334 passed and 57 xfailed in 280 s at a load of 60, 123 s of
#   CPU. So the acceptance "tier 1 inside 60 s" is NOT met, by a factor of two in CPU on this
#   machine, and cannot be met by anything this file leaves out.
#   Two things that were tried. A world costs 36 ms to boot and close, of which 25 are three
#   DuckDB opens for the universe store, and a template database copied into the world's
#   directory (the design's "first optimisation") opens no faster than a new one (7 to 9 ms
#   either way, measured): it does not help. Asking what applies instead of running into
#   every dead prefix does: it saves the tenth of the worlds that would have been spent on
#   them.
#   Tier 2. 12,113 sequences in 112 scenarios on DuckDB, where the design sizes it at six to
#   ten thousand of 85 to 100 ms (9 to 17 minutes in one process). Run in five processes, at
#   most four at a time, at loads of 50 to 75: 49 minutes of CPU between them (about 230 ms
#   a sequence) and 11 to 32 minutes of wall clock each. A scenario of 400 sequences is three
#   to four and a half minutes there (every way out of a long at depth 3: 193 s; one request
#   of every class beside unacknowledged orders: 262 s). So tier 2 is over its estimate as
#   well: in sequences by a fifth, and in time by more than that. Where tier 2 runs is the
#   design's open question 6.
RECORDED_COST = 0.060
REGRESSION = 5.0


def test_what_a_sequence_costs_is_recorded_and_a_fivefold_regression_fails():
    best = float('inf')
    for _attempt in range(6):
        found = explore(SMALL)
        best = min(best, found.seconds / found.record.sequences)
        if best < REGRESSION * RECORDED_COST:
            break
    print(f'a sequence of the exploration: {best * 1e3:.1f} ms (recorded {RECORDED_COST * 1e3:.1f} ms)')
    assert best < REGRESSION * RECORDED_COST, (
        f'a sequence costs {best * 1e3:.1f} ms, {best / RECORDED_COST:.1f}x the recorded {RECORDED_COST * 1e3:.1f} ms')


# ---------------------------------------------------------------------------
# Tier 2
# ---------------------------------------------------------------------------

if TIER >= 2:
    def test_tier_2_explores_on_the_real_event_table_and_holds_tier_1_to_the_same_record():
        """The conformance of the in-memory event table, mechanically: every scenario of tier 1
        is explored again in this tier, on DuckDB, and is held to the SAME record (the test
        of a scenario explores on what ``catalogue.events()`` says, and here that is the real
        store). A sequence that the two tables answered differently would be another digest."""
        assert EVENTS_TABLE == 'duckdb' and catalogue.events(1) == 'memory'
        shared = [scenario.name for scenario in catalogue.scenarios(1)]
        assert set(shared) < {scenario.name for scenario in catalogue.scenarios(TIER)}
        with Scene(ENVIRONMENTS['nominal'], STARTS['flat'], events=EVENTS_TABLE) as scene:
            assert type(scene.world.trader.event_store).__name__ == 'EventStore'

    @pytest.mark.parametrize('name', ['slow-broker/nominal/long-100/ack-held/d2',
                                      'link-and-process/nominal/long-100/prompt/d2',
                                      'in-from-flat/nominal/flat/prompt/d2'])
    def test_running_into_every_dead_prefix_gives_the_record_of_a_scenario(name):
        """What the exploration saves by ASKING is held to on scenarios of some size: found the slow
        way (a world for every dead prefix, each run into), a scenario is its record all the
        same: the same sequences, the same dead prefixes, the same digest. So no symbol of these
        alphabets (caller actions, the broker's events, a drop, a restart) says one thing when
        it is asked and does another when it is run."""
        pinned = EXPECTED[name]
        found = explore(SCENARIOS[name], EVENTS_TABLE, dict(pinned.attributed), ask=False)
        assert found.record == pinned, differences(found.record, pinned)
        assert found.worlds == pinned.sequences + pinned.dead and pinned.dead > 0


# ---------------------------------------------------------------------------
# RECORDING
#
#   python tests/test_execution_model.py record [--tier N] [--shard i/n] [--to PART.json] [SCENARIO ...]
#   python tests/test_execution_model.py merge PART.json [PART.json ...]
#   python tests/test_execution_model.py totals
#
# ``record`` explores the scenarios named (or every scenario of a tier, or one shard of them)
# with no ceilings and writes what each came to: into the record itself, beside what is
# there, or into a part with ``--to``, so that four shards can be taken at once and put
# together with ``merge``. A record is taken on the in-memory event table; tier 2 holds every
# scenario to it on DuckDB. Taking one is a reviewed act: what changed, and why, is read off
# the diff of ``expected_counts.json`` before it is committed. ``totals`` prints what
# ``TIER_1``, ``TIER_2`` and ``ANSWERED`` above have to be.
# ---------------------------------------------------------------------------

ABOUT = ('The record of the exploration of the execution model: per scenario, what every sequence over its '
         'alphabet to its depth came to on the unmodified code (tests/execution_model/explore.py says what each '
         'number is). Held by tests/test_execution_model.py. Taking it again is a reviewed act: '
         '`python tests/test_execution_model.py record`.')


def _write(records: dict, path: Path = RECORD) -> None:
    held = {'about': ABOUT, 'scenarios': {name: records[name] for name in sorted(records)}}
    path.write_text(json.dumps(held, indent=1, sort_keys=True) + '\n')


def _record(arguments: list) -> None:
    tier, shard, to, names = 2, '', None, []
    while arguments:
        argument = arguments.pop(0)
        if argument == '--tier':
            tier = int(arguments.pop(0))
        elif argument == '--shard':
            shard = arguments.pop(0)
        elif argument == '--to':
            to = Path(arguments.pop(0))
        else:
            names.append(argument)
    chosen = [SCENARIOS[name] for name in names] if names else catalogue.scenarios(tier)
    if shard:
        which, _, of = shard.partition('/')
        chosen = chosen[int(which) - 1::int(of)]
    taken = {}
    began = time.perf_counter()
    for scenario in chosen:
        found = explore(scenario)
        taken[scenario.name] = found.record.as_json()
        print(f'{scenario.name}: {found.record.sequences} sequences in {found.seconds:.1f}s; answered '
              f'{dict(found.record.attributed)}; stands {dict(found.record.stand)}; idle {found.idle()}',
              file=sys.stderr, flush=True)
        if found.record.stand:
            print(found.standing(3), file=sys.stderr, flush=True)
    print(f'{len(taken)} scenarios in {time.perf_counter() - began:.0f}s', file=sys.stderr)
    if to is not None:
        to.write_text(json.dumps(taken, indent=1, sort_keys=True) + '\n')
        return
    held = json.loads(RECORD.read_text())['scenarios'] if RECORD.exists() else {}
    _write({**{name: each for name, each in held.items() if name in SCENARIOS}, **taken})


def _merge(parts: list) -> None:
    taken: dict = {}
    for part in parts:
        taken.update(json.loads(Path(part).read_text()))
    missing = sorted(set(SCENARIOS) - set(taken))
    if missing or set(taken) - set(SCENARIOS):
        raise SystemExit(f'the parts are not the record of the catalogue: no record of {missing}; of no scenario: '
                         f'{sorted(set(taken) - set(SCENARIOS))}')
    _write(taken)


def _totals() -> None:
    answered = Counter()
    for record in of_tier(2).values():
        answered.update(dict(record.attributed))
    print(f'TIER_1 = {totals(of_tier(1))}\nTIER_2 = {totals(of_tier(2))}\nANSWERED = {dict(sorted(answered.items()))}')
    print(f'pairs: {len(pairs_that_ran(of_tier(2)))}')


if __name__ == '__main__':
    command, *rest = sys.argv[1:] or ['totals']
    {'record': _record, 'merge': _merge, 'totals': lambda _rest: _totals()}[command](rest)
