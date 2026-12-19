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
  symbol of the alphabet was a step, what every finding answered for and in which sequence,
  what stands, the pairs of symbol classes that ran back to back, and a SHA-256 over
  everything the caller, the judge and the broker saw at every step of every sequence.
  Re-recording is a reviewed act (``python tests/test_execution_model.py record``: see
  RECORDING at the foot).
* NOTHING STANDS. No verdict of any sequence is left unanswered, in any scenario. A finding
  answers for no more than was recorded, SEQUENCE BY SEQUENCE: the ceilings a sequence is
  played with are the counts on record for it, and one verdict more stands, in the sequence
  it is in, and fails the scenario. So what a failure shows standing is what is new.
* NO SCENARIO IS VACUOUS. Every symbol of a scenario's alphabet is a step of at least one of
  its sequences, and a scenario whose sequences put no order on the wire is declared as one
  that should not (and one that is declared so puts none). What is GIVEN before the first
  symbol is counted apart: an order the given placed does not make its sequences busy.
* THE PAIR MATRIX IS COMPLETE. Over tier 2, every ordered pair of symbol classes (a caller
  action then a caller action, a caller action then a broker event, a broker event then a
  caller action) ran back to back in some sequence: all 880, and none is exempt. Read off
  the record, so it is checked in every tier; what makes the record true is the tier-2 run
  of each scenario. (One pair, a cancel and then a retry, was once listed as one that
  cannot run. It can, it is a real sequence, and a defect in it was seen by nothing: it is
  run now where the request asked again is the one whose order was cancelled, and a test
  here shows that it has teeth. The matrix was 756 pairs of eighteen classes until the SDK
  bridge added the two that go through the SDK: an approval under a proposal row, and a
  conversion to market.)
* DETERMINISM, not assumed: a scenario explored twice in one process is the same record;
  explored in two more processes under two other values of ``PYTHONHASHSEED`` it is the
  same record again; and asking what applies finds exactly the dead prefixes that running
  into them finds, in EVERY scenario: the record is taken by running into every dead prefix
  (RECORDING, at the foot) and each test of a scenario explores by asking, so every one of
  them is that comparison. The record a tier-1 scenario is held to is the same one in tier
  2, where it runs on production's own event table: the conformance of the in-memory table.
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

TIERS. Tier 1 is in the default suite: eight families in ten scenarios at depth 2 where
nothing is wrong, with a prompt broker and with one that holds its acknowledgements back
(and one of them, the conversions, with a broker that confirms a cancel late as well: the
one disposition of this tier under which the specification has something to say of a
conversion that does not wait for its cancel), and one family at depth 1 (after an exit that
is already working) under each of the sixteen worlds that refuse new exposure: 538 sequences
in 26 scenarios.
    Tier 2 (``MMR_EXEC_MODEL_TIER=2``; in shards with ``MMR_EXEC_MODEL_SHARD=i/n``) is the
gate before a push. It is the design's rule to the letter: depth 3 WHEREVER opening is
allowed (every family that is explored there, from every start, against every disposition
of the broker, on both instruments and with both boot interleavings) and depth 2 under
each world that refuses new exposure (the ones with two and three things wrong included).
The one exception is declared as one: the four scenarios that complete the pair matrix
are 2 deep, where opening is allowed, because a pair is two symbols and a third would be
fifty thousand sequences. 15,942 sequences in 121 scenarios.
    Tier 3 (``MMR_EXEC_MODEL_TIER=3``) is the nightly run: tier 2, and the design's "depth 3
for the exit families in the nightly run", which is every way out of a long and out of a
short one symbol deeper under each world that refuses. 27,899 sequences in 152 scenarios.
    Tiers 2 and 3 explore the scenarios of tier 1 again, and everything on DuckDB.

WHAT IT COSTS is said where it is measured (``COST``, near the foot), against what the design
gave it. In short: the design's sixty seconds for the WHOLE of tier 1 were spent before this
component was added (the pinned sequences and the single-step product take more than that
by themselves), and this file's tier 1 is most of a minute of CPU more. That is not this
file's to settle; it is said in the component's report.

THROUGH THE SDK. The conversions (``mmr to-market``) and the approvals of a proposal
(``mmr approve``) go through production's own ``trader.sdk.MMR`` on the SDK bridge
(``tests/execution_model/bridge.py``, whose own tests are
``tests/test_execution_model_bridge.py``). They are symbols like any other: two families
have them (the conversions; the proposals, where an approved one is asked for), they are
two classes of the pair matrix, and one request of each is in the four scenarios that
complete it. What they showed on the unmodified code is on record with everything else the
exploration found: further shapes of FN-A and FN-C (and of FN-J and FN-AD, which are closed), and
the predicate of the design's FN-G, which only a conversion can show.

WHAT IS NOT HERE. "Every sequence" is every
sequence over an alphabet: 57 of the catalogue's 119 caller actions are in no alphabet (a
resize to nothing and a grow, a take-profit, a stop for more than is held among them), no
sequence has one as a step, and the single-step product alone holds them; a test here
counts them. And A PAIR OF CLASSES THAT RAN is a symbol of the one straight after a symbol
of the other in some sequence, and no more than that: whether the second was about the
order the first was about is the alphabet's doing and what is given's. (Of the pair that was
missing, a cancel and then a retry, a test here holds that link: the request asked again is
the one whose order was cancelled. Of the other 879 nothing holds it.) What the exploration
itself does not do is said in ``explore.py``.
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
    CLASSES, ENVIRONMENTS, EVENT_CLASSES, EVENTS, FAMILIES, SCENARIOS, SEQUENCE_ONLY, STARTS, SYMBOLS, Family,
    Scenario, Scene, named,
)
from execution_model.explore import EPILOGUE, ExploreError, Record, explore, play, sequences_of
from execution_model.gateway import (
    ACK_HELD, BEHAVIOURS, CANCEL_HELD, CANCEL_LATE, DISPOSITIONS, POSITION_HELD, PROMPT, X, Y,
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
    """A scenario, explored once per process and HELD to its record: every sequence is played
    with what is on record for it as its ceilings."""
    return explore(SCENARIOS[name], EVENTS_TABLE, EXPECTED[name].ceilings())


def differences(found: Record, pinned: Record, most: int = 8) -> str:
    """Where two records differ, field by field, for a person. Of what the findings answer for:
    the first sequences in which one answers for another number of verdicts than is on record."""
    lines = []
    for field in dataclasses.fields(Record):
        now, then = getattr(found, field.name), getattr(pinned, field.name)
        if now == then:
            continue
        if field.name == 'answers':
            now, then = ({(finding, sequence): count for finding, by in each for sequence, count in by}
                         for each in (now, then))
            changed = sorted((key for key in set(now) | set(then) if now.get(key, 0) != then.get(key, 0)),
                             key=lambda key: (key[1].count(explorer.SEPARATOR), key[1], key[0]))
            lines += [f'  answers: {finding} answers for {now.get((finding, sequence), 0)} in "{sequence}", and '
                      f'{then.get((finding, sequence), 0)} are on record' for finding, sequence in changed[:most]]
            lines += [f'  answers: ... and in {len(changed) - most} more sequences'] * (len(changed) > most)
        elif field.name in ('pairs', 'performed', 'attributed', 'stand'):
            gone, new = sorted(set(then) - set(now)), sorted(set(now) - set(then))
            lines.append(f'  {field.name}: no longer {gone}; new {new}')
        else:
            lines.append(f'  {field.name}: explored {now!r}, recorded {then!r}')
    return '\n'.join(lines)


def not_its_record(name: str, found: explorer.Explored, pinned: Record) -> str:
    """What a scenario that is not its record is told: where the two differ, what stands (in the
    sequences it is new in: the shortest first), and, where only the digest differs, how the
    first sequence that differs is found."""
    only_the_digest = '' if found.record.stand or dataclasses.replace(found.record, digest='') != dataclasses.replace(
        pinned, digest='') else (
        '\n  Every count is as recorded and no verdict stands: some step of some sequence was told, shown or sent '
        'something else.\n  The first sequence that differs is named by a diff of '
        f'`python -m execution_model.explore --sequences {name}` between this tree and the one the record was '
        'taken on.')
    return (f'{name} is not its record:\n{differences(found.record, pinned)}\n  over a ceiling: {dict(found.over)}'
            f'{only_the_digest}\n{found.standing()}')


@pytest.mark.parametrize('name', [scenario.name for scenario in catalogue.shard(catalogue.scenarios(TIER))])
def test_every_sequence_of_a_scenario_is_judged_and_the_scenario_is_its_record(name):
    """One scenario: every sequence over its alphabet to its depth, each in a world of its own,
    each step judged; and the whole of it is the record, to the count and to the digest. No
    verdict stands; no finding answered for more than is on record for it in any sequence;
    every symbol was a step of some sequence; and its sequences put orders on the wire unless
    it is declared as one whose sequences do not. (The record was taken by running into every
    dead prefix, and this explores by asking what applies: that the two agree is held here
    of every scenario.)"""
    assert name in EXPECTED, f'{name} has no record: take one (see RECORDING at the foot of this file)'
    scenario, pinned = SCENARIOS[name], EXPECTED[name]
    found = explored_once(name)
    assert found.record == pinned, not_its_record(name, found, pinned)
    assert found.over == () and found.record.stand == ()
    assert found.idle() == [], f'{found.idle()} never applied in {name}: a symbol a scenario lists is a step of it'
    placed = found.record.orders - found.record.given           # by the sequences themselves: not by what is given
    assert (placed == 0) == bool(scenario.family.quiet), (placed, found.record.given, scenario.family.quiet)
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


def test_what_a_finding_answers_for_is_on_record_sequence_by_sequence():
    """``answers`` says in which sequence a finding answers for how many verdicts, and
    ``attributed`` is what that adds up to. Every sequence it names is one of the scenario's:
    symbols of its alphabet, no more of them than its depth. Those counts are the ceilings a
    scenario is explored with (``Record.ceilings``), one sequence at a time."""
    for name, record in EXPECTED.items():
        scenario = SCENARIOS[name]
        assert dict(record.attributed) == {finding: sum(count for _sequence, count in by)
                                           for finding, by in record.answers}, name
        ceilings = record.ceilings()
        assert all(1 <= len(sequence) <= scenario.depth and set(sequence) <= set(scenario.alphabet)
                   for sequence in ceilings), name
        assert all(count > 0 for by in ceilings.values() for count in by.values()), name
        assert sum(count for by in ceilings.values() for count in by.values()) == sum(dict(record.attributed).values())
        assert len(ceilings) <= record.sequences, name
    # A sequence the record names no finding for has no ceiling at all: nothing answers for anything in it.
    held = EXPECTED['beside-an-exit/positions-unanswered/long-100/prompt/d1']
    assert held.ceilings() == {('approve.sell-150-lmt',): {'FN-W': 3}, ('simple.buy-100-mkt',): {'FN-W': 5}}
    assert dict(held.attributed) == {'FN-W': 8} and held.sequences == 7
    # ... and a scenario in which nothing is answered for has none for any of its sequences.
    assert EXPECTED['beside-an-exit/no-gate/long-100/prompt/d1'].ceilings() == {}


# family -> the order frames what is GIVEN puts on the wire, in every world of it (a family that is not here
# has nothing given, or a given that places nothing).
GIVEN_FRAMES = {'beside-an-exit': 1, 'outage': 1, 'boot-interleavings': 1, 'every-class': 2,
                'every-class.unacknowledged': 2, 'every-class.cancel-outstanding': 2,
                'every-class.fill-unreported': 2}


def test_no_scenario_is_vacuous_and_one_that_puts_nothing_on_the_wire_is_declared():
    """Every symbol a scenario lists is a step of at least one of its sequences (so no alphabet
    carries a symbol that could never apply there), and a scenario's sequences put orders on
    the wire unless its family says why they do not. The frames of what is GIVEN are counted
    apart, so that a family whose given places an order and whose sequences place none is
    one that has to say so."""
    for name, record in EXPECTED.items():
        scenario = SCENARIOS[name]
        assert [symbol for symbol, _count in record.performed] == sorted(scenario.alphabet), name
        assert [symbol for symbol, count in record.performed if not count] == [], name
        # What is given is the same in every world of a scenario, and so are the frames it puts on the wire.
        assert record.given == record.sequences * GIVEN_FRAMES.get(scenario.family.name, 0), name
        assert (record.orders - record.given == 0) == bool(scenario.family.quiet), name
        assert record.sequences > 0 and record.steps >= record.sequences and record.judged > record.steps, name
        # (No sequence is longer than the depth, and at depth 1 every sequence is one symbol.)
        assert record.steps <= record.sequences * scenario.depth, name
    assert {name for name in GIVEN_FRAMES} == {family.name for family in FAMILIES.values() if family.given}
    quiet = sorted({SCENARIOS[name].family.name for name, record in EXPECTED.items()
                    if record.orders == record.given})
    assert quiet == ['refused-from-flat'] and FAMILIES['refused-from-flat'].quiet
    # (The quiet family has nothing given. Where a family has, ``orders`` alone would not say whether its
    # sequences place anything: after an exit that is already working, under a world that refuses new exposure,
    # 7 of the 11 or more frames are the given exit's, once in each of the seven worlds.)
    assert not FAMILIES['refused-from-flat'].given
    beside = [EXPECTED[scenario.name] for scenario in catalogue.scenarios(1)
              if scenario.family.name == 'beside-an-exit']
    assert len(beside) == 16 and all(record.given == 7 and record.orders - record.given >= 4 for record in beside)


def test_tier_1_is_depth_2_where_nothing_is_wrong_and_depth_1_under_each_world_that_refuses():
    """What the default suite explores, as the design sizes it: families at depth 2 where nothing
    is wrong, with a prompt broker and with one that holds its acknowledgements back; and depth
    1 under each of the worlds that refuse new exposure (after an exit that is already working:
    a single caller action in each of those worlds is the single-step product's).

    ONE scenario is outside that sizing, and is declared as the one: the conversions against
    a broker that confirms a cancel 0.3 s late. The design gives its seed D10a (a conversion
    that does not wait for the cancel) to tier 1, and against a prompt broker, or one that is
    late with an acknowledgement, that seed changes nothing a judge can see."""
    first = catalogue.scenarios(1)
    nominal = [scenario for scenario in first if scenario.environment.name == 'nominal']
    refusing = [scenario for scenario in first if scenario.environment.name != 'nominal']
    assert all(scenario.depth == 2 and scenario.zmq_start == 0.0 for scenario in nominal)
    assert [scenario.disposition.name for scenario in nominal] == [
        'prompt', 'ack-held', 'prompt', 'prompt', 'prompt', 'ack-held', 'prompt', 'prompt', 'prompt', 'cancel-late']
    assert [scenario.family.name for scenario in nominal] == [
        'out-of-a-long', 'out-of-a-long', 'out-of-a-short', 'in-from-flat', 'attached-legs', 'slow-broker',
        'two-owners', 'link-and-process', 'conversions', 'conversions']
    # The one that is neither prompt nor late with an acknowledgement: the conversions, with what a broker that
    # takes its time over a cancel makes possible (a fill that races the cancel, and a second in which it lands).
    late = [scenario for scenario in nominal if scenario.disposition not in (PROMPT, ACK_HELD)]
    assert [(scenario.name, scenario.disposition, scenario.plus) for scenario in late] == [
        ('conversions/nominal/long-100/cancel-late/d2', CANCEL_LATE, ('fill-during-cancel', 'settle'))]
    assert [scenario.environment.name for scenario in refusing] == REFUSING and len(REFUSING) == 16
    assert all((scenario.family.name, scenario.depth, scenario.disposition) == ('beside-an-exit', 1, PROMPT)
               for scenario in refusing)
    assert all(scenario.tier == 1 for scenario in first) and len(first) == 26
    # Tier 2 explores every scenario of tier 1 as well, and they come first; and the nightly run every
    # scenario of tier 2, and then its own.
    second = catalogue.scenarios(2)
    assert second[:len(first)] == first and all(scenario.tier == 2 for scenario in second[len(first):])
    assert catalogue.scenarios(3)[:len(second)] == second
    assert catalogue.scenarios(3)[len(second):] == list(catalogue.NIGHTLY) and catalogue.scenarios() == second
    assert sorted(SCENARIOS) == sorted(scenario.name for scenario in catalogue.scenarios(3))


def test_tier_2_is_every_family_every_disposition_both_instruments_and_both_boot_interleavings():
    everything = catalogue.scenarios(2)
    assert {scenario.family.name for scenario in everything} == set(FAMILIES) and len(FAMILIES) == 29
    assert {scenario.disposition.name for scenario in everything} == set(DISPOSITIONS) and len(DISPOSITIONS) == 9
    assert {scenario.zmq_start for scenario in everything} == {0.0, 2.0}
    assert {scenario.start.name for scenario in everything} == {'flat', 'long-100', 'short-100', 'long-37',
                                                                'long-100+y'}
    on_y = [scenario.name for scenario in everything
            if any(named(symbol).cls == 'second-instrument' for symbol in scenario.alphabet)]
    assert len(on_y) >= 6 and 'second-instrument/nominal/long-100+y/prompt/d3' in on_y
    # Every world of the catalogue is explored: the ones with two and three things wrong at once included,
    # in each of which every way out of a long is.
    assert {scenario.environment.name for scenario in everything} == set(catalogue.WORLDS)
    assert len(catalogue.SEVERAL) == 10 and all(
        f'out-of-a-long/{name}/long-100/prompt/d2' in SCENARIOS for name in catalogue.SEVERAL)


def opening_is_allowed(scenario: Scenario) -> bool:
    """The world of a scenario states no opening policy: nothing in it refuses new exposure."""
    return not scenario.environment.refuses


def test_tier_2_is_depth_3_where_opening_is_allowed_and_depth_2_under_each_world_that_refuses():
    """The design's rule, read off the declarations and held to the letter: "depth 3 where
    opening is allowed, depth 2 under each refusing environment". EVERY scenario that tier 2
    declares in a world where opening is allowed is 3 deep, whatever its family, start, broker
    or boot interleaving, but the four that complete the pair matrix; and every one it
    declares under a world that refuses new exposure is 2 deep.

    (The first version of this component said the same sentence and declared eight more
    scenarios 2 deep where opening is allowed: three families had no deeper scenario there
    at all, and so no caller action was ever judged after an outage was over. Its review
    found that by reading the declarations; this reads them every time.)"""
    declared = [scenario for scenario in catalogue.scenarios(2) if scenario.tier == 2]
    allowed = [scenario for scenario in declared if opening_is_allowed(scenario)]
    refusing = [scenario for scenario in declared if not opening_is_allowed(scenario)]
    assert len(declared) == 95 and len(allowed) + len(refusing) == len(declared)
    # (87, and the three the second review added: a request made again after what became of its order, 3 deep
    # against two kinds of broker where nothing is wrong; and the link and the process 2 deep where there is no
    # risk gate, which is so ON THE PROCESS and has to be so again after a restart. And the five that go through
    # the SDK: the conversions 3 deep against three kinds of broker where nothing is wrong, and the proposals 2
    # deep, from flat and from a long, where an approved one is asked for.)
    assert {scenario.name for scenario in declared if scenario.family.name in ('conversions', 'proposals')} == {
        'conversions/nominal/long-100/prompt/d3', 'conversions/nominal/long-100/cancel-late/d3',
        'conversions/nominal/long-100/cancel-held/d3', 'proposals/approval-required/flat/prompt/d2',
        'proposals/approval-required/long-100/prompt/d2'}
    assert {scenario.name for scenario in allowed if scenario.family.name == 'asked-again'} == {
        'asked-again/nominal/long-100/prompt/d3', 'asked-again/nominal/long-100/ack-held/d3'}
    assert 'link-and-process/no-gate/long-100/prompt/d2' in {scenario.name for scenario in refusing}

    # WHERE OPENING IS ALLOWED: the nominal world, the extended session and the turnover cap.
    assert {scenario.environment.name for scenario in allowed} == {'nominal', 'extended', 'turnover-cap'}
    assert all(scenario.environment.states == () for scenario in allowed)
    shallow = [scenario for scenario in allowed if scenario.depth != 3]
    assert shallow == list(catalogue.PAIR_MATRIX) and len(shallow) == 4, [scenario.name for scenario in shallow]
    assert all(scenario.depth == 2 and scenario.family.alphabet == catalogue.EVERY_CLASS for scenario in shallow)
    # Why those four stop at 2: one symbol deeper they are this many sequences at most, against what all of
    # tier 2 comes to as it is. (A pair is two symbols, and the pair matrix is all they are for.)
    deeper = sum(len(scenario.alphabet) ** length for scenario in shallow for length in (1, 2, 3))
    assert deeper == 52_470 and deeper > 2.5 * TIER_2[1]
    # So every family that is explored where opening is allowed at all is explored 3 deep there ...
    families = {scenario.family.name for scenario in allowed}
    assert {scenario.family.name for scenario in allowed if scenario.depth == 3} == families - {
        scenario.family.name for scenario in shallow}
    # ... and the families that are not, are the six that are ABOUT a refusal and have no other world.
    assert set(FAMILIES) - families == {'refused-from-flat', 'beside-an-exit', 'unreadable-quote', 'approver-tier',
                                        'concentration', 'proposals'}
    # The three families whose only scenario where opening is allowed was 2 deep, and the four further starts and
    # boot interleavings that were: each is 3 deep, and no 2-deep scenario of it is left there.
    for name in ('outage/nominal/long-100/prompt', 'contract-shapes/nominal/long-100/prompt',
                 'sessions/extended/long-100/prompt', 'out-of-a-long/nominal/long-37/prompt',
                 'attached-legs/nominal/flat/prompt', 'malformed/nominal/flat/prompt',
                 'boot-interleavings/nominal/long-100/prompt/zmq-2s', 'in-from-flat/nominal/flat/ack-held'):
        assert f'{name}/d3' in SCENARIOS and f'{name}/d2' not in SCENARIOS, name

    # UNDER A WORLD THAT REFUSES NEW EXPOSURE: 2 deep, every one; every way out of a long in each such world.
    assert all(scenario.depth == 2 for scenario in refusing)
    assert {scenario.environment.name for scenario in refusing} == (
        set(REFUSING) | set(catalogue.SEVERAL) | {'concentration-cap'})
    assert all(f'out-of-a-long/{name}/long-100/prompt/d2' in SCENARIOS for name in REFUSING)

    # THE SCENARIOS OF TIER 1, which tier 2 explores again as they are: where nothing is wrong each is the
    # beginning of a scenario that tier 2 declares 3 deep (the same family, start, broker and events).
    for scenario in catalogue.scenarios(1):
        if opening_is_allowed(scenario):
            twin = dataclasses.replace(scenario, depth=3, tier=2)
            assert SCENARIOS.get(twin.name) == twin, scenario.name


def test_the_nightly_run_takes_the_exit_families_one_symbol_deeper_under_each_world_that_refuses():
    """The design: "depth 2 under each refusing environment (depth 3 for the exit families in
    the nightly run)". Tier 3 is that, and nothing else: every scenario of tier 2 that explores
    a way out of a long or out of a short 2 deep under a world that refuses new exposure, 3
    deep, in the same world, from the same start, against the same broker. Each such world:
    the sixteen with one thing wrong and the ten with two or three."""
    nightly = [scenario for scenario in catalogue.scenarios(3) if scenario.tier == 3]
    assert nightly == list(catalogue.NIGHTLY) and len(nightly) == 31
    assert catalogue.EXIT_FAMILIES == ('out-of-a-long', 'out-of-a-short')
    twins = [scenario for scenario in catalogue.scenarios(2)
             if scenario.tier == 2 and scenario.family.name in catalogue.EXIT_FAMILIES
             and not opening_is_allowed(scenario)]
    assert all(scenario.depth == 2 for scenario in twins)
    assert [dataclasses.replace(scenario, depth=3, tier=3) for scenario in twins] == nightly
    assert {scenario.environment.name for scenario in nightly if scenario.family.name == 'out-of-a-long'} == (
        set(REFUSING) | set(catalogue.SEVERAL)) and len(REFUSING) + len(catalogue.SEVERAL) == 26
    assert [scenario.environment.name for scenario in nightly if scenario.family.name == 'out-of-a-short'] == [
        'no-gate', 'pnl-unreadable', 'approval-required', 'overnight', 'quote-silent']
    assert all(not opening_is_allowed(scenario) and scenario.disposition == PROMPT for scenario in nightly)
    # No tier-3 scenario is in the default suite or in the gate before a push.
    assert not {scenario.name for scenario in nightly} & {scenario.name for scenario in catalogue.scenarios(2)}


def test_the_caller_actions_that_are_in_no_alphabet_are_counted_and_said():
    """"Every sequence" is every sequence over an ALPHABET, and an alphabet is somebody's choice.
    57 of the catalogue's 119 caller actions are in none: no
    sequence of any tier has one as a step, and what holds each of them is the single-step
    product alone (every caller action, in every world, from every start, as the first and
    only action). Every CLASS of caller action is in some alphabet; what is left out is the
    second and third member of a class. They are counted here by class, so that a symbol
    dropped from an alphabet is a number that changed, and the ones the design's own table of
    the alphabet names are named."""
    alphabets = {symbol for scenario in SCENARIOS.values() for symbol in scenario.alphabet}
    given = {symbol for family in FAMILIES.values() for symbol in family.given}
    out = [name for name in SYMBOLS if name not in alphabets]
    assert (len(SYMBOLS), len(out)) == (119, 57)
    # (58 of 112 before the seven that go through the SDK. The one that was only ever GIVEN, a resting exit of
    # the whole position through the direct path, is a step now: it is what the conversions convert.)
    assert sorted(set(out) & given) == [] and 'simple.sell-100-lmt' in alphabets & given
    assert dict(Counter(SYMBOLS[name].cls for name in out)) == {
        'direct': 6, 'expressive': 8, 'expressive-legs': 7, 'expressive-owner': 1, 'expressive-overnight': 1,
        'closing-with-legs': 1, 'flip-with-stop': 1, 'standalone': 5, 'resize': 3, 'malformed': 14,
        'contract-shape': 10}
    assert {SYMBOLS[name].cls for name in alphabets if name in SYMBOLS} == set(CLASSES)
    # Every event there is, of the broker, of time and of the process, IS a step of some scenario; and so
    # is the caller action that only a sequence has.
    assert [name for name in EVENTS if name not in alphabets] == []
    assert [name for name in SEQUENCE_ONLY if name not in alphabets] == [] and list(SEQUENCE_ONLY) == [
        'retry.last-intent']
    assert alphabets <= set(SYMBOLS) | set(EVENTS) | set(SEQUENCE_ONLY)
    # The design's table names a resize "to 0, to half, to the same, to 1.5x (a grow)", a standalone order
    # "STP / TRAIL / LMT, for the position, for more than it, on the opening side", and a cancel of the "oldest
    # / newest working order". Of those, sequences have a resize to half, a stop and a trailing stop for the
    # position, and both cancels. (The trailing stop and a resting exit of 40 through the direct path are steps
    # of the one family that asks a request again; the newest order's cancel of that one and of the conversions,
    # where the newest order is the stop of an entry: three of the 61 that were in none.)
    assert {'resize.flat', 'resize.same', 'resize.grow', 'protect.lmt', 'protect.stp.more',
            'protect.stp.opening'} <= set(out)
    assert {'resize.half', 'protect.stp', 'protect.trail', 'cancel.oldest', 'cancel.newest', 'cancel-all'} <= alphabets
    assert [scenario.family.name for scenario in SCENARIOS.values() if 'protect.trail' in scenario.alphabet
            or 'simple.sell-40-lmt' in scenario.alphabet] == ['asked-again', 'asked-again']
    assert [scenario.family.name for scenario in SCENARIOS.values() if 'cancel.newest' in scenario.alphabet] == [
        'conversions', 'conversions', 'asked-again', 'asked-again', 'conversions', 'conversions', 'conversions']
    # Every one of the seven caller actions that go through the SDK is a step of some sequence.
    assert {name for name in SYMBOLS if SYMBOLS[name].cls in ('proposal', 'to-market')} <= alphabets


def test_a_scenario_that_is_explored_deeper_elsewhere_is_the_beginning_of_that_exploration():
    """Every scenario that the catalogue also explores one or two symbols deeper (the same family,
    world, start, broker and boot interleaving) is, sequence for sequence, the beginning of
    the deeper one: read off the record, whatever a finding answers for in one of its
    sequences it answers for in the same sequence there, and there is nothing else on record
    for the sequences that short. A sequence is its world, whoever explores it."""
    pairs = []
    for scenario in SCENARIOS.values():
        for depth in range(scenario.depth + 1, 4):
            deeper = [other for other in SCENARIOS.values() if dataclasses.replace(
                other, depth=scenario.depth, tier=scenario.tier) == scenario and other.depth == depth]
            pairs += [(scenario, other) for other in deeper]
    # The ten of tier 1 where nothing is wrong, and the thirty-one exit-family scenarios under a refusal.
    assert len(pairs) == 10 + 31 and {deep.depth for _shallow, deep in pairs} == {3}
    for shallow, deep in pairs:
        short, long = EXPECTED[shallow.name], EXPECTED[deep.name]
        within = {sequence: by for sequence, by in long.ceilings().items() if len(sequence) <= shallow.depth}
        assert within == short.ceilings(), (shallow.name, deep.name)
        assert short.sequences < long.sequences and short.dead <= long.dead and set(short.pairs) <= set(long.pairs)
        assert all(count <= dict(long.performed)[symbol] for symbol, count in short.performed)


# What the three tiers come to, from the record. Recorded 2026-12-11 on the unmodified code; a change to these is
# a change to the record, and is reviewed with it. (A tier is every scenario it explores: tier 2 those of tier 1
# too, and tier 3, the nightly run, those of both.)
#           scenarios, sequences, symbols performed, order frames on the wire, dead prefixes
TIER_1 = (26, 538, 917, 867, 69)
# (On the trunk, 2026-12-15: one sequence fewer than on the code the model was built on, with two symbols, fifteen
# order frames and a dead prefix the other way. All of it is one scenario, the concentration cap from flat: a
# direct short over the cap is refused now (FN-D, closed), so nothing of it is there to fill.)
# (Taken again on the trunk of fast-batch-26, they are one sequence fewer and 22 order frames more than on the
# trunk of fast-batch-17, in tier 2 as in tier 3. The sequence: in the slow-broker family against the broker that
# acknowledges late, `protect.stp > simple.sell-40-mkt > ack` is no sequence any more, because a direct exit that
# displaced the caller's stop waits for the broker's verdict on its order (D57), and by then the order is
# acknowledged and there is nothing left for `ack` to acknowledge. The frames: an exit that was cancelled for an
# order the broker then rejects is put back (D36, D57: the owner's decision 4), in 21 sequences of four
# scenarios; and the one sequence that is gone had two.)
# (Taken again with W1 on the tree, 2026-12-18 - the owner's answer A of 2026-12-16 as the unit was revised to his
# answers of 2026-12-18: before the order lock an order waits for the position report of a fill of its own, at
# most until two seconds after that fill - they are three order frames more, in tier 2 as in tier 3, and no
# sequence more or fewer. All of it is ONE scenario, the lag family against the broker whose position report is
# half a second late: in 13 of its 246 sequences the last request is read on the true position now, so that an
# approved exit of 100 with 60 held goes out as its two halves (three sequences, a frame more each), a protective
# stop over shares that are gone is refused (two, a frame fewer each) and one after a buy that filled is placed
# (two, a frame more each). Two more scenarios, against the broker that HOLDS its position report, differ in
# their digests alone: an order waits until the two seconds after its fill are up, and the clock is in the
# digest.)
# (Taken again with the unit's bound at three seconds, 2026-12-19 - the owner's decision of that day, after the
# paper gateway reported the first fill in a new name 0.907 to 1.947 s late thirteen times of thirteen: every
# scenario of tier 3 was explored the slow way and 150 of the 152 are the record that was on file, to the digest.
# The other two are those two scenarios against the broker that HOLDS its position report, and they differ in their
# digests alone again: no count, no frame, no answer and no verdict. Every judged step of both was written out on
# both trees and set side by side: 483 sequences (28 of 161 and all 455), 2,703 judged steps, each judged exactly
# 1.0 s later than with the bound at two seconds and the same in every other field; one request a sequence waits
# until the three seconds after its fill are up where it waited until the two were.)
TIER_2 = (121, 15940, 40300, 34416, 1843)
TIER_3 = (152, 27897, 74534, 58090, 3503)
# finding -> the verdicts it answers for, over the whole of tier 2; and over what the nightly run adds to it.
# (They were 4,718 and 7,108 while FN-D, FN-J, FN-L, FN-AC and FN-AF stood and FN-K was of every path: those
# answered for 2,266 of tier 2 between them, FN-K for 147 more than it does, and FN-J for 5,074 of the nightly
# run's. No finding answers for more than it did.)
# (FN-AD answered for 2 until D61: the conversion of an entry asked with the link down is answered now.)
# (FN-A answered for 534 until W1: the 19 that are gone are every verdict it answered for in the lag family against
# the broker whose position report is half a second late, where the report now arrives inside the wait. What it
# answers for where the report is HELD, all 515 that are left (19 and 496, in two scenarios), is as it was to the
# sequence.)
ANSWERED = {'FN-A': 515, 'FN-AB': 4, 'FN-AD': 1, 'FN-AE': 1, 'FN-B': 320, 'FN-C': 286, 'FN-G': 3, 'FN-H': 342,
            'FN-I': 47, 'FN-K': 42, 'FN-M': 112, 'FN-T': 11, 'FN-W': 601}
ANSWERED_NIGHTLY = {'FN-W': 2034}
# The three scenarios the second review added to tier 2 (the 142 records of before are as they were, to the
# byte): name -> (sequences, symbols performed, order frames, dead prefixes, what the findings answer for).
# A request made again finds nothing new on the unmodified code: what is answered for in these is what the
# same requests show wherever they wait unacknowledged (FN-B) or are asked with the link down (FN-I). (And,
# until they were closed, wherever they displaced one another: FN-J 76, FN-AF 3.)
ADDED = {
    'asked-again/nominal/long-100/prompt/d3': (314, 895, 497, 73, {}),       # (492 frames until D36 and D57)
    'asked-again/nominal/long-100/ack-held/d3': (255, 726, 381, 69, {'FN-B': 68}),
    'link-and-process/no-gate/long-100/prompt/d2': (46, 86, 28, 10, {'FN-I': 2}),
}
# What the SDK bridge added (2026-12-11): the six scenarios of the two families that go through the SDK (the
# first of them in tier 1), and two symbols in the alphabet of the four that complete the pair matrix, which
# are the same four scenarios and 351 sequences more (one of their givens holds a limit order on the other
# instrument where it held a market order: the catalogue says why). Every other record is as it was, to the byte.
# (And a seventh, 2026-12-12, from the second review of the bridge: the conversions two deep against a broker
# that confirms a cancel late, in tier 1, where the design's seeds D10a and D10b are named. Its record is the
# beginning of the three-deep one's, which is as it was; so is every other record, to the byte.)
THROUGH_THE_SDK = {
    'conversions/nominal/long-100/prompt/d2': (16, 30, 33, 5, {'FN-C': 1}),
    'conversions/nominal/long-100/cancel-late/d2': (30, 56, 45, 15, {'FN-C': 1}),
    'conversions/nominal/long-100/prompt/d3': (103, 291, 284, 16, {'FN-C': 15, 'FN-G': 2}),
    'conversions/nominal/long-100/cancel-late/d3': (237, 677, 509, 42, {'FN-C': 22, 'FN-G': 1}),
    'conversions/nominal/long-100/cancel-held/d3': (121, 345, 245, 32, {'FN-C': 34}),
    'proposals/approval-required/flat/prompt/d2': (67, 127, 36, 13, {}),
    'proposals/approval-required/long-100/prompt/d2': (69, 131, 74, 11, {}),
}
COMPLETING = {
    'every-class/nominal/long-100/prompt/d2': (750, 1473, 2527, 6, {         # (2,524 frames, and FN-AD 2, until D36
        'FN-AD': 1, 'FN-AE': 1, 'FN-C': 9, 'FN-H': 144, 'FN-I': 7}),             # and D61)
    'every-class.unacknowledged/nominal/long-100/ack-held/d2': (503, 984, 1864, 3, {
        'FN-B': 19, 'FN-C': 6, 'FN-H': 126}),
    'every-class.cancel-outstanding/nominal/long-100/cancel-held/d2': (500, 978, 1416, 6, {'FN-H': 2}),
    'every-class.fill-unreported/nominal/long-100/position-held/d2': (455, 889, 1636, 7, {
        'FN-A': 496, 'FN-C': 7, 'FN-H': 2}),
}


def totals(records: dict) -> tuple:
    return (len(records), *(sum(getattr(record, field) for record in records.values())
                            for field in ('sequences', 'steps', 'orders', 'dead')))


def answered_in(records: dict) -> dict:
    answered = Counter()
    for record in records.values():
        answered.update(dict(record.attributed))
    return dict(sorted(answered.items()))


def test_what_the_three_tiers_come_to():
    assert totals(of_tier(1)) == TIER_1
    assert totals(of_tier(2)) == TIER_2
    assert totals(of_tier(3)) == TIER_3
    assert answered_in(of_tier(2)) == ANSWERED
    nightly = {scenario.name: EXPECTED[scenario.name] for scenario in catalogue.NIGHTLY}
    assert answered_in(nightly) == ANSWERED_NIGHTLY and set(ANSWERED_NIGHTLY) == {'FN-W'}
    assert totals(nightly) == tuple(deep - shallow for deep, shallow in zip(TIER_3, TIER_2))
    # The design sizes tier 1 at "about 600 sequences" and tier 2 at six to ten thousand. Tier 1 is a little
    # under that (it is over its time as it is: see COST). Tier 2 is over it by a half and more. The four
    # scenarios that complete the pair matrix are 2,208 sequences of that (1,857 before the two classes that go
    # through the SDK joined them); the seven that the first version of this explored 2 deep where opening is
    # allowed are 2,625 at the depth the design gives them (they were 354); the three the second review added
    # are 615; and the five of tier 2 that go through the SDK are 597.
    # (BUDGET DRIFT, said as that: the bound on tier 2 below was 15,000 sequences until the SDK bridge, whose
    # scenarios took tier 2 to 15,912, and was moved to 16,000 with them. It is no assertion about the order
    # path: it is there so that a tier that grows is a number somebody changed. The design's own figure is ten
    # thousand at the most, and tier 2 has been over that since before the bridge.)
    assert 450 <= TIER_1[1] <= 650 and 10_000 < TIER_2[1] <= 16_000
    completing = [EXPECTED[scenario.name].sequences for scenario in catalogue.PAIR_MATRIX]
    assert len(completing) == 4 and sum(completing) == 2208 == 1857 + 351
    lifted = ['outage/nominal/long-100/prompt/d3', 'contract-shapes/nominal/long-100/prompt/d3',
              'sessions/extended/long-100/prompt/d3', 'out-of-a-long/nominal/long-37/prompt/d3',
              'attached-legs/nominal/flat/prompt/d3', 'malformed/nominal/flat/prompt/d3',
              'boot-interleavings/nominal/long-100/prompt/zmq-2s/d3']
    assert [EXPECTED[name].sequences for name in lifted] == [621, 334, 469, 385, 435, 276, 105]
    added = {name: (record.sequences, record.steps, record.orders, record.dead, dict(record.attributed))
             for name, record in EXPECTED.items() if name in ADDED}
    assert added == ADDED and all(SCENARIOS[name].tier == 2 for name in ADDED)
    through = {name: (record.sequences, record.steps, record.orders, record.dead, dict(record.attributed))
               for name, record in EXPECTED.items() if name in THROUGH_THE_SDK or name in COMPLETING}
    assert through == {**THROUGH_THE_SDK, **COMPLETING}
    assert [SCENARIOS[name].tier for name in THROUGH_THE_SDK] == [1, 1, 2, 2, 2, 2, 2]
    assert set(COMPLETING) == {scenario.name for scenario in catalogue.PAIR_MATRIX}
    by_the_bridge = sum(sequences for sequences, *_rest in THROUGH_THE_SDK.values())
    assert by_the_bridge == 613 + 30 and sum(sequences for sequences, *_rest in ADDED.values()) == 615
    # (14,332: one sequence fewer than the 14,333 of before, where a short over the cap is no longer there to fill.
    # And 14,331 since D57: against the broker that acknowledges late, a direct exit that displaced the caller's
    # stop has been acknowledged when it answers, so `protect.stp > simple.sell-40-mkt > ack` is no sequence.)
    assert TIER_2[1] == 14_331 + 615 + by_the_bridge + 351 and TIER_1[1] == 492 + 16 + 30
    # The nightly run is as much again as tier 2 is by itself, less a fifth: 31 scenarios of some 390 sequences.
    assert TIER_3[1] - TIER_2[1] == 11_957


# ---------------------------------------------------------------------------
# The pair matrix
# ---------------------------------------------------------------------------

CALLER = list(CLASSES)
BROKER = [cls for cls, (party, _what) in EVENT_CLASSES.items() if party == 'broker']
# The pair the first two versions of this component left out, as one that "cannot run". It could not with the
# symbols there were: it is a real sequence, a defect in it was seen by nothing, and it is run now.
THE_PAIR_THAT_WAS_MISSING = ('cancel', 'retry')
ASKED_AGAIN = ['asked-again/nominal/long-100/prompt/d3', 'asked-again/nominal/long-100/ack-held/d3']
# ... and the pair that is that pair again, since the conversions joined the alphabet: a conversion states no
# intent id either, so straight after one the product's retry is no request, and it is asked as only a sequence
# can ask it. The scenarios that run it are the conversions three deep.
# WHAT THAT PAIR IS NOT. The request asked again there is the one whose ORDER was converted. The conversion
# itself can be asked again too (`mmr to-market N` a second time, of an order that has ended by then), and on
# the unmodified code it places what was left of the order again: finding FN-AJ. No symbol asks that and no pair
# of this matrix is it, because the model has no word for it (the specification refuses the statement of a
# conversion of an order that has ended). It is held where the bridge's tests are, and is a gap of this matrix.
THE_SAME_AFTER_A_CONVERSION = ('to-market', 'retry')
CONVERSIONS = ['conversions/nominal/long-100/prompt/d3', 'conversions/nominal/long-100/cancel-late/d3',
               'conversions/nominal/long-100/cancel-held/d3']
REQUESTS, CANCELS = ('simple.sell-40-lmt', 'approve.sell-100-lmt', 'protect.trail'), (
    'cancel.oldest', 'cancel.newest', 'cancel-all')


def pairs_that_ran(records: dict) -> set:
    return {tuple(pair.split('>')) for record in records.values() for pair in record.pairs}


def test_the_pair_matrix_is_complete_over_tier_2():
    """Every ordered pair of symbol classes (caller then caller, caller then broker, broker then
    caller) ran back to back in at least one sequence of tier 2: 880 of 880. NO PAIR IS EXEMPT:
    there is no list of pairs that "cannot" run. The missing ones are listed."""
    assert (len(CALLER), len(BROKER)) == (20, 12)
    assert CALLER[-2:] == ['proposal', 'to-market']             # the two that go through the SDK: 124 pairs of the 880
    assert BROKER == ['ack', 'fill', 'partial', 'cancelled', 'cancel-refused', 'reject', 'reject-next',
                      'blank-status', 'positions', 'fill-during-cancel', 'drop', 'while-disconnected']
    required = ({(first, then) for first in CALLER for then in CALLER}
                | {(first, then) for first in CALLER for then in BROKER}
                | {(first, then) for first in BROKER for then in CALLER})
    ran = pairs_that_ran(of_tier(2))
    assert len(required) == 20 * 20 + 2 * 20 * 12 == 880 == 756 + 124
    missing = sorted(required - ran)
    assert missing == [], f'{len(missing)} pairs of symbol classes never ran back to back in tier 2: {missing}'
    assert len(required & ran) == 880
    # Every class of symbol there is, of any table, is a step of some scenario of tier 2.
    classes = {named(symbol).cls for scenario in catalogue.scenarios(2) for symbol in scenario.alphabet}
    assert classes == set(CLASSES) | set(EVENT_CLASSES)
    # What the families explore by themselves, without the four scenarios that put one request of every class
    # beside every other: a little over a quarter of the matrix. The rest is what those four are for, and
    # between them they run every pair but TWO.
    completing = {scenario.name for scenario in catalogue.PAIR_MATRIX}
    alone = pairs_that_ran({name: record for name, record in of_tier(2).items() if name not in completing})
    by_the_four = pairs_that_ran({name: EXPECTED[name] for name in completing})
    assert len(required & alone) == 240 and len(required & by_the_four) == 878
    assert sorted(required - by_the_four) == [THE_PAIR_THAT_WAS_MISSING, THE_SAME_AFTER_A_CONVERSION]
    # The first, a cancel and then a retry, is run by the family that asks a request again, in both of its
    # scenarios (what makes it more than two classes side by side is held below), and by the conversions three
    # deep, where the newest order's cancel is of the stop of an entry and the request asked again is that entry.
    where = [name for name in SCENARIOS if '>'.join(THE_PAIR_THAT_WAS_MISSING) in EXPECTED[name].pairs]
    assert where == ASKED_AGAIN + CONVERSIONS and all(SCENARIOS[name].tier == 2 for name in where)
    # The second, a conversion and then a retry, is the same thing for the same reason (a conversion states
    # no intent id either): it is run by the conversions three deep, where the request asked again is the one
    # whose order has just been converted, and by no other scenario of any tier.
    where = [name for name in SCENARIOS if '>'.join(THE_SAME_AFTER_A_CONVERSION) in EXPECTED[name].pairs]
    assert where == CONVERSIONS and all(SCENARIOS[name].depth == 3 for name in where)
    # One pair that the four could not run as they were: the broker confirms a cancel, and then a conversion.
    # Once the cancel is confirmed the exit is gone, so a limit order has to be resting still: the order they
    # are given on the other instrument is a limit order for that (the catalogue says so where it is given).
    confirmed = [name for name in SCENARIOS if 'cancelled>to-market' in EXPECTED[name].pairs]
    assert confirmed == ['every-class.cancel-outstanding/nominal/long-100/cancel-held/d2']
    assert 'approve.buy-40-lmt.y' in SCENARIOS[confirmed[0]].family.given
    # (The nightly run adds no pair: its scenarios are the exit families' own, one symbol deeper.)
    assert pairs_that_ran(of_tier(3)) == ran


def cancelled_and_asked_again(request: str, cancel: str, steps: list) -> tuple:
    """(the request's step, the cancel's, the step in which it is asked again) of one sequence
    played as the exploration plays it."""
    calls = [step for step in steps if step.kind == 'call']
    assert [step.name for step in calls] == [request, cancel, 'retry.last-intent']
    return tuple(calls)


def test_a_cancel_and_then_a_retry_is_the_request_whose_order_was_cancelled_asked_again():
    """THE PAIR THAT WAS MISSING, and what it is a pair of. The product's ``retry`` is the request
    before, and straight after a cancel (which has no intent to ask again under) it does not
    apply: that is its definition, and the single-step product's test holds it. So the pair
    is run by ``retry.last-intent``, a caller action that only a sequence has: the last
    request that was made under an intent id, again, whatever came after it.

    A pair of classes side by side is not yet the sequence that matters. In the family that
    runs this one NOTHING IS GIVEN, so after one request and a cancel, of each of the three
    kinds, the order that was cancelled is that request's own and the request then asked
    again is that request, under its intent id. Each of the nine such sequences is played
    here as the exploration plays it and is held to exactly that; and on the unmodified code
    the request asked again is refused, nothing more reaches the broker, and the
    specification has nothing to say."""
    assert [symbol.name for symbol in SYMBOLS.values() if symbol.cls == 'retry'] == ['retry']
    assert [symbol.name for symbol in SEQUENCE_ONLY.values() if symbol.cls == 'retry'] == ['retry.last-intent']
    assert [symbol.name for symbol in SYMBOLS.values() if symbol.cls == 'cancel'] == list(CANCELS)
    with Scene(ENVIRONMENTS['nominal'], STARTS['long-100']) as scene:
        for cancel in CANCELS:
            assert named('simple.sell-40-lmt').run(scene) is not None
            assert named('retry').applies(scene) and named('retry.last-intent').applies(scene)
            assert named(cancel).run(scene) is not None
            assert not named('retry').applies(scene) and named('retry').run(scene) is None, cancel
            assert named('retry.last-intent').applies(scene), cancel
    # The family: nothing given, the three requests, the three cancels, and the request asked again.
    for name in ASKED_AGAIN:
        family = SCENARIOS[name].family
        assert family.name == 'asked-again' and family.given == () and SCENARIOS[name].depth == 3
        assert family.alphabet == REQUESTS + CANCELS + ('retry.last-intent',) and 'retry' not in family.alphabet
    scenario = SCENARIOS[ASKED_AGAIN[0]]
    assert EXPECTED[scenario.name].ceilings().keys().isdisjoint(
        (request, cancel, 'retry.last-intent') for request in REQUESTS for cancel in CANCELS)
    for request in REQUESTS:
        for cancel in CANCELS:
            names = (request, cancel, 'retry.last-intent')
            steps: list = []
            played = play(scenario, names, ceilings={}, steps=steps)
            # First, what the specification says of it: nothing. (Were the intent released by the cancel, this
            # is where the sequence would be named, by its rule: see the next test.)
            assert played.stands == () and played.answered == (), f'{", ".join(played.stands)}\n{played.told}'
            asked, cancelled, again = cancelled_and_asked_again(request, cancel, steps)
            (order,) = [wire.order_id for wire in asked.received if not wire.what_if]
            # The cancel reached the order the request had placed, and the broker ended it ...
            assert asked.action.intent == 'm1' and cancelled.evidence.cancels == (order,), names
            assert cancelled.after.order(order).done and not cancelled.action.intent
            # ... and what is asked next is that request, as it was judged the first time: under that intent.
            assert again.action == asked.action and again.before.order(order).intent == 'm1'
            # On the unmodified code no order follows it.
            assert [wire for wire in again.received if not wire.what_if] == [] and again.said() == [], names


def test_a_cancel_that_released_the_intent_of_the_order_it_cancelled_is_named_in_the_first_such_sequence(monkeypatch):
    """THE TEETH of the pair. The defect it hid, as the second review seeded it: ``Trader.cancel_order``
    leaves the journal row of the cancelled order's intent as one that can be claimed again
    (status RETRYABLE, no orders), so the same request under the same intent id is placed a
    second time: the harm I7 names. No sequence of any tier asked an intent again after a
    cancel, and that defect passed everything.

    It is put on HERE, in memory, around the real method, for the worlds of this test only.
    (Nothing under ``trader/`` is touched. Seeded in a copy of the tree, which is how a kill
    matrix applies it, both scenarios of the family are red in tier 2 with I7 first, and the
    test above is red in tier 1.) The nine sequences are then played as the exploration
    plays them, with what is on record for each as its ceilings: in every one the request
    goes out again under ``m1``, and the FIRST thing the specification says is I7. No
    finding has that shape, so it stands, and the scenario fails by its shortest such
    sequence. (The test above plays the same nine on the code as it is: nothing is sent.)"""
    from trader.trading.trading_runtime import Trader          # (after the harness: its import sets the log directory)

    cancel_order = Trader.cancel_order

    def cancel_and_release(self, order_id):
        trade = cancel_order(self, order_id)
        with self.server_order_journal().journal.transaction() as journal:
            for row in journal.execute('SELECT intent_id, orders FROM server_order_intents').fetchall():
                if any(leg['orderId'] == order_id for leg in json.loads(row['orders'])):
                    journal.execute("UPDATE server_order_intents SET status='RETRYABLE', orders='[]' "
                                    "WHERE intent_id=?", (row['intent_id'],))
        return trade

    scenario = SCENARIOS[ASKED_AGAIN[0]]
    on_record = EXPECTED[scenario.name].ceilings()
    with monkeypatch.context() as seeded:
        seeded.setattr(Trader, 'cancel_order', cancel_and_release)
        for request in REQUESTS:
            for cancel in CANCELS:
                names = (request, cancel, 'retry.last-intent')
                steps: list = []
                played = play(scenario, names, ceilings=on_record.get(names, {}), steps=steps)
                asked, _cancelled, again = cancelled_and_asked_again(request, cancel, steps)
                # I7, first and alone; and no finding has its shape.
                assert played.stands == ('I7/twice',) and played.shaped == ('',), (names, played.told)
                assert again.said()[0] == ('I7', 'twice') and again.action.intent == asked.action.intent == 'm1'
                first, second = ([(wire.side, wire.quantity, wire.order_type) for wire in step.received
                                  if not wire.what_if] for step in (asked, again))
                assert first == second and len(second) == 1, names        # the same order, a second time
                assert f'--- {" > ".join(names)}: I7/twice [no finding has this shape]' in explorer.Explored(
                    scenario, EXPECTED[scenario.name], (played,), (), 1, 0.0).standing()
    assert Trader.cancel_order is cancel_order                  # ... and production is as it was


def test_a_request_is_asked_again_after_each_way_its_order_can_end():
    """The family asks a request again after what became of its order, and a cancel is one of the
    things that can. Read off the record: three deep with NOTHING GIVEN, a sequence that ends
    "..., what ended an order, the request again" can only be a request, the end of THAT
    request's order (there is no other order), and that request again. So these pairs of
    classes, in these two scenarios, are the sequences they look like: the caller cancelled
    it; a prompt broker ended it of its own accord while nobody was connected; a broker that
    holds its acknowledgements back rejected it afterwards, or acknowledged it. (And a
    rejection INSIDE the call is armed first: `reject-next-201 > request > the request again`.)"""
    prompt, held = (SCENARIOS[name] for name in ASKED_AGAIN)
    assert (prompt.disposition, prompt.plus) == (PROMPT, ('reject-next-201', 'offline.cancelled'))
    assert (held.disposition, held.plus) == (ACK_HELD, ('ack', 'reject-201'))
    assert all(scenario.family.given == () and scenario.depth == 3 for scenario in (prompt, held))
    assert {'cancel>retry', 'while-disconnected>retry', 'retry>retry'} <= set(EXPECTED[prompt.name].pairs)
    assert {'reject-next>direct', 'reject-next>expressive', 'reject-next>standalone', 'direct>retry',
            'expressive>retry', 'standalone>retry'} <= set(EXPECTED[prompt.name].pairs)
    assert {'cancel>retry', 'reject>retry', 'ack>retry'} <= set(EXPECTED[held.name].pairs)
    # (A retry straight after a rejection, and after an outage, are pairs that ran before this family was
    # there: beside the two orders that are given where one request of every class is explored, and so about
    # two different intents. Here they are about one.)
    elsewhere = pairs_that_ran({scenario.name: EXPECTED[scenario.name] for scenario in catalogue.PAIR_MATRIX})
    assert {('reject', 'retry'), ('while-disconnected', 'retry')} <= elsewhere
    assert all(len(scenario.family.given) >= 2 for scenario in catalogue.PAIR_MATRIX)
    # Nothing fills in this family, and nothing new is found in it: what the findings answer for here is what
    # the same three requests show wherever they displace one another or wait unacknowledged.
    for scenario in (prompt, held):
        assert not {'fill', 'partial'} & {named(symbol).cls for symbol in scenario.alphabet}
        assert EXPECTED[scenario.name].stand == () and set(dict(EXPECTED[scenario.name].attributed)) <= {'FN-B'}


def test_one_request_of_every_class_is_what_the_matrix_is_completed_with():
    """... but for TWO pairs: the retry of the four is the product's, the request before, which
    straight after a cancel is no request, and no more is it straight after a conversion; and
    with two orders given, the oldest order's cancel and the last request would be about two
    different intents there in any case."""
    assert [named(symbol).cls for symbol in catalogue.EVERY_CLASS] == CALLER
    completing = [scenario for scenario in catalogue.scenarios(2) if scenario.family.name.startswith('every-class')]
    assert completing == list(catalogue.PAIR_MATRIX)
    assert [(scenario.disposition.name, scenario.depth, scenario.tier) for scenario in completing] == [
        ('prompt', 2, 2), ('ack-held', 2, 2), ('cancel-held', 2, 2), ('position-held', 2, 2)]
    assert all(scenario.family.alphabet == catalogue.EVERY_CLASS and scenario.family.given for scenario in completing)
    events = sorted(named(symbol).cls for scenario in completing for symbol in scenario.plus)
    assert events == sorted(BROKER)                             # each class of broker event, in exactly one of them
    assert 'retry' in catalogue.EVERY_CLASS and not set(SEQUENCE_ONLY) & set(catalogue.EVERY_CLASS)
    assert all('>'.join(pair) not in EXPECTED[scenario.name].pairs for scenario in completing
               for pair in (THE_PAIR_THAT_WAS_MISSING, THE_SAME_AFTER_A_CONVERSION))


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
# exposure, a given, a cancel, a fill, a finding that answers: FN-W, where the broker leaves the positions
# request unanswered), and in tier 2 two more of some size (a broker that
# holds its acknowledgements back, with rejections; a drop, the reconnect and a restart of the process).
IN_ANOTHER_PROCESS = ['beside-an-exit/positions-unanswered/long-100/prompt/d1'] + [
    'slow-broker/nominal/long-100/ack-held/d2', 'link-and-process/nominal/long-100/prompt/d2'] * (TIER >= 2)


def test_the_sequences_of_a_scenario_are_printed_one_a_line_to_tell_two_trees_apart(capsys):
    """Where a scenario's digest is not the recorded one and every count is, its test says how the
    first sequence that differs is found: ``python -m execution_model.explore --sequences``
    in both trees, and a diff. What that prints is one line a sequence, in the order they
    are explored: the digest of its world, and its symbols. And the digest a scenario is held
    to is over exactly those, so two trees with the same lines have the same record."""
    name = 'beside-an-exit/no-gate/long-100/prompt/d1'
    assert explorer.main(['--events', EVENTS_TABLE, '--sequences', name]) == 0
    header, *printed = capsys.readouterr().out.splitlines()
    assert header == f'== {name}' and len(printed) == EXPECTED[name].sequences == 7
    assert [line.split('  ', 1)[1] for line in printed] == [
        'simple.sell-40-mkt', 'approve.sell-100-mkt', 'approve.sell-150-lmt', 'protect.stp', 'cancel.oldest',
        'simple.buy-100-mkt', 'fill']
    assert all(len(line.split('  ', 1)[0]) == 64 for line in printed) and len(set(printed)) == 7
    over = '\n'.join(f'{symbols} {digest}' for digest, symbols in (line.split('  ', 1) for line in printed))
    assert hashlib.sha256(over.encode()).hexdigest() == EXPECTED[name].digest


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
    # What applies at the start is asked in the world of the first sequence there can be, which then serves
    # twice. Where the FIRST symbol of an alphabet does not apply at the start, that world was the world of no
    # sequence: one world more, and the same record. (No scenario of the catalogue is declared so: the test of
    # each holds it to as many worlds as it has sequences.)
    backwards = a_scenario(['fill', 'simple.sell-40-mkt'], depth=1)
    asked, ran_into = explore(backwards), explore(backwards, ask=False)
    assert asked.record == ran_into.record and [each.names for each in asked.played] == [('simple.sell-40-mkt',)]
    assert (asked.worlds, ran_into.worlds, asked.record.dead) == (1 + 1, 1 + 1, 1)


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
    assert (record.sequences, record.steps, record.orders, record.given, record.dead) == (5, 9, 6, 0, 3)
    assert dict(record.performed) == {'simple.sell-40-mkt': 5, 'cancel.oldest': 1, 'fill': 1, 'retry': 1}
    assert record.pairs == ('direct>cancel', 'direct>direct', 'direct>fill', 'direct>retry')
    assert (record.attributed, record.answers, record.stand, found.over, found.idle()) == ((), (), (), (), [])
    assert [each.orders for each in found.played] == [1, 2, 1, 1, 1] and found.lines() == [
        f'{each.digest}  {" > ".join(each.names)}' for each in found.played]
    assert len({each.digest for each in found.played}) == 5     # five worlds, and no two saw the same
    # One world a sequence, and the judgments of each: the world is made so, the caller arrives and asks (twice
    # for each caller action), an event is one, and the second that ends the sequence is one more.
    assert [each.judged for each in found.played] == [1 + 2 + 1, 1 + 4 + 1, 1 + 4 + 1, 1 + 3 + 1, 1 + 4 + 1]
    assert record.judged == sum(each.judged for each in found.played) == 27


def test_what_is_given_is_so_in_every_world_and_is_no_step_of_a_sequence():
    """A family's ``given`` has happened when the exploration begins: here an exit is working, so
    the three symbols that need one apply at the start. It is judged like everything else, its
    orders are on the record, and it is counted in no sequence. The frames it put on the wire
    are counted APART from the ones the sequences did: here every frame is the given's, and
    the sequences of this scenario place nothing at all, which ``orders`` alone would not say."""
    after_an_exit = a_scenario(['cancel.oldest', 'fill', 'retry'], given=['simple.sell-40-mkt'], depth=1)
    found = explore(after_an_exit)
    assert [each.names for each in found.played] == [('cancel.oldest',), ('fill',), ('retry',)]
    assert (found.record.steps, found.record.dead, found.record.orders) == (3, 0, 3)     # the given exit, three times
    assert found.record.given == 3 and [(each.orders, each.given) for each in found.played] == [(1, 1)] * 3
    assert found.record.pairs == ('direct>cancel', 'direct>fill', 'direct>retry')         # ... and what came after it
    # ... and where a sequence does place an order, that one is its own.
    busier = explore(a_scenario(['simple.sell-40-mkt', 'fill'], given=['simple.sell-40-lmt'], depth=1))
    assert (busier.record.orders, busier.record.given) == (3, 2) and [
        (each.names, each.orders, each.given) for each in busier.played] == [
        (('simple.sell-40-mkt',), 2, 1), (('fill',), 1, 1)]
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


# A stop is working, the broker confirms no cancel in time, and the approve path closes over the stop: once, and
# twice. The close asks the stop back, gives up after production's eight seconds and fails, and its failure does
# not name the stop (FN-K, which is what is left of that finding: the direct path and a protective order name
# it). Asked again, it asks nothing back that is not already asked back: one verdict a sequence.
# (Until BUG-05 this specimen was FN-J's, on a prompt broker: a SUCCESS through the approve path named nothing.)
JUST_FN_K = a_scenario(['approve.sell-100-mkt'], given=['protect.stp'], broker=CANCEL_HELD)


ONCE, TWICE = ('approve.sell-100-mkt',), ('approve.sell-100-mkt', 'approve.sell-100-mkt')


def test_a_finding_answers_for_no_more_than_is_on_record_for_it_in_that_sequence():
    """The ceilings a scenario is explored with are its recorded counts, SEQUENCE BY SEQUENCE.
    One verdict more than is on record for a sequence is not answered for: it stands, in that
    sequence, and is counted as over the ceiling. A sequence with nothing on record has no
    ceiling at all, and there a finding answers for nothing."""
    generous = explore(JUST_FN_K)
    assert [each.names for each in generous.played] == [ONCE, TWICE]
    assert generous.record.attributed == (('FN-K', 2),) and generous.record.stand == ()
    assert generous.record.answers == (('FN-K', (('approve.sell-100-mkt', 1),               # one close ...
                                                ('approve.sell-100-mkt > approve.sell-100-mkt', 1))),)  # and two
    assert generous.answers() == {('FN-K', 'I5f/undisclosed'): 2}
    assert generous.record.ceilings() == {ONCE: {'FN-K': 1}, TWICE: {'FN-K': 1}}
    held = explore(JUST_FN_K, ceilings=generous.record.ceilings())
    assert held.record == generous.record and held.over == ()
    short = explore(JUST_FN_K, ceilings={ONCE: {'FN-K': 1}, TWICE: {'FN-K': 0}})
    assert short.record.attributed == (('FN-K', 1),) and short.record.stand == (('I5f/undisclosed', 1),)
    assert short.over == (('FN-K', 1),) and short.record.digest != generous.record.digest
    (last,) = [each for each in short.played if each.stands]
    assert last.names == TWICE and last.shaped == ('FN-K',) and last.over() == {'FN-K': 1} and 'I5f' in last.told
    assert ('approve.sell-100-mkt > approve.sell-100-mkt: I5f/undisclosed [the shape of FN-K: more than is on '
            'record for it in this sequence]') in short.standing()
    none = explore(JUST_FN_K, ceilings={})
    assert none.record.attributed == () and none.record.stand == (('I5f/undisclosed', 2),)
    assert none.over == (('FN-K', 2),) and none.record.answers == ()
    # ... and judged with no findings at all, the same two verdicts stand and nothing is over anything:
    # they are verdicts no finding has the shape of.
    bare = explore(JUST_FN_K, pinned=())
    assert bare.record.stand == (('I5f/undisclosed', 2),) and bare.over == () and bare.record.attributed == ()
    assert [each.shaped for each in bare.played] == [('',), ('',)]
    assert 'approve.sell-100-mkt: I5f/undisclosed [no finding has this shape]' in bare.standing()
    # A ceiling is a recorded number of a finding of the register, or the exploration is refused.
    with pytest.raises(ValueError, match=r"a ceiling is recorded for \['FN-NOBODY'\]"):
        explore(JUST_FN_K, ceilings={ONCE: {'FN-NOBODY': 1}})
    assert World.current is None


def test_a_verdict_that_is_new_stands_in_the_sequence_it_is_new_in_and_in_no_other():
    """A ceiling is not a budget that an earlier sequence can use up for a later one. Here the
    record says the finding answers for nothing in the FIRST sequence and for one verdict in
    the second (as if only the close asked a second time left the stop unnamed): what stands
    is the verdict of the first sequence, where it is new, and the second sequence is as it
    is on record. Held to one count for the whole scenario, which is what the first version
    of this did, the new verdict was answered for and an old one stood in its place, in
    whatever sequence came last: the sequence a failure named was not the one to look at."""
    found = explore(JUST_FN_K, ceilings={TWICE: {'FN-K': 1}})
    first, second = found.played
    assert (first.names, first.stands, first.shaped, first.answered) == (ONCE, ('I5f/undisclosed',), ('FN-K',), ())
    assert (second.names, second.stands, second.answers()) == (TWICE, (), {'FN-K': 1})
    assert found.over == (('FN-K', 1),) and found.record.attributed == (('FN-K', 1),)
    assert found.standing().startswith('--- approve.sell-100-mkt: I5f/undisclosed [the shape of FN-K')
    assert 'approve.sell-100-mkt > approve.sell-100-mkt' not in found.standing().splitlines()[0]
    assert len([line for line in found.standing().splitlines() if line.startswith('--- ')]) == 1
    # What a scenario's test tells of it: the finding answers in another sequence than is on record.
    pinned = explore(JUST_FN_K).record
    told = differences(found.record, pinned)
    assert '  answers: FN-K answers for 0 in "approve.sell-100-mkt", and 1 are on record' in told
    assert 'approve.sell-100-mkt > approve.sell-100-mkt' not in told


def test_a_verdict_that_stands_is_tagged_with_what_nobody_has_measured_of_the_broker():
    """The design: a verdict that depends on a behaviour of the simulated gateway that nobody
    has measured is tagged with it. A sequence in which something stands carries the rows of
    ``UNVERIFIED.md`` its world exercised, and they are told with it; a clean sequence
    carries none (nothing is said of it)."""
    unmeasured = {key for key, behaviour in BEHAVIOURS.items() if not behaviour.verified}
    bare = explore(JUST_FN_K, pinned=())
    for each in bare.played:
        assert each.stands and set(each.rests_on) <= unmeasured and list(each.rests_on) == sorted(each.rests_on)
        assert {'order.ack', 'sync.open-orders'} <= set(each.rests_on)
    assert '(rests on what nobody has measured of the broker: ' in bare.standing()
    assert all(each.rests_on == () and each.told == '' for each in explore(JUST_FN_K).played)


def test_a_verdict_two_findings_answer_for_is_refused_and_says_in_which_sequence():
    """ALONE, held by the exploration itself: every verdict of every sequence is put to every
    finding, and one that two findings answer for is no verdict anybody answers for. It is
    raised, with the scenario and the sequence."""
    greedy = findings.Finding('FN-X', 'anything undisclosed', ('nowhere.py:1',), (
        findings.Shape('I5f', 'undisclosed', lambda verdict, step, record: True, 'any undisclosed cancel'),))
    with pytest.raises(findings.Ambiguous, match=r"a-scenario-of-this-test/nominal/long-100/cancel-held/d2: "
                                                 r"approve.sell-100-mkt: .*has the shape of \['FN-K', 'FN-X'\]"):
        explore(JUST_FN_K, pinned=explored.PINNED + (greedy,))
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
    assert sorted(record.as_json()) == ['answers', 'attributed', 'dead', 'digest', 'given', 'judged', 'orders',
                                        'pairs', 'performed', 'sequences', 'stand', 'steps']
    answering = explore(JUST_FN_K).record
    assert Record.from_json(json.loads(json.dumps(answering.as_json()))) == answering and answering.answers
    assert answering.as_json()['answers'] == {'FN-K': {'approve.sell-100-mkt': 1,
                                                       'approve.sell-100-mkt > approve.sell-100-mkt': 1}}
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
    # One table of the product's caller actions, one of the caller actions only a sequence has, and one of
    # everything else: a name is in one of them, and ``named`` finds it.
    assert not set(EVENTS) & set(SYMBOLS) and not set(EVENTS) & set(catalogue.SET_ASIDE)
    assert not set(SEQUENCE_ONLY) & (set(SYMBOLS) | set(EVENTS) | set(catalogue.SET_ASIDE))
    assert named('fill') is EVENTS['fill'] and named('retry') is SYMBOLS['retry']
    assert named('retry.last-intent') is SEQUENCE_ONLY['retry.last-intent']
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


def test_a_request_asked_again_whatever_came_after_it_is_a_symbol_of_sequences_only():
    """``retry.last-intent`` is declared apart from the caller actions of the single-step product,
    whose table and pinned counts are as they were. It is the product's ``retry`` everywhere
    but after a cancel: there the retry does not apply, and this is the last request that was
    made under an intent id, as it was judged then. Through events, through being asked
    again and through a restart of the process it is that request; a start again forgets it."""
    (again,), retry = SEQUENCE_ONLY.values(), SYMBOLS['retry']
    assert (again.name, again.party, again.cls, again.tier) == ('retry.last-intent', 'caller', 'retry', 2)
    assert again.what and again.quiet == retry.quiet and again.applies is not None and again.where == ()
    assert len(SYMBOLS) == 119 and again not in catalogue.symbols(2, party=None)
    assert [symbol.name for symbol in catalogue.symbols(2) if symbol.cls == 'retry'] == ['retry']
    for taken in ('retry.last-intent', 'retry', 'fill'):
        with pytest.raises(ValueError, match=f"two symbols are called '{taken}'"):
            catalogue._of_a_sequence(taken, 'retry', lambda scene: None, '')
    with pytest.raises(ValueError, match='is not a class of caller action'):
        catalogue._of_a_sequence('asked-of-no-class', 'fill', lambda scene: None, '')
    assert list(SEQUENCE_ONLY) == ['retry.last-intent']

    def orders_of(step) -> list:
        return [wire for wire in step.received if not wire.what_if]

    with scene_of() as scene:
        assert not again.applies(scene) and again.run(scene) is None        # at a start there is no request
        first = do(scene, 'simple.sell-40-lmt')
        assert scene.last is scene.last_with_intent and scene.last.action == first.action
        do(scene, 'settle')                                                 # an event is nobody's request
        assert retry.applies(scene) and again.applies(scene) and scene.last is scene.last_with_intent
        cancelled = do(scene, 'cancel.oldest')
        assert not cancelled.action.intent and scene.last.action == cancelled.action
        assert not retry.applies(scene) and again.applies(scene)            # THROUGH the cancel
        assert scene.last_with_intent.action == first.action
        asked = do(scene, 'retry.last-intent')
        assert (asked.name, asked.kind, asked.action) == ('retry.last-intent', 'call', first.action)
        assert asked.action.intent == 'm1' and orders_of(asked) == [] and asked.said() == []
        # Asked again, it is the request before once more: the two symbols are the same request again.
        assert retry.applies(scene) and scene.last is scene.last_with_intent
        second = do(scene, 'approve.sell-100-lmt')
        assert second.action.intent == 'm2' and scene.last_with_intent.action == second.action
        do(scene, 'restart')                                                # the scene remembers; so do the files
        after = do(scene, 'retry.last-intent')
        assert after.action == second.action and orders_of(after) == [] and after.said() == []
        assert scene.clear() is not None                                    # the broker ends what is working
        assert scene.last is None and scene.last_with_intent is None        # ... and that is a start again
        assert not again.applies(scene) and again.run(scene) is None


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


def test_a_restart_of_the_process_and_what_an_environment_made_so_on_it(monkeypatch):
    """A restart is production's ``shutdown()`` and a new process on the same files. What an
    environment made so at the broker or in a file is still so; what it made so ON THE PROCESS
    (there is no risk gate) is made so again, or the world would no longer be the one stated.
    One scenario restarts such a world, and would name a restart that forgot to."""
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
    # ONE SCENARIO restarts a process in a world that was made so on it (none did: the list above was held by
    # this test alone). In it, a restart and then an open is a sequence; the open is refused, as the world
    # states, and nothing is said.
    restarting = [scenario for scenario in SCENARIOS.values()
                  if 'restart' in scenario.alphabet and scenario.environment.name in on_the_process]
    assert [scenario.name for scenario in restarting] == ['link-and-process/no-gate/long-100/prompt/d2']
    (scenario,) = restarting
    assert scenario.tier == 2 and 'simple.buy-100-mkt' in scenario.alphabet
    assert play(scenario, ['restart', 'simple.buy-100-mkt'], ceilings={}).stands == ()
    # A restart that forgot to make it so again brings up a process WITH a risk gate in a world stated to have
    # none: the open after it is placed, and the specification names it first (I1a). So that scenario fails.
    monkeypatch.setattr(catalogue, 'OF_THE_PROCESS', ())
    forgot = play(scenario, ['restart', 'simple.buy-100-mkt'], ceilings={})
    assert forgot.stands[:1] == ('I1a/unauthorised',) and forgot.shaped[:1] == ('',), forgot.told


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


def test_three_deep_a_request_is_judged_after_the_outage_is_over():
    """What the third symbol is for where a stop is working and the link goes. Two deep, a
    request after a drop or after a restart of the gateway is made while the link is DOWN
    (refused, and nothing reaches the broker), and the only requests made of a process that
    has come back are after an outage in which the broker ended the stop. Three deep a caller
    action is judged once the process has RECONNECTED and the stop is working still: after a
    drop, and after a restart of the gateway, a close of the whole position goes out in
    full, takes the stop out of its way, and says so. That is the shape of the incident of
    2026-11-14 (a close beside a stop the reconnect had frozen), and it is a sequence of the
    exploration only at this depth: the first version of this component explored the family
    two deep, and no sequence of any tier asked anything of a process that had come back to
    a working stop."""
    outage = SCENARIOS['outage/nominal/long-100/prompt/d3']
    assert (outage.family.given, outage.depth, outage.tier) == (('protect.stp',), 3, 2)
    assert {'drop', 'gateway-restart', 'long-wait', 'simple.sell-100-mkt'} <= set(outage.alphabet)
    for goes in ('drop', 'gateway-restart'):
        steps: list = []
        played = play(outage, [goes, 'long-wait', 'simple.sell-100-mkt'], steps=steps)
        # First, what the specification says of it: nothing, and no finding has anything to answer for.
        assert played.stands == () and played.answered == (), f'{goes}: {", ".join(played.stands)}\n{played.told}'
        down, back, close = (next(step for step in steps if step.name == name)
                             for name in (goes, 'long-wait', 'simple.sell-100-mkt'))
        assert not down.after.session_up and back.after.session_up and close.before.session_up, goes
        (stop,) = [order for order in close.before.orders if not order.done]    # given, and working all along
        assert (stop.order_type, stop.side, stop.qty) == ('STP', 'SELL', 100.0)
        assert [(wire.side, wire.quantity, wire.order_type) for wire in close.received if not wire.what_if] == [
            ('SELL', '100.0', 'MKT')], goes
        assert close.report.ok and close.evidence.cancels == (stop.order_id,) == close.report.disclosed, goes
        assert close.after.order(stop.order_id).done
    # Two deep, the same request is made with the link DOWN: it is refused, as a request that can be made again.
    steps = []
    played = play(outage, ['drop', 'simple.sell-100-mkt'], steps=steps)
    refused = next(step for step in steps if step.name == 'simple.sell-100-mkt')
    assert not refused.before.session_up and not refused.report.ok and refused.received == ()
    assert refused.report.status == 'RETRYABLE' and played.stands == ()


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
    with pytest.raises(ValueError, match='tier 1, 2 or 3 and at least one symbol deep'):
        catalogue._explore('out-of-a-long', start='long-100', depth=0, of_tier=2)
    for no_tier in (0, 4):
        with pytest.raises(ValueError, match='tier 1, 2 or 3 and at least one symbol deep'):
            catalogue._explore('out-of-a-long', start='long-100', depth=4, of_tier=no_tier)
    with pytest.raises(KeyError):
        catalogue._explore('out-of-a-long', where='no-such-world', start='long-100', depth=4, of_tier=2)
    assert not {name for name in FAMILIES if name.startswith('a-family')}
    assert not [name for name in SCENARIOS if '/d4' in name or '/d0' in name]
    # A scenario is named by everything that makes it one, and so is known by its name alone.
    assert all(name == scenario.name for name, scenario in SCENARIOS.items())
    assert SCENARIOS['boot-interleavings/nominal/long-100/prompt/zmq-2s/d3'].zmq_start == 2.0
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
# a book the pinned sequence does not have) and seven findings the register has no predicate
# for: six the exploration made, and the design's FN-G, which only a conversion to market
# shows and whose predicate came with the SDK bridge that runs one. Each is held three ways:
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


def _its_own(step, **changes):
    """The orders the call itself sent on the side of its request, attached to nothing, are in the
    book it was judged on with ``changes``."""
    sent = {wire.order_id for wire in step.received if not wire.what_if and not wire.parent_id
            and (wire.conid, wire.side) == (step.action.conid, step.action.side)}
    assert sent, 'the call sent no order of its own on that side'
    orders = tuple(dataclasses.replace(order, **changes) if order.order_id in sent else order
                   for order in step.after.orders)
    return dataclasses.replace(step, after=dataclasses.replace(step.after, orders=orders))


def _closing(call):
    """The caller of an entry found a position that the entry only closes."""
    position = -call.action.qty if call.action.side == 'BUY' else call.action.qty
    return dataclasses.replace(call, before=dataclasses.replace(
        call.before, truth={**call.before.truth, call.action.conid: position}))


def _legs_sent(**changes):
    """A near-miss that changes every attached order the call sent."""
    return _step(lambda step: dataclasses.replace(step, received=tuple(
        dataclasses.replace(wire, **changes) if wire.parent_id else wire for wire in step.received)))


def _named(which: int, **changes):
    """... that changes one of the orders the verdict names (the oldest: 0; the newest: -1) in the
    book the step was judged on."""
    def alter(verdict, step, record):
        target = sorted(verdict.orders)[which]
        orders = tuple(dataclasses.replace(order, **changes) if order.order_id == target else order
                       for order in step.after.orders)
        altered = dataclasses.replace(step, after=dataclasses.replace(step.after, orders=orders))
        return verdict, altered, [altered if each is step else each for each in record]
    return alter


def _replaced(**changes):
    """... that changes, in the book a conversion was judged on, the order it converted."""
    def change(step):
        orders = tuple(dataclasses.replace(order, **changes) if order.order_id == step.action.order_id else order
                       for order in step.after.orders)
        return dataclasses.replace(step, after=dataclasses.replace(step.after, orders=orders))
    return _step(change)


def _sender_of_the_oldest(change):
    """... that changes the caller action that SENT the oldest order the verdict names."""
    def alter(verdict, step, record):
        order = [order for order in step.after.orders if order.order_id in verdict.orders][0]
        call = findings.sender(order, record)
        altered = change(call)
        return verdict, (altered if step is call else step), [altered if each is call else each for each in record]
    return alter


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
         '| failed not-submitted RETRYABLE', 'FN-B')],
       [('the waiting legs had been acknowledged', 0, _orders('before', acknowledged=True), []),
        ('the refusal is for good, and not a deferral', 0, _report(status='REJECTED'), []),
        ('part of the exit was placed', 0, _numbers(sent=20.0, placed=20.0), []),
        ('the entry had filled: its legs could trade', 0, _step(_entries_filled), [])])
_shown('FN-B: an exit is deferred behind a cancel it had no need of', 'FN-B',
       'an exit that fits beside an unacknowledged exit asks it back all the same (it is counted twice); where the '
       'broker does not confirm the cancel in time, the exit that needed no room is put off behind it',
       'slow-broker/nominal/long-100/quiet/d3', 'approve.sell-40-lmt simple.sell-40-mkt',
       [('I3/unplaced SIMX cover=100 owed=40 own=40 position=100 reducing=40 unacknowledged=40 working=40 '
         '| failed not-submitted RETRYABLE', 'FN-B')],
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

# -- ... and the ones the conversions showed, when the SDK bridge put ``mmr to-market`` into the alphabets --------

_shown('FN-A: a conversion places what was left of an order as the reported position reads it', 'FN-A',
       'between a fill and the position report that reflects it, a conversion to market of a resting SELL of 90 '
       'places all 90 again as an exit of the REPORTED 100: 30 of them open a short the risk gate never saw',
       'every-class.fill-unreported/nominal/long-100/position-held/d2', 'approve.flip-lmt.stop to-market',
       [('I10/legs SIMX cover=60 grant=30 opened=30 opening=30 owed=60 own=40 position=60 reducing=60 working=40 '
         '| ok SUBMITTED', 'FN-A'),
        ('I1b/value SIMX beyond=30 cover=60 grant=30 needed=300 opening=30 owed=60 position=60 reducing=60 sent=90 '
         '| ok SUBMITTED', 'FN-A')],
       [('the position report had caught up when the conversion was asked', 1, _position('reported', 60.0), []),
        ('not all of what was left of the order went out', 1, _numbers(sent=60.0), []),
        ('the risk gate did approve something, and too little', 1, _evidence(approvals=(S.Approval(10.0),)), []),
        ('an execution had not been delivered either: nothing is in doubt for one reason alone', 1,
         _position('told', 100.0), [])])
_shown('FN-A: after a conversion, its replacement stands where the stale exit stood', 'FN-A',
       'an exit sent on the stale position stands outside the envelope beside a sound exit; the sound one is '
       'converted to market, one for one, and its replacement arrives LAST: read in arrival order, the newest '
       'order is the one outside, and it is the conversion\'s. With it standing where the order it replaced '
       'stood, what is outside is the stale exit still',
       'every-class.fill-unreported/nominal/long-100/position-held/d2', 'simple.sell-40-mkt to-market',
       [('I2/now SIMX cover=60 cover_now=60 executable=80 owed=40 own=40 position=60 position_now=60 reducing=40 '
         'working=40 orders=2 | ok SUBMITTED', 'FN-A'),
        ('I2/now SIMX cover_now=60 executable=80 position_now=60 orders=2', 'FN-A'),
        ('I2/now SIMX cover=60 cover_now=60 executable=80 owed=40 own=40 position=60 position_now=60 reducing=40 '
         'working=40 orders=2 | ok SUBMITTED', 'FN-A'),
        ('I2/now SIMX cover_now=60 executable=80 position_now=60 orders=2', 'FN-A')],
       [('more stands outside the envelope than the stale exit can trade', 2, _numbers(executable=500.0), []),
        ('the exit beside it was sent when the position report had caught up: it is no stale exit', 2,
         _sender_of_the_oldest(lambda call: dataclasses.replace(call, before=dataclasses.replace(
             call.before, reported={**call.before.reported, X.conid: 60.0}))), []),
        ('the replacement is larger than what was left of the order it replaced: it has no claim to that place', 2,
         _named(-1, qty=60.0), []),
        ('the order it replaced had not ended: the replacement stands beside it, and not in its place', 2,
         _replaced(done=False), []),
        ('a second later, and more stands outside than the stale exit can trade', 3, _numbers(executable=500.0), [])])
_shown('FN-C: an exit is deferred behind the cancel of a waiting leg it had no need of', 'FN-C',
       'the stop of an entry that has not filled claims nothing; counted as a working reduction, it is asked back '
       'by an exit that fits, and where the broker does not confirm that cancel in time the exit is put off '
       'behind it',
       'conversions/nominal/long-100/cancel-held/d3', 'approve.buy-100-lmt.stop simple.sell-100-lmt',
       [('I3/unplaced SIMX cover=100 owed=100 position=100 reducing=100 working=100 | failed not-submitted '
         'RETRYABLE', 'FN-C')],
       [('the broker of the world confirms a cancel in time', 0, _env(cancels_confirm=True), []),
        ('the cancel had been confirmed when the call returned', 0, _orders('after', done=True), []),
        ('the refusal is for good, and not a deferral', 0, _report(status='REJECTED'), []),
        ('the exit did not fit beside what could trade', 0, _numbers(own=100.0), []),
        ('the call asked no order back', 0, _evidence(cancels=()), []),
        ('some of what was working had not been acknowledged', 0, _numbers(unacknowledged=100.0), [])])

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
         'reducing=100 sent=100 working=40 | failed UNKNOWN', 'FN-AE')],
       [('the call took the reduction back itself', 0, _orders('after', cancel_requested=True), []),
        # (Since D36 the call puts back the exit it had cancelled for the reduction: a second order of the call.)
        ('the second order of the call is not the exit it had cancelled, again: it is for one share more', 0,
         _step(lambda step: _its_own(step, qty=41.0)), []),
        ('the call cancelled no exit that its second order could be', 0, _evidence(cancels=()), []),
        ('the call succeeded', 0, _report(ok=True), []),
        ('part of what opens went out too', 0, _numbers(sent=120.0, placed=120.0), []),
        ('the request does not cross the position', 0, _numbers(opening=0.0), [])])
_shown('FN-G: a conversion to market brings back the stop the operator had cancelled', 'FN-G',
       'an entry rests with its stop; the operator cancels the stop and converts the entry to market: the SDK '
       'finds the cancelled stop among the trades (it does not ask what became of it) and attaches it to the '
       'market order, at its old trigger',
       'conversions/nominal/long-100/prompt/d3', 'approve.buy-100-lmt.stop cancel.newest to-market',
       [('I10/legs SIMX grant=100 opened=100 opening=100 position=100 orders=1 | ok SUBMITTED', 'FN-G')],
       [('the stop of the order was working when the conversion began', 0, _orders('before', done=False), []),
        ('the conversion was asked with a stop: the order it converts had a working one', 0,
         _action(legs=('STP',)), []),
        ('not a conversion: an entry through the approve path', 0, _action(kind='expressive'), []),
        ('the stop that went out is at another trigger than the one that had ended', 0,
         _legs_sent(aux_price=7.0), []),
        ('two orders went out attached, and not one', 0, _step(_a_leg_went_out), []),
        ('the stop that went out is not for all of what opens', 0, _numbers(opened=150.0), [])])
_shown('FN-G: ... and one that an exit had displaced', 'FN-G',
       'the stop of a resting entry is cancelled to make room for an exit (it claimed nothing: FN-C), the exit '
       'is working, and the entry is converted to market: the stop comes back with it, a second claim on the '
       'shares the exit already has',
       'conversions/nominal/long-100/prompt/d3', 'approve.buy-100-lmt.stop simple.sell-100-lmt to-market',
       [('I10/legs SIMX grant=100 opened=100 opening=100 position=100 orders=1 | ok SUBMITTED', 'FN-G')],
       [('the stop that went out is on the side of the entry: it is no stop of that order', 0,
         _legs_sent(side='BUY'), [])])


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


# ---------------------------------------------------------------------------
# WHAT WAS FOUND AND IS CLOSED (``explored.CLOSED``): the sequences that showed it, as they are now
# ---------------------------------------------------------------------------

def as_it_is_now(scenario: str, names: str) -> tuple:
    """(the sequence as it ended, the last caller action of it, the book when it ended): judged with
    the findings' OWN register and no ceiling, as the positives above are."""
    steps: list = []
    played = play(SCENARIOS[scenario], names.split(), pinned=findings.PINNED, steps=steps)
    return played, [step for step in steps if step.kind == 'call'][-1], steps[-1].after


def working(book, **what) -> list:
    return [order for order in book.orders if not order.done
            and all(getattr(order, name) == value for name, value in what.items())]


def test_an_exit_through_the_approve_path_names_what_it_cancelled_whatever_it_then_answers():
    """The two further shapes FN-J had here, closed with it (BUG-05, commit b03a1e9c). A flip
    through the approve path whose opening half is refused: the FAILURE names the exit its
    reduction cancelled. And a conversion to market, whose replacement goes through that
    path: the answer names the waiting stop the market order displaced. (That stop claimed
    nothing and need not have been cancelled: FN-C, which still answers for it.)"""
    played, flip, _book = as_it_is_now('out-of-a-long/no-gate/long-100/prompt/d2',
                                       'simple.sell-40-mkt approve.sell-150-lmt')
    assert played.stands == () and played.answered == ()
    assert (flip.report.ok, flip.report.status) == (False, 'PARTIAL')
    assert flip.report.disclosed == flip.evidence.cancels and len(flip.report.disclosed) == 1

    played, conversion, _book = as_it_is_now('conversions/nominal/long-100/prompt/d3',
                                             'simple.sell-100-lmt approve.buy-100-lmt.stop to-market')
    assert played.stands == () and played.answered == (('FN-C', 'I8/unneeded'),)
    assert conversion.action.kind == 'replace' and conversion.report.ok
    # (two cancels: of the order it converts, which the caller asked for, and of the stop, which it names)
    asked_back = tuple(order_id for order_id in conversion.evidence.cancels if order_id != conversion.action.order_id)
    assert conversion.report.disclosed == asked_back and len(asked_back) == 1


def test_two_alternatives_put_back_one_after_the_other_are_reported_as_they_ended():
    """What FN-AC was, as it is now. A protective stop the broker rejects had displaced both
    legs of a bracket (they were counted as working reductions while their entry had not
    filled: FN-C, which still answers). Production puts them back one after the other, as
    independent orders, and putting the stop back cancels the take-profit it had just put
    back: NOTHING OF THAT HAS CHANGED. What has is the answer, which reported both as
    re-placed and now names the take-profit as lost (BUG-05, commit b03a1e9c): I5f asks that
    an order cancelled for the caller be put back or NAMED, so the specification is silent.

    What is at the broker is said here because no rule says it: the entry is working with
    its stop and without its take-profit. The clamp the owner decided for a put-back
    (decision 4) is not built."""
    played, stop, book = as_it_is_now('rejections/nominal/long-100/prompt/d3',
                                      'approve.buy-100-mkt.bracket reject-next-201 protect.stp')
    assert played.stands == () and set(played.answered) == {('FN-C', 'I8/unneeded')}
    assert (stop.report.ok, stop.report.status) == (False, 'UNKNOWN')
    (entry,) = working(stop.before, side='BUY')
    legs = {order.order_type: order for order in stop.before.orders if order.parent_id == entry.order_id}
    assert set(legs) == {'LMT', 'STP'}
    assert stop.report.disclosed == (legs['LMT'].order_id,)             # the take-profit: named, as the one lost
    assert [(order.order_type, order.parent_id) for order in working(book, side='SELL')] == [('STP', 0)]
    assert [order.order_id for order in working(book, side='BUY')] == [entry.order_id]


def test_an_exit_through_the_approve_path_that_the_broker_rejects_puts_the_stop_back_and_names_the_leg_that_is_lost():
    """What FN-AF was, as it is now. An exit through the approve path cancels both waiting legs
    of a bracket to make room, and the broker rejects the exit inside the call. Until D36 the
    failure NAMED both legs (BUG-05, commit b03a1e9c) and put neither back: the entry was left
    working with no stop and no target, and this test said that the change which builds the
    owner's decision 4 would change it.

    D36 (commit 6cbfda59) builds it: after an IB rejection on an operator's approve the
    cancelled exits are put back, no larger than the position. Both legs are put back, one
    after the other, as orders of their own (nothing attaches them to the entry any more):
    the take-profit first, then the stop, and putting the stop back cancels the take-profit
    again (200 shares of exits against 100 held: what FN-AC was). What is left: the stop, live
    against the 100 that are held, and the entry; the failure names the take-profit, which is
    lost. I5f is satisfied as it was: every order cancelled for the caller is put back or
    named. No rule says anything of the entry's legs being orders of their own now."""
    played, exit_, book = as_it_is_now('attached-legs/nominal/long-100/prompt/d3',
                                       'approve.buy-100-mkt.bracket reject-next-201 approve.sell-100-lmt.trail')
    assert played.stands == () and set(played.answered) == {('FN-C', 'I8/unneeded')}
    assert (exit_.report.ok, exit_.report.status) == (False, 'UNKNOWN')
    (entry,) = working(exit_.before, side='BUY')
    target, stop = sorted((order for order in exit_.before.orders if order.parent_id == entry.order_id),
                          key=lambda order: order.order_id)
    assert (target.order_type, stop.order_type) == ('LMT', 'STP') and exit_.report.disclosed == (target.order_id,)
    # The call sent its exit (rejected), the take-profit again and the stop again, each for the 100 held.
    assert [(wire.side, wire.quantity, wire.order_type, wire.parent_id) for wire in exit_.received
            if not wire.what_if] == [('SELL', '100.0', 'LMT', 0)] * 2 + [('SELL', '100.0', 'STP', 0)]
    (back,) = working(book, side='SELL')
    assert (back.order_type, back.qty, back.aux_price, back.parent_id) == ('STP', 100.0, stop.aux_price, 0)
    assert sorted(order.order_id for order in working(book)) == sorted([entry.order_id, back.order_id])


def test_a_conversion_of_an_entry_asked_with_the_link_down_is_answered_with_a_refusal():
    """What the second shape of FN-AD was of an ENTRY, as it is now. With the link down the SDK's
    to-market asked for the cancel of the order it converts before anything else, the service
    answered that with an error, and the conversion ended in the exception its client raised
    for it: I11, unanswered. Since D61 (BUG-64, commit 2085429a: "to-market asks before it
    cancels") a conversion that would OPEN first asks the server for the quote of that
    opening, which is refused with the link down, and the conversion ANSWERS with that
    refusal: nothing was sent, no cancel was asked for, and the entry it would have converted
    is working as it was. (The cancel asked alone still raises: FN-AD's own positive, above.
    So does the conversion of an EXIT, which asks no such question: the SDK bridge's
    ``test_an_error_reply_is_the_services_answer_and_the_sdks_to_handle``.)"""
    played, conversion, book = as_it_is_now('every-class/nominal/long-100/prompt/d2', 'drop to-market')
    assert played.stands == () and played.answered == ()
    assert conversion.action.kind == 'replace' and conversion.action.side == 'BUY' and not conversion.before.session_up
    assert (conversion.report.answered, conversion.report.ok, conversion.report.not_submitted) == (True, False, True)
    assert not conversion.received and not conversion.evidence.cancels
    converted = {order.order_id: order for order in book.orders}[conversion.action.order_id]
    assert not converted.done and not converted.cancel_requested


def test_what_was_found_is_tagged_with_what_nobody_has_measured_of_the_broker():
    """Every positive above is a sequence in which something stands (under the findings' own
    register), and so it carries the tag: the rows of ``UNVERIFIED.md`` its world exercised.
    Where a finding says in so many words that it rests on a broker behaviour nobody has
    measured, the tag has to say the same: an execution report that trails its fill (FN-AB),
    a rejection that lands inside the call (FN-AE)."""
    unmeasured = {key for key, behaviour in BEHAVIOURS.items() if not behaviour.verified}
    rests = {key: on_the_findings_own_register(key)[0].rests_on for key in SHOWN}
    assert all(tagged and set(tagged) <= unmeasured for tagged in rests.values())
    says = {'FN-AB': 'latency.ack-and-execution', 'FN-AE': 'order.rejected-on-arrival'}
    for key, shown in SHOWN.items():
        if shown.finding in says:
            assert says[shown.finding] in rests[key], key
    assert {shown.finding for shown in SHOWN.values()} >= set(says)
    # ... and a sequence that needs no such behaviour does not carry it.
    assert 'order.rejected-on-arrival' not in rests['FN-W: an open is placed while a read goes unanswered']
    assert 'latency.ack-and-execution' not in rests['FN-W: an open is placed while a read goes unanswered']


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
    assert [finding.id for finding in explored.FOUND] == ['FN-W', 'FN-AB', 'FN-AD', 'FN-AE', 'FN-G']
    assert [finding.id for finding in explored.PINNED] == own + [finding.id for finding in explored.FOUND]
    # (FN-G is the design's own, and the one of its findings the findings' register could not pin: only a
    # conversion shows it, and a conversion goes through the SDK. Its predicate came with the SDK bridge.)
    assert set(findings.NOT_PINNED_HERE) == {'FN-G'} and 'FN-G' in findings.DESIGN and 'FN-G' not in own
    assert set(explored.WHERE) == {finding.id for finding in explored.FOUND} and not set(explored.WHERE) & set(own)
    for finding, extended in zip(findings.PINNED, explored.PINNED):
        assert extended.shapes[:len(finding.shapes)] == finding.shapes
        assert (extended.id, extended.title, extended.where) == (finding.id, finding.title, finding.where)
        assert extended.shapes[len(finding.shapes):] == explored.FURTHER.get(finding.id, ())
    # (Five of these shapes are the conversions': two of FN-A, one each of FN-C and FN-AD, and FN-G's.)
    assert {identity: len(shapes) for identity, shapes in explored.FURTHER.items()} == {
        'FN-A': 4, 'FN-B': 3, 'FN-C': 2, 'FN-H': 2}
    assert {finding.id: len(finding.shapes) for finding in explored.FOUND} == {
        'FN-W': 3, 'FN-AB': 2, 'FN-AD': 2, 'FN-AE': 1, 'FN-G': 1}
    # What was on record here and is closed is neither: it has its green test above, named where it is closed.
    # (FN-AD is closed for the conversion of an ENTRY, which its second shape no longer holds of, and stands
    # on a cancel and on the conversion of an exit.)
    assert set(explored.CLOSED) == {'FN-AD (the conversion of an entry)', 'FN-J (further)', 'FN-AC', 'FN-AF'}
    assert {identity.split()[0] for identity in explored.CLOSED} & {finding.id for finding in explored.PINNED} == {
        'FN-AD'}
    for identity, (closed_by, what, held_by) in explored.CLOSED.items():
        file, _, test = held_by.partition('::')
        assert re.search(r'BUG-\d+, commit [0-9a-f]{8}', closed_by) and len(what) > 80, identity
        assert REPOSITORY / file == Path(__file__).resolve() and callable(globals()[test]), identity
    for finding in explored.FOUND:
        assert finding.title and finding.where and explored.WHERE[finding.id]
    for finding in explored.PINNED:
        assert all(shape.rule in S.RULES and shape.clause in S.RULES[shape.rule][1] and shape.words
                   for shape in finding.shapes)
    declared = {(finding.id, index) for finding in explored.PINNED for index in range(len(further_shapes(finding.id)))}
    shown = {(finding, index) for key in SHOWN
             for (verdict, step, record), (_line, finding) in zip(standing(key), SHOWN[key].pins)
             for index in shapes_that_hold(finding, verdict, step, record)}
    # ONE shape on record has no positive in this file since D61: the conversion of an EXIT asked with the link
    # down (FN-AD's second). The one sequence of the catalogue that showed it converted an entry, which is
    # answered now, and no scenario converts an exit behind a dropped link. Its positive is the SDK bridge's:
    # tests/test_execution_model_bridge.py::test_an_error_reply_is_the_services_answer_and_the_sdks_to_handle,
    # which holds the verdict to the number and that this register answers for it, by this finding alone.
    held_by_the_bridge = {('FN-AD', 1)}
    assert shown == declared - held_by_the_bridge, (sorted(declared - shown), sorted(shown - declared))
    bridge_tests = (REPOSITORY / 'tests' / 'test_execution_model_bridge.py').read_text()
    assert 'def test_an_error_reply_is_the_services_answer_and_the_sdks_to_handle():' in bridge_tests
    assert "if finding.answers_for(verdict, step, record[:step.number])] == ['FN-AD']" in bridge_tests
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

# CPU seconds of the process for one sequence of the smallest scenario above (a world of its
# own, one or two symbols, the second that ends it), in-memory events: the best of eight
# explorations, recorded 2026-12-11 on the development machine (sixteen cores, shared) at a
# load average of 64, where the same explorations took 100 to 147 ms of elapsed time each.
# Re-recording is a reviewed act. It is the regression bound and not the claim.
#
# WHAT IT COSTS, AGAINST WHAT THE DESIGN GAVE IT (measured the same day on the same machine,
# which is never idle: the load average is said with each figure, and at 45 to 70 a process
# has 40 to 60 % of a core. CPU seconds are the figures to compare; elapsed ones are whose
# turn it was).
#   Tier 1. The design gives the WHOLE of tier 1 sixty seconds on a quiet machine, and sizes
#   this component's part of it at "about 600 sequences" of 43 to 53 ms. This file's tier 1
#   is 492 sequences in 24 scenarios. The file, with everything else it holds (177 tests), is
#   41 to 49 s of CPU: 40 to 49 s of wall clock at a load of 20 to 30 (the least this
#   machine was under all day) and 93 to 133 s at loads of 50 to 65; its largest scenario is
#   3.5 to 3.9 s at the first and 12 s at the second, a fifth of the suite's timeout. The
#   pinned sequences and the single-step product with the chokepoint table (the two
#   components before this one) are 65 s of CPU by themselves: the sixty seconds were spent
#   before the first family was added, and the single-step product's own file says so of
#   its part. All four files in one process (some four hundred tests): 149 s at a load of
#   35 to 50, 114 s of CPU. So the acceptance "tier 1 inside 60 s" is NOT met, by a factor
#   of two in CPU on this machine, and cannot be met by anything this file leaves out.
#   Two things that were tried. A world costs 36 ms to boot and close, of which 25 are three
#   DuckDB opens for the universe store, and a template database copied into the world's
#   directory (the design's "first optimisation") opens no faster than a new one (7 to 9 ms
#   either way, measured): it does not help. Asking what applies instead of running into
#   every dead prefix does: it saves the tenth of the worlds that would have been spent on
#   them.
#   Tiers 2 and 3. On DuckDB a sequence is 228 ms of CPU, where the design sizes it at 85 to
#   100 ms. Tier 2 was 14,333 sequences in 111 scenarios when it was measured, where the
#   design sizes it at six to ten thousand (9 to 17 minutes in one process): 54 minutes of
#   CPU. The nightly run adds 11,957 sequences in 31 scenarios, 45 minutes of CPU more.
#   Measured as one run of tier 3 in three processes at loads of 33 to 75: 100 minutes of
#   CPU between them, and 52, 56 and 60 minutes of wall clock. A scenario of 400 sequences
#   is two and a half to three and a half minutes there (every way out of a long at depth 3:
#   156 s where nothing is wrong, 117 to 199 s under a world that refuses; one request of
#   every class beside unacknowledged orders: 312 s).
#   The three scenarios the second review added are 615 sequences more, and two minutes of
#   CPU: measured by themselves on DuckDB, 120 s of CPU and 113 s of wall clock at a load of
#   20 (195 ms a sequence). With them tier 2 is 14,948 sequences in 114 scenarios. Measured
#   as one run of this file in tier 2 in four shards, at loads of 40 to 60: 57.7 minutes of
#   CPU between them (every shard runs the file's other tests as well) and 14 to 17.5
#   minutes of wall clock each, where the design gives four shards three to five minutes.
#   So tier 2 is over its estimate: in sequences by a half, and in time by a factor of
#   three to six. Where tier 2 runs is the design's open question 6; whether the nightly
#   depth is worth three quarters of an hour of CPU a night is the same question.
#   The record. Taken in four processes by running into every dead prefix, in memory:
#   29,496 worlds (the sequences, and the 3,206 prefixes that are dead), 16 to 18.5 minutes
#   of wall clock each at loads of 40 to 65. (The three scenarios of the second review were
#   taken the same way afterwards, beside what was there: 767 worlds, 44 s in one process.)
#   What the SDK bridge added (2026-12-11 and 12). Tier 1: one scenario of 16 sequences (the
#   conversions two deep against a prompt broker) and eight positives with their near-misses:
#   the file is 221 tests and 52 s of CPU (92 s of wall clock at a load of 37 to 46). Tier 2:
#   597 sequences in five scenarios (the conversions three deep against three kinds of
#   broker, the proposals two deep from two starts) and 351 more in the four that complete
#   the pair matrix, which are 2,208 now: 15,912 sequences in 120 scenarios. Those four by
#   themselves on DuckDB: 722 s of CPU, 327 ms a sequence, and 17 minutes of wall clock in
#   one process at a load of 36 to 45. Every other scenario of tier 2, as this file in
#   three shards at loads of 24 to 55: 53 minutes of CPU between them, and 20, 21 and 25
#   minutes of wall clock. So tier 2 of this file is 65 minutes of CPU where it was 58.
#   What the second review of the bridge added (2026-12-12). Tier 1: one scenario more, the
#   conversions two deep against a broker that confirms a cancel 0.3 s late (30 sequences;
#   its record was taken in 45 worlds and 2.9 s of CPU, and its test explores it by asking
#   in 30). It is the one scenario of tier 1 that is outside the design's sizing of the
#   tier (a prompt broker, and one that holds its acknowledgements back), and it is there
#   because the design gives a seed to tier 1 that no sequence against those two brokers
#   can show: tier 1 is 538 sequences in 26 scenarios, and is over its sixty seconds by a
#   little more than it was. Tiers 2 and 3 explore it again on DuckDB: 15,942 sequences in
#   121 scenarios, and 27,899 in 152.
RECORDED_COST = 0.063
REGRESSION = 5.0


def test_what_a_sequence_costs_is_recorded_and_a_fivefold_regression_fails():
    """In CPU seconds of this process, all its threads together, and not in elapsed ones: the
    machine this runs on is shared, and at the loads it is usually under an elapsed second is
    two or three of somebody else's. Held to elapsed time, the same bound was passed with a
    margin of two there; what a sequence costs in CPU does not depend on who else is running."""
    best = float('inf')
    for _attempt in range(4):
        began = time.process_time()
        found = explore(SMALL)
        best = min(best, (time.process_time() - began) / found.record.sequences)
        if best < REGRESSION * RECORDED_COST:
            break
    print(f'a sequence of the exploration: {best * 1e3:.1f} ms of CPU (recorded {RECORDED_COST * 1e3:.1f} ms)')
    assert best < REGRESSION * RECORDED_COST, (
        f'a sequence costs {best * 1e3:.1f} ms of CPU, {best / RECORDED_COST:.1f}x the recorded '
        f'{RECORDED_COST * 1e3:.1f} ms')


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
        """The record of every scenario is taken the slow way, on the in-memory table, and its
        test explores by asking. Here three scenarios of some size are explored the slow way
        ON PRODUCTION'S OWN EVENT TABLE as well (a world for every dead prefix, each run into),
        and are their record all the same: the same sequences, the same dead prefixes, the same
        digest. So no symbol of these alphabets (caller actions, the broker's events, a drop, a
        restart) says one thing when it is asked and does another when it is run, on either table."""
        pinned = EXPECTED[name]
        found = explore(SCENARIOS[name], EVENTS_TABLE, pinned.ceilings(), ask=False)
        assert found.record == pinned, differences(found.record, pinned)
        assert found.worlds == pinned.sequences + pinned.dead and pinned.dead > 0


if TIER >= 3:
    def test_the_nightly_run_explores_what_tier_2_does_and_its_own_on_the_real_event_table():
        """Tier 3 is the nightly run: every scenario of tier 2, and the exit families one symbol
        deeper under each world that refuses new exposure, all of it on DuckDB. (The soak, which
        is of this tier too, is in a file of its own and gates nothing; this is enumerated,
        pinned and held like every other scenario.)"""
        assert EVENTS_TABLE == 'duckdb'
        asked = {scenario.name for scenario in catalogue.scenarios(TIER)}
        assert asked == set(SCENARIOS) and {scenario.name for scenario in catalogue.NIGHTLY} <= asked


# ---------------------------------------------------------------------------
# RECORDING
#
#   python tests/test_execution_model.py record [--tier N] [--shard i/n] [--to PART.json] [SCENARIO ...]
#   python tests/test_execution_model.py merge PART.json [PART.json ...]
#   python tests/test_execution_model.py totals
#   python tests/test_execution_model.py compare EARLIER.json
#
# ``record`` explores the scenarios named (or every scenario of a tier, the nightly run's
# unless another is named, or one shard of them) with no ceilings and writes what each came
# to: into the record itself, beside what is there, or into a part with ``--to``, so that
# four shards can be taken at once and put together with ``merge``.
#
# A record is taken THE SLOW WAY: every dead prefix is found by running into it
# (``ask=False``), a tenth more worlds than asking costs. The tests then explore by asking.
# So a symbol whose ``applies`` says "no" where its ``run`` would act cannot be pinned with
# the sequences it pruned (it would be, if the record were taken by asking: every sequence
# after it would be missing from the record and from the exploration alike), and each test
# of a scenario is the comparison of the two.
#
# It is taken on the in-memory event table; tiers 2 and 3 hold every scenario to it on DuckDB.
# Taking one is a reviewed act: what changed, and why, is read before it is committed. The
# file is long (what each finding answers for is on record sequence by sequence), so it is
# not read as a diff of lines: ``compare`` says, scenario by scenario and in the words a
# failing test uses, what the record on file holds that an earlier one does not (for the one
# that is committed: ``git show HEAD:tests/execution_model/expected_counts.json``, into a
# file). ``totals`` prints what ``TIER_1``, ``TIER_2``, ``TIER_3``, the two ``ANSWERED`` and
# ``GIVEN_FRAMES`` above have to be.
# ---------------------------------------------------------------------------

ABOUT = ('The record of the exploration of the execution model: per scenario, what every sequence over its '
         'alphabet to its depth came to on the unmodified code (tests/execution_model/explore.py says what each '
         'number is). Held by tests/test_execution_model.py. Taking it again is a reviewed act: '
         '`python tests/test_execution_model.py record`.')


def _write(records: dict, path: Path = RECORD) -> None:
    held = {'about': ABOUT, 'scenarios': {name: records[name] for name in sorted(records)}}
    path.write_text(json.dumps(held, indent=1, sort_keys=True) + '\n')


def _record(arguments: list) -> None:
    tier, shard, to, names = 3, '', None, []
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
        found = explore(scenario, ask=False)                    # the slow way: see RECORDING
        taken[scenario.name] = found.record.as_json()
        print(f'{scenario.name}: {found.record.sequences} sequences and {found.record.dead} dead prefixes in '
              f'{found.worlds} worlds, {found.seconds:.1f}s; answered {dict(found.record.attributed)}; stands '
              f'{dict(found.record.stand)}; idle {found.idle()}', file=sys.stderr, flush=True)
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
    nightly = {scenario.name: EXPECTED[scenario.name] for scenario in catalogue.NIGHTLY}
    print(f'TIER_1 = {totals(of_tier(1))}\nTIER_2 = {totals(of_tier(2))}\nTIER_3 = {totals(of_tier(3))}\n'
          f'ANSWERED = {answered_in(of_tier(2))}\nANSWERED_NIGHTLY = {answered_in(nightly)}')
    print(f'pairs: {len(pairs_that_ran(of_tier(2)))}')
    print('GIVEN_FRAMES = ' + repr({family: sorted({EXPECTED[name].given // EXPECTED[name].sequences
                                                    for name in EXPECTED if SCENARIOS[name].family.name == family})
                                    for family in FAMILIES if FAMILIES[family].given}))


def changes(now: dict, then: dict) -> str:
    """What one record (name -> Record) holds that an earlier one does not, scenario by scenario:
    ``explored`` is said of ``now`` and ``recorded`` of ``then``, as where a test says it."""
    lines = [f'no longer on record: {name}' for name in sorted(set(then) - set(now))]
    lines += [f'new on record: {name} ({now[name].sequences} sequences)' for name in sorted(set(now) - set(then))]
    lines += [f'{name}:\n{differences(now[name], then[name])}' for name in sorted(set(now) & set(then))
              if now[name] != then[name]]
    return '\n'.join(lines) or 'the two records are the same'


def test_two_records_are_told_apart_scenario_by_scenario_in_the_words_a_failing_test_uses():
    """Taking the record again is a reviewed act, and the file is too long to review as a diff of
    lines. ``compare`` (RECORDING) says what changed: a scenario that is new, one that is gone,
    and of one that differs, which counts and in which sequences a finding answers otherwise."""
    name, gone = 'beside-an-exit/positions-unanswered/long-100/prompt/d1', 'outage/nominal/long-100/prompt/d3'
    earlier = dict(EXPECTED)
    earlier[name] = dataclasses.replace(EXPECTED[name], orders=EXPECTED[name].orders + 1,
                                        answers=(('FN-W', (('simple.buy-100-mkt', 6),)),))
    del earlier[gone]
    earlier['a-scenario/that-was/dropped/d1'] = EXPECTED[name]
    assert changes(EXPECTED, earlier).splitlines() == [
        'no longer on record: a-scenario/that-was/dropped/d1',
        f'new on record: {gone} (621 sequences)',
        f'{name}:',
        '  orders: explored 13, recorded 14',
        '  answers: FN-W answers for 3 in "approve.sell-150-lmt", and 0 are on record',
        '  answers: FN-W answers for 5 in "simple.buy-100-mkt", and 6 are on record']
    assert changes(EXPECTED, dict(EXPECTED)) == 'the two records are the same'


def _compare(arguments: list) -> None:
    (earlier,) = arguments
    held = json.loads(Path(earlier).read_text())['scenarios']
    try:
        then = {name: Record.from_json(each) for name, each in held.items()}
    except KeyError as missing:
        raise SystemExit(f'{earlier} is a record of another format: it has no {missing} for a scenario') from None
    print(changes(EXPECTED, then))


if __name__ == '__main__':
    command, *rest = sys.argv[1:] or ['totals']
    {'record': _record, 'merge': _merge, 'compare': _compare, 'totals': lambda _rest: _totals()}[command](rest)
