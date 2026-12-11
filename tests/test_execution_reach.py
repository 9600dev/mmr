"""The reach ledger of the execution model (``scripts/execution_reach.py`` and its ledger,
``scripts/execution_reach_baseline.json``).

THE LEDGER says, of every decision of the ten functions that place orders, which way tier 2
of the exploration takes it: each way it goes is on record with the first sequence that took
it, and each way it never goes carries a signed line (the symbol it needs, or why it is out
of scope). Measuring it is half an hour of four processes and is no part of the default
suite (``python scripts/execution_reach.py check``). What IS here holds everything about it
that does not take the half hour:

* THE INSTRUMENT is what it says. What a branch is, is read off bytecode and named from
  source, and which way one went is the interpreter's own report; so it is held to functions
  whose branches are known, one construct at a time, and refuses what it cannot name (another
  interpreter; a construct whose branches the interpreter does not report) rather than leave
  it out.
* THE LEDGER IS OF THE SOURCE AS IT STANDS: the design's ten functions, their decisions as the
  bytecode has them today, to the statement each is in. An edit to one of those functions
  that adds, removes or rewrites a decision fails here, at once, and the ledger is taken
  again (a reviewed act); code that only MOVES does not.
* EVERY BRANCH IS REACHED OR HAS ITS LINE, checked here without the script's own checker;
  and what the ledger comes to is pinned, so that a ledger taken again is a number somebody
  changed.
* THE GATE HAS TEETH, both ways and on real measurements: scenarios of tier 1 are explored
  under the instrument in this process, and (a) nothing they take is unknown to the ledger;
  (b) taken for the whole of tier 2 they are FEWER than tier 2, and every branch only the
  rest of it takes is named as no longer reached; (c) a ledger that says "not reached" of
  a branch they take is named as behind. And the ledger's own checker names every way a
  ledger can be less than one: a line missing, unsigned or of no kind, a probe with the
  wrong kind of line, a decision that is not the source's, a sum that is not what it holds.
* THE REACHED HALF IS REPLAYED, which is the gate itself in seconds: the 395 branches that
  ran are on record with 66 sequences, each a sequence of a scenario of tier 2 (over its
  alphabet, within its depth); each is played as the exploration plays it, under the
  instrument, and takes the branches it answers for. So a branch on record that tier 2 has
  stopped reaching by that sequence FAILS HERE, in the default suite.
* A LINE IS CARRIED TO THE BRANCH IT WAS WRITTEN FOR AND TO NO OTHER when the ledger is taken
  again; a branch that now runs retires its line.
* A LINE THAT CAN BE HELD TO SOMETHING, IS. The 43 lines that carry a PROBE (a sequence the
  catalogue can spell, a cell of the chokepoint table) are measurements, and every one of
  them is played here; the three sequences among them that nobody else plays are JUDGED as
  well, and nothing stands in them. 29 more name a REQUEST no symbol makes (an intent id
  that is malformed, a resize to the other side of zero): each is made by hand, through the
  service, and takes the branches whose lines say it would. 70 name what a later component
  is to bring, and 8 rest on reading alone: those eight are named, by a test, so that they
  stay a list.
* DETERMINISM, shown: the same scenario measured in two more processes under two values of
  ``PYTHONHASHSEED`` is the same reach, to the digest. And a measurement is of ONE tree: what
  a job measured is used again for the same production code, model, specification and script
  only, and a run whose tree changed under it is refused.

What is NOT here: the measurement of tier 2 itself, and so the other direction of the gate:
that tier 2 reaches NOTHING ELSE (every line is still true of it), and in how many scenarios
each branch runs. The ledger on file is what ``record`` wrote; that tier 2 still comes to
it, both ways, is what ``check`` says, in half an hour of four processes. And of the 95
lines that say a branch is out of scope with no cell of the table to show for it, nine name
a request the design leaves out of the loop, and are held to it here; the rest (a test
double's shape, a guard that the lines above it make unreachable) are arguments, read by a
person: nothing here can run what cannot be run.
"""
from __future__ import annotations

import copy
import dataclasses
import hashlib
import importlib.util
import json
import os
import re
import subprocess
import sys
import types
from decimal import Decimal
from pathlib import Path

import pytest

from execution_model import catalogue
from execution_model.explore import ExploreError, play
from execution_model.gateway import X
from execution_model.runtime import SENTRY, Runtime
from execution_model.world import World

from ib_async import Contract

REPOSITORY = Path(__file__).resolve().parents[1]
SCRIPT = REPOSITORY / 'scripts' / 'execution_reach.py'

# As in the other files of the model: a stalled thread is named by the harness after 120 REAL
# seconds, never by a pytest timeout. The slowest test here is two child processes of a few seconds.
pytestmark = pytest.mark.timeout(300)


def _loaded() -> types.ModuleType:
    """The script, as a module (it is no package's): under a name of its own, so that its
    dataclasses can be made."""
    spec = importlib.util.spec_from_file_location('execution_reach', SCRIPT)
    module = importlib.util.module_from_spec(spec)
    sys.modules['execution_reach'] = module
    spec.loader.exec_module(module)
    return module


reach = _loaded()
LEDGER = reach.read_ledger()
SOURCE = reach.analyses()


@pytest.fixture(autouse=True)
def _no_world_outlives_its_test():
    """One World at a time: whatever a failed test left open is closed here, and said. And the
    instrument gives its tool id back, whatever a test did with it."""
    yield
    leaked = World.abandon()
    assert leaked is None, 'the test left a World open (it has been closed)'
    assert Runtime.current is None and not SENTRY.armed
    assert [sys.monitoring.get_tool(tool) for tool in reach.Instrument.TOOLS] == [None, None]


# ---------------------------------------------------------------------------
# THE INSTRUMENT
# ---------------------------------------------------------------------------

def specimen(*functions: str) -> tuple:
    """(the specimen's names, the analysis of each of ``functions``)."""
    source = reach.Source('<the specimen of the reach ledger>', reach.SPECIMEN)
    names: dict = {}
    exec(compile(reach.SPECIMEN, source.path, 'exec', dont_inherit=True), names)        # noqa: S102
    return types.SimpleNamespace(**names), [reach.analyse(source, name, names[name].__code__) for name in functions]


def test_the_instrument_is_held_to_functions_whose_branches_are_known():
    """The script's own self-test, which every measuring command runs first: eighteen functions,
    one construct each (an if and its elif; and / or as a jump and as a value; ``is None``
    both ways round; a while, which is two instructions; a for that ends and one that is
    left; a comprehension, a generator and a lambda; except clauses and a finally block the
    compiler copies; with and async with, whose manager's branch is not counted; a chained
    comparison; an assert; an inner function; something awaited; a jump too far for one
    instruction), and of each case exactly the branches that ran, as a person works them out."""
    assert reach.selftest() == []
    assert len(reach.SPECIMEN_CASES) == 44 and len(reach.SPECIMEN_DECISIONS) == 18
    # Every function of the specimen has a case, and every decision of it is taken both ways by some case
    # but the ones that cannot be (an operand that returned earlier): the cases are not one happy path.
    ran: dict = {}
    for name, _run, expected in reach.SPECIMEN_CASES:
        ran.setdefault(name, set()).update(expected)
    assert set(ran) == set(reach.SPECIMEN_DECISIONS) - {'tick'}
    one_way = {name: sorted(f'{decision} -> {outcome}' for decision in decisions
                            for outcome in reach.OUTCOMES[decision.split(' ', 1)[0]]
                            if f'{decision} -> {outcome}' not in ran[name])
               for name, decisions in reach.SPECIMEN_DECISIONS.items() if name != 'tick'}
    assert {name: missing for name, missing in one_way.items() if missing} == {
        'absent': ['if a is not None #1 -> false'],              # ``a is None`` returned first
        'picked': ['if item > 1 #1 -> false', 'if item > 1 #2 -> false']}


def test_a_wrong_account_of_a_specimen_is_found_by_the_self_test(monkeypatch):
    """The self-test has teeth: told that a branch ran which did not, or that a function has a
    decision it has not, it says so."""
    name, run, expected = reach.SPECIMEN_CASES[0]
    monkeypatch.setattr(reach, 'SPECIMEN_CASES', ((name, run, expected | {'if b #1 -> true'}),))
    assert [fault for fault in reach.selftest() if fault.startswith('chosen: ')] != []
    monkeypatch.setitem(reach.SPECIMEN_DECISIONS, 'drain', ['if queue #1', 'if queue #2'])
    assert any(fault.startswith('drain: its decisions are') for fault in reach.selftest())


def test_the_instrument_refuses_an_interpreter_it_was_not_held_to(monkeypatch):
    """What a branching instruction is, and where its position points, is one compiler's. Under
    another minor version nothing is analysed and nothing is measured: it is refused by name,
    and never guessed at."""
    monkeypatch.setattr(reach, 'INTERPRETER', (3, 99))
    with pytest.raises(reach.Unexplained, match='CPython 3.99'):
        specimen('chosen')
    assert any('cannot be analysed' in fault for fault in reach.selftest())


def test_a_construct_whose_branches_the_interpreter_does_not_report_is_refused_and_not_left_out():
    source = reach.Source('<the specimen of the reach ledger>', reach.SPECIMEN)
    for name, construct in (('matched', 'a match statement'), ('stream', 'an async for loop')):
        with pytest.raises(reach.Unexplained, match=construct):
            reach.analyse(source, name)
    with pytest.raises(reach.Unexplained, match='has no function'):
        reach.analyse(source, 'nobody')


def test_the_instrument_is_asked_of_the_functions_it_is_given_and_of_no_other_code():
    """Events are asked for on the code objects of what is measured: another function running
    beside it is not seen at all (nothing is recorded of it, and nothing is a stray)."""
    names, (chosen,) = specimen('chosen')
    with reach.Instrument([chosen]) as instrument:
        instrument.begin()
        names.short(1, 0, 1)
        names.total([1, -1])
        assert instrument.reached == {} and instrument.strays == []
        names.chosen(0, 0)
        assert sorted(instrument.taken()) == ['chosen :: if a #1 -> false', 'chosen :: if b #1 -> false']


def test_a_branch_is_named_without_its_line_number_and_code_that_moves_keeps_its_name():
    """A decision's identity is its function, what it tests and which such test it is: the same
    function twenty lines further down is the same decisions, and only ``line`` says so."""
    text = reach.SPECIMEN
    here = reach.analyse(reach.Source('<specimen>', text), 'guarded')
    moved = reach.analyse(reach.Source('<specimen>', '\n' * 20 + text), 'guarded')
    assert [decision.identity for decision in moved.decisions] == [decision.identity for decision in here.decisions]
    assert [decision.within for decision in moved.decisions] == [decision.within for decision in here.decisions]
    assert [decision.line - 20 for decision in moved.decisions] == [decision.line for decision in here.decisions]
    assert here.branches() == moved.branches() == [
        'guarded :: except KeyError #1 -> caught', 'guarded :: except KeyError #1 -> uncaught',
        'guarded :: except (TypeError, ValueError) #1 -> caught',
        'guarded :: except (TypeError, ValueError) #1 -> uncaught',
        'guarded :: if loud #1 -> true', 'guarded :: if loud #1 -> false']


# ---------------------------------------------------------------------------
# THE LEDGER, against the source as it stands
# ---------------------------------------------------------------------------

# The placement functions, as the design's build plan lists them (row C13), by file.
THE_TEN = [
    ('trader/trading/trading_runtime.py', 'Trader._run_order_intent'),
    ('trader/trading/trading_runtime.py', 'Trader._place_expressive_order'),
    ('trader/trading/trading_runtime.py', 'Trader._place_flip_split'),
    ('trader/trading/trading_runtime.py', 'Trader._place_order_simple'),
    ('trader/trading/trading_runtime.py', 'Trader._place_standalone_order'),
    ('trader/trading/trading_runtime.py', 'Trader._resize_position'),
    ('trader/trading/trading_runtime.py', 'Trader.margin_checks'),
    ('trader/trading/trading_runtime.py', 'Trader.unobserved_reduction_quantity'),
    ('trader/trading/executioner.py', 'TradeExecutioner.subscribe_place_order_direct'),
    ('trader/trading/executioner.py', 'TradeExecutioner._coordinate_reduction'),
]


def test_the_ledger_is_of_the_ten_placement_functions_as_the_source_has_them_today():
    """The script's checker, with no world: the ledger is of the design's ten functions and of
    this interpreter; its decisions are the ones the bytecode has TODAY, each in the statement
    it was in; every outcome is reached with its first sequence or has its signed line; and
    it adds up to what it says. (An edit to a placement function that changes a decision
    fails HERE: the ledger is taken again, and the lines of the branches that changed are
    read again by a person.)"""
    assert list(reach.PLACEMENT) == THE_TEN
    assert [(entry['path'], function) for function, entry in LEDGER['functions'].items()] == THE_TEN
    assert reach.faults(LEDGER, SOURCE) == []
    assert LEDGER['python'] == f'{sys.version_info[0]}.{sys.version_info[1]}' == '3.12'
    assert LEDGER['measured']['tier'] == 2 and LEDGER['measured']['events'] == 'duckdb'


def test_the_ledger_is_of_the_exploration_that_is_on_record():
    """What was measured is tier 2 as ``expected_counts.json`` pins it: every scenario of it,
    its sequences, and one digest over the digests the scenarios are held to. (A record taken
    again makes this another exploration, and the ledger is then to be taken again too.)"""
    held = json.loads(reach.RECORD.read_text())['scenarios']
    names = [scenario.name for scenario in catalogue.scenarios(2)]
    over = hashlib.sha256('\n'.join(f'{name} {held[name]["digest"]}' for name in names).encode()).hexdigest()
    assert LEDGER['measured'] == {'tier': 2, 'events': 'duckdb', 'scenarios': len(names), 'digest': over,
                                  'sequences': sum(held[name]['sequences'] for name in names)}
    assert (len(names), LEDGER['measured']['sequences']) == (121, 15942)


def test_the_code_that_runs_is_the_source_the_ledger_names_its_branches_from(monkeypatch):
    """Measuring, the analysis is of the code objects that RUN (``trader`` as it is imported,
    through whatever decorates a function), and each is, instruction for instruction, the
    source that was read. So a name in the ledger is the branch that ran. What was read is
    kept and not read twice; but a function that is no longer the one that was analysed
    (here: one of the ten is replaced) is found out, kept or not, and nothing is measured."""
    live = reach.analyses(live=True)
    assert [analysis.branches() for analysis in live] == [analysis.branches() for analysis in SOURCE]
    from trader.trading.trading_runtime import Trader
    wrapped = vars(Trader)['_place_flip_split']                 # (behind ``log_method``: a wrapper, not the function)
    assert wrapped.__code__ is not live[2].sites[0].code and wrapped.__wrapped__.__code__ is live[2].sites[0].code
    assert all(one is other for one, other in zip(live, reach.analyses(live=True)))
    monkeypatch.setattr(Trader, '_place_flip_split', lambda *_arguments, **_keywords: None)
    with pytest.raises(reach.ReachError, match='Trader._place_flip_split as it is imported is not trader/trading/'):
        reach.analyses(live=True)
    monkeypatch.undo()
    assert all(one is other for one, other in zip(live, reach.analyses(live=True)))


def analysed(edit) -> list:
    """The ten functions analysed from their files as ``edit(path, text)`` gives them: the source
    as somebody might leave it, with nothing on disk changed."""
    sources: dict = {}
    for path, _function in reach.PLACEMENT:
        if path not in sources:
            sources[path] = reach.Source(path, edit(path, (REPOSITORY / path).read_text()))
    return [reach.analyse(sources[path], function) for path, function in reach.PLACEMENT]


def test_production_code_that_moves_keeps_its_ledger_and_a_decision_that_is_rewritten_does_not():
    """The two edits a placement function can meet, made to the REAL source (in memory: nothing
    on disk is touched). Twenty lines added above everything: every decision is where it was
    plus twenty, and the ledger is still of it, lines and all. One condition of one function
    given one operand more: that function, and no other, is no longer the function the ledger
    was taken on, and the checker says to record again."""
    moved = analysed(lambda _path, text: '\n' * 20 + text)
    assert reach.faults(LEDGER, moved) == []
    assert [[decision.line - 20 for decision in analysis.decisions] for analysis in moved] == [
        [decision.line for decision in analysis.decisions] for analysis in SOURCE]
    function = 'Trader._place_flip_split'
    first = SOURCE[[name for _path, name in reach.PLACEMENT].index(function)].decisions[0]

    def one_operand_more(path: str, text: str) -> str:
        if path != 'trader/trading/trading_runtime.py':
            return text
        lines = text.split('\n')
        line = lines[first.line - 1]
        assert ' '.join(line.split()) == first.within and line.lstrip().startswith('if ') and line.endswith(':')
        lines[first.line - 1] = line[:-1] + ' and self:'
        return '\n'.join(lines)
    edited = analysed(one_operand_more)
    (fault,) = reach.faults(LEDGER, edited)
    assert fault.startswith(f'{function} is not the function the ledger was taken on: record again. ')
    assert len(edited[2].decisions) == len(SOURCE[2].decisions) + 1


def held_of(ledger) -> dict:
    return {name: held for name, _function, _decision, _outcome, held in reach.branches_of(ledger)}


def test_every_branch_is_reached_or_has_a_signed_line_that_says_what_it_needs_or_why_it_is_out_of_scope():
    """The acceptance of the ledger, read off the file by this test and not by the script: every
    branch of the ten functions is in it once; it ran, and the ledger holds in how many
    scenarios and the first sequence (of a scenario of tier 2) that took it; or it did not,
    and it has a line that begins ``needs: `` or ``out of scope: ``, says something after
    that, and is signed."""
    in_source = [branch for analysis in SOURCE for branch in analysis.branches()]
    held = held_of(LEDGER)
    assert list(held) == in_source and len(set(in_source)) == len(in_source)
    scenarios = {scenario.name: scenario for scenario in catalogue.scenarios(2)}
    reached = unreached = 0
    for name, each in held.items():
        if each['scenarios']:
            reached += 1
            assert set(each) == {'scenarios', 'first'} and 1 <= each['scenarios'] <= len(scenarios), name
            scenario, _, sequence = each['first'].partition(reach.WITNESS)
            symbols = sequence.split(reach.SEPARATOR)
            assert set(symbols) <= set(scenarios[scenario].alphabet) and len(symbols) <= scenarios[scenario].depth, name
        else:
            unreached += 1
            tag = next((tag for tag in ('needs: ', 'out of scope: ') if each['why'].startswith(tag)), None)
            assert tag is not None and len(each['why']) > len(tag) + 20, f'{name}: {each["why"]!r}'
            assert each['signed'].strip(), name
            assert set(each) <= {'scenarios', 'why', 'signed', 'probe'}, name
    assert (reached, reached + unreached) == (LEDGER['reached'], LEDGER['branches']) == COMES_TO[-1][1:]


# What the ledger comes to, pinned: (function, reached, branches). Taken PINNED_ON on the unmodified code. A ledger
# taken again changes these, and that is the point: it is a number somebody changed, in a file a person reads.
PINNED_ON = '2026-12-12'
COMES_TO = [
    ('Trader._run_order_intent', 56, 90),
    ('Trader._place_expressive_order', 99, 150),
    ('Trader._place_flip_split', 18, 24),
    ('Trader._place_order_simple', 29, 56),
    ('Trader._place_standalone_order', 27, 50),
    ('Trader._resize_position', 24, 38),
    ('Trader.margin_checks', 14, 20),
    ('Trader.unobserved_reduction_quantity', 29, 46),
    ('TradeExecutioner.subscribe_place_order_direct', 37, 80),
    ('TradeExecutioner._coordinate_reduction', 62, 86),
    ('all of them', 395, 640),
]
# The 245 branches that did not run, by the kind of line each has (``reach.KINDS``, in its order): a sequence the
# catalogue can spell (played); a symbol the catalogue does not have; a cell of the chokepoint table (played);
# out of scope, and taken by nothing in the model.
LINES = (22, 107, 21, 95)


def test_what_the_ledger_comes_to_is_pinned():
    comes_to = [(function, entry['reached'], entry['branches']) for function, entry in LEDGER['functions'].items()]
    comes_to.append(('all of them', LEDGER['reached'], LEDGER['branches']))
    assert comes_to == COMES_TO
    assert all(branches == 2 * len(analysis.decisions) for (_name, _reached, branches), analysis in zip(
        COMES_TO, SOURCE))
    # One instruction of the ten functions is not counted: whether the order lock's context manager swallowed
    # an exception, in ``_run_order_intent``.
    assert {function: entry['not counted'] for function, entry in LEDGER['functions'].items()
            if entry['not counted']} == {'Trader._run_order_intent': 1}
    kinds = reach.kinds_of(LEDGER)
    assert list(kinds) == list(reach.KINDS[:4]) and tuple(kinds.values()) == LINES
    assert sum(LINES) == LEDGER['branches'] - LEDGER['reached']
    assert len(reach.probes_of(LEDGER)) == LINES[0] + LINES[2]


def test_the_branches_that_hang_on_one_scenario_are_named():
    """Reached is not the same as robustly reached. TWO of the 395 branches are taken by one
    scenario of the 121 and by no other: one edit to the catalogue away from the gate. They
    are named here with the sequence that takes each, so that whoever drops or reshapes that
    scenario knows what goes with it. (The second is finding FN-T's own sequence: a process
    restarted where the servers take two seconds to start comes up with its tracker not
    healthy, and the open after it is refused.) 21 are taken by three scenarios or fewer."""
    held = held_of(LEDGER)
    assert {name: each['first'] for name, each in held.items() if each['scenarios'] == 1} == {
        'Trader._place_order_simple :: except Exception #2 -> caught':
            'conversions/nominal/long-100/cancel-held/d3 :: simple.sell-100-lmt > partial > simple.sell-100-lmt',
        "Trader.margin_checks :: if tracker.health['healthy'] #1 -> false":
            'boot-interleavings/nominal/long-100/prompt/zmq-2s/d3 :: restart > simple.buy-40-mkt.y',
    }
    assert sum(1 for each in held.values() if 1 <= each['scenarios'] <= 3) == 21
    # ... and at the other end: what every one of the 121 scenarios takes.
    assert sum(1 for each in held.values() if each['scenarios'] == LEDGER['measured']['scenarios'] == 121) == 16


# ---------------------------------------------------------------------------
# What a ledger must be, and the ways it can fail to be one
# ---------------------------------------------------------------------------

def an_unreached(ledger, probed: bool = False, tag: str = '') -> str:
    """The name of the first branch of a ledger that did not run (with a probe; of a kind of line)."""
    for name, each in held_of(ledger).items():
        if not each['scenarios'] and ('probe' in each) == probed and each['why'].startswith(tag):
            return name
    raise AssertionError('the ledger has no such branch')


def a_reached(ledger) -> str:
    return next(name for name, each in held_of(ledger).items() if each['scenarios'])


def doctored(change) -> list:
    """What the checker says of the ledger on file after ``change`` was done to a copy of it."""
    ledger = copy.deepcopy(LEDGER)
    change(ledger)
    return reach.faults(ledger, SOURCE)


def test_a_branch_that_did_not_run_and_has_no_line_is_named():
    name = an_unreached(LEDGER)

    def no_line(ledger):
        held_of(ledger)[name].update(why='', signed='')
    assert doctored(no_line) == [
        f'{name}: NO LINE. A branch that did not run says "needs: ..." (the symbol it needs) or "out of scope: ..." '
        '(why no symbol reaches it)']


@pytest.mark.parametrize('why', ['because', 'needs:', 'needs:   ', 'Out of scope: it is', 'unreachable'])
def test_a_line_that_is_of_neither_kind_or_says_nothing_is_named(why):
    name = an_unreached(LEDGER)
    (fault,) = doctored(lambda ledger: held_of(ledger)[name].update(why=why))
    assert fault.startswith(f'{name}: NO LINE.') and fault.endswith(f', not {why!r}')


def test_a_line_nobody_signed_and_a_line_with_something_else_on_it_are_named():
    name = an_unreached(LEDGER)
    assert doctored(lambda ledger: held_of(ledger)[name].update(signed='  ')) == [f'{name}: its line is not signed']
    assert doctored(lambda ledger: held_of(ledger)[name].update(reviewed=True)) == [
        f"{name}: ['reviewed'] are no part of a line"]


def test_a_probe_is_with_the_kind_of_line_it_is_evidence_for():
    """A sequence the catalogue can spell is what a branch NEEDS; a cell of the chokepoint table
    is why a branch is out of scope for sequences. Either on the other kind of line is named,
    and so is a probe that is neither."""
    sequence = held_of(LEDGER)[an_unreached(LEDGER, probed=True, tag='needs: ')]['probe']
    cell = held_of(LEDGER)[an_unreached(LEDGER, probed=True, tag='out of scope: ')]['probe']
    assert set(cell) == {'cell'} and {'world', 'start', 'then'} <= set(sequence)
    needs, out = an_unreached(LEDGER, tag='needs: '), an_unreached(LEDGER, tag='out of scope: ')
    assert doctored(lambda ledger: held_of(ledger)[needs].update(probe=cell)) == [
        f'{needs}: a cell of the chokepoint table is with a line that says "out of scope: ..." (no sequence '
        'reaches it)']
    assert doctored(lambda ledger: held_of(ledger)[out].update(probe=sequence)) == [
        f'{out}: a sequence is with a line that says "needs: ..." (it is what the branch needs)']
    (fault,) = doctored(lambda ledger: held_of(ledger)[needs].update(probe={'then': ['fill']}))
    assert fault.startswith(f'{needs}: a probe is a sequence')
    (fault,) = doctored(lambda ledger: held_of(ledger)[out].update(probe={'cell': [False, 'open']}))
    assert fault.startswith(f'{out}: a cell is [restored, token, gate record, order shape, account, contract]')


def test_a_branch_that_ran_holds_the_sequence_that_took_it_and_no_line():
    name = a_reached(LEDGER)
    for change in (lambda ledger: held_of(ledger)[name].update(why='needs: nothing, it is reached', signed='x'),
                   lambda ledger: held_of(ledger)[name].pop('first'),
                   lambda ledger: held_of(ledger)[name].update(first='no scenario at all')):
        assert doctored(change) == [
            f'{name}: a branch that ran holds the first sequence that ran it, and nothing else']
    (fault,) = doctored(lambda ledger: held_of(ledger)[name].update(scenarios=True))
    assert fault == f'{name}: in how many scenarios it ran is a count, not True'


def test_a_ledger_that_is_not_of_the_source_is_named_function_by_function():
    """A decision the source no longer has, one the ledger does not have, a statement that was
    edited round a decision, the same decisions in another order: each makes the function "not
    the function the ledger was taken on". A line number does not."""
    function = 'Trader._place_flip_split'

    def decisions(ledger):
        return ledger['functions'][function]['decisions']
    for change in (lambda ledger: decisions(ledger).pop(1),
                   lambda ledger: decisions(ledger)[0].update(test='reduce_result.succeeded()'),
                   lambda ledger: decisions(ledger)[0].update(within='if not reduce_result.is_success() and x:'),
                   lambda ledger: decisions(ledger)[0].update(nth=2),
                   lambda ledger: decisions(ledger).reverse()):
        (fault,) = doctored(change)
        assert fault.startswith(f'{function} is not the function the ledger was taken on: record again.')
    assert doctored(lambda ledger: [each.update(line=each['line'] + 400) for each in decisions(ledger)]) == []
    # ... and so does a ledger of other functions, or of another interpreter, or one that does not add up.
    (fault,) = doctored(lambda ledger: ledger['functions'].pop(function))
    assert fault.startswith('the ledger is of [') and 'and the placement functions are' in fault
    assert doctored(lambda ledger: ledger.update(python='3.13')) == [
        'the ledger is of Python 3.13, and the instrument of 3.12']
    assert doctored(lambda ledger: ledger['functions'][function].update(reached=24)) == [
        f'{function}: the ledger says 24 of 24, and holds {LEDGER["functions"][function]["reached"]} of 24']
    assert doctored(lambda ledger: ledger.update(reached=LEDGER['reached'] + 1)) == [
        'what the ledger says it adds up to is not what its functions add up to']


# ---------------------------------------------------------------------------
# THE GATE: a measurement against the ledger
# ---------------------------------------------------------------------------

def reach_on_record() -> dict:
    """The reach the ledger was taken from: branch -> (scenarios, first)."""
    return {name: (each['scenarios'], each['first']) for name, each in held_of(LEDGER).items() if each['scenarios']}


def test_the_measurement_the_ledger_was_taken_from_is_the_ledger_and_any_other_is_named():
    """``compare``, on what the ledger itself holds. The same reach: nothing. One branch FEWER:
    it is named as no longer reached, with the sequence that used to take it. One branch
    MORE: it is named as reached, with its line, and the ledger is behind. Reached in another
    number of scenarios, or first by another sequence: said, and no failure (the catalogue
    grew; nothing was lost)."""
    reach_then = reach_on_record()
    assert reach.compare(LEDGER, reach_then, complete=True) == ([], [])
    lost, gained = a_reached(LEDGER), an_unreached(LEDGER)
    fewer = {name: each for name, each in reach_then.items() if name != lost}
    fails, said = reach.compare(LEDGER, fewer, complete=True)
    assert said == [] and len(fails) == 1 and fails[0].startswith(f'NO LONGER REACHED: {lost} (line ')
    assert f'first in {held_of(LEDGER)[lost]["first"]}' in fails[0]
    more = {**reach_then, gained: (3, 'a-scenario :: a > b')}
    fails, said = reach.compare(LEDGER, more, complete=True)
    assert said == [] and len(fails) == 1
    assert fails[0].startswith(f'REACHED, and the ledger says it is not: {gained} (line ')
    assert 'first in a-scenario :: a > b' in fails[0] and repr(held_of(LEDGER)[gained]['why']) in fails[0]
    drifted = {**reach_then, lost: (reach_then[lost][0] + 1, reach_then[lost][1])}
    fails, said = reach.compare(LEDGER, drifted, complete=True)
    assert fails == [] and len(said) == 1 and said[0].startswith('1 branches are reached in another number')
    # A PARTIAL measurement (some scenarios) cannot say a branch was lost; it can still say the ledger is behind.
    assert reach.compare(LEDGER, fewer, complete=False) == ([], [])
    assert len(reach.compare(LEDGER, more, complete=False)[0]) == 1


SMALL = ['beside-an-exit/no-gate/long-100/prompt/d1', 'beside-an-exit/overnight/long-100/prompt/d1']
_MEASURED: dict = {}


def measured() -> dict:
    """Two scenarios of tier 1, explored under the instrument in this process, once."""
    if not _MEASURED:
        _MEASURED.update(reach.measure(SMALL, catalogue.events()))
    return _MEASURED


def test_scenarios_explored_under_the_instrument_are_their_record_and_take_nothing_the_ledger_does_not_know():
    """The real thing, small: two scenarios of the catalogue explored under the instrument, each
    HELD TO ITS RECORD while it is measured (the measurement refuses a scenario that is not).
    Every branch they take is on record as reached; the first sequence that took each is a
    sequence of that scenario; and they take branches in most of the ten functions, so the
    comparison is of something."""
    parts = measured()
    assert list(parts) == SMALL
    held = held_of(LEDGER)
    for name in SMALL:
        part, scenario = parts[name], catalogue.SCENARIOS[name]
        assert part['sequences'] == 7 and len(part['digest']) == 64
        assert all(held[branch]['scenarios'] > 0 for branch in part['reached']), name
        assert all(set(sequence.split(reach.SEPARATOR)) <= set(scenario.alphabet) and sequence
                   for sequence in part['reached'].values())
    taken = reach.merged(parts, SMALL)
    assert reach.compare(LEDGER, taken, complete=False) == ([], [])
    by_function = {analysis.function: sum(1 for branch in analysis.branches() if branch in taken)
                   for analysis in SOURCE}
    assert sum(by_function.values()) == len(taken) >= 200 and sum(1 for count in by_function.values() if count) >= 9
    # The first scenario in the catalogue's order is the one a branch is on record with.
    assert all(first.startswith(SMALL[0] + reach.WITNESS) for branch, (_count, first) in taken.items()
               if branch in parts[SMALL[0]]['reached'])
    assert reach.reach_digest(taken) == reach.reach_digest(reach.merged(parts, SMALL))


def test_measured_again_in_this_process_the_same_scenarios_take_the_same_branches_first_in_the_same_sequences():
    again = reach.measure(SMALL, catalogue.events())
    first = measured()
    assert {name: each['reached'] for name, each in again.items()} == {
        name: each['reached'] for name, each in first.items()}
    assert [each['digest'] for each in again.values()] == [each['digest'] for each in first.values()]


def test_a_tier_2_that_was_only_these_scenarios_is_named_branch_by_branch_for_what_it_no_longer_takes():
    """THE GATE'S TEETH, on a real measurement. Were tier 2 to shrink to these two scenarios (an
    alphabet lost its symbols, scenarios were dropped), every branch that only the rest of
    it takes would be named as no longer reached, each with the sequence that used to take
    it: as many of them as the ledger has reached and these two do not."""
    taken = reach.merged(measured(), SMALL)
    fails, _said = reach.compare(LEDGER, taken, complete=True)
    assert len(fails) == LEDGER['reached'] - len(taken) > 100
    assert all(fail.startswith('NO LONGER REACHED: ') and 'first in ' in fail for fail in fails)
    # Nothing they DO take is among them, and the two together are everything that is on record. Among what is
    # lost, by name: the flip of the approve path, which no sequence of these two scenarios' alphabets is one of
    # where there is no risk gate (the oversized exit is refused its opening half there, and is no success).
    lost = {fail.split(' (line ', 1)[0].removeprefix('NO LONGER REACHED: ') for fail in fails}
    assert lost.isdisjoint(taken) and lost | set(taken) == set(reach_on_record())
    assert "Trader._place_flip_split :: if open_result.is_success() #1 -> true" in lost


def test_a_ledger_that_says_not_reached_of_a_branch_these_scenarios_take_is_named_as_behind():
    """The other direction, on the same measurement: the ledger is doctored to say of one branch
    these scenarios take that nothing takes it (with a line, signed). The checker has nothing
    against such a ledger; the measurement names it."""
    taken = reach.merged(measured(), SMALL)
    ledger = copy.deepcopy(LEDGER)
    branch = sorted(taken)[0]
    function = branch.split(' :: ', 1)[0]
    held_of(ledger)[branch].clear()
    held_of(ledger)[branch].update(scenarios=0, why='needs: a symbol nobody has thought of yet', signed='a test')
    ledger['functions'][function]['reached'] -= 1
    ledger['reached'] -= 1
    assert reach.faults(ledger, SOURCE) == []
    fails, _said = reach.compare(ledger, taken, complete=False)
    assert len(fails) == 1 and fails[0].startswith(f'REACHED, and the ledger says it is not: {branch} ')
    assert "'needs: a symbol nobody has thought of yet'" in fails[0]


def test_a_branch_on_record_as_reached_is_taken_when_the_sequence_on_record_for_it_is_played():
    """THE REACHED HALF OF THE LEDGER, replayed: the gate "a branch that stops being reached
    fails", in seconds and in the default suite. Every branch that ran is on record with the
    first sequence that ran it: 66 sequences answer for all 395. Each is a sequence of a
    scenario of tier 2, over its alphabet and within its depth (held above); each is played
    here as the exploration plays it (``explore.play``: the scenario's world, start, broker
    and what is given; a world of its own; every symbol has to APPLY, or it is no sequence of
    the exploration and this fails), under the instrument, and takes every branch it is on
    record for. A sequence the exploration plays, that takes the branch: so tier 2 reaches
    it, and that does not rest on the half-hour measurement. Were a symbol to leave an
    alphabet, a scenario to be dropped or cut shorter, or the code to stop going that way
    in that sequence, the branch is named here. (What this cannot say is the other direction:
    that nothing ELSE is reached. That is ``check``'s, and takes the whole exploration.)"""
    by: dict = {}
    for name, each in held_of(LEDGER).items():
        if each['scenarios']:
            by.setdefault(each['first'], []).append(name)
    assert not_taken(by) == []
    assert (len(by), sum(len(branches) for branches in by.values())) == (66, 395)
    # 46 of the 66 are sequences of scenarios tier 1 explores too (they answer for 360 of the branches); the
    # other 20 are of scenarios only tier 2 has, played here all the same: one world each.
    shared = [witness for witness in by if catalogue.SCENARIOS[witness.partition(reach.WITNESS)[0]].tier == 1]
    assert (len(shared), sum(len(by[witness]) for witness in shared)) == (46, 360)


def not_taken(by) -> list:
    """Each sequence of ``by`` ({'scenario :: a > b': the branches it is on record for}) played as
    the exploration plays it, under the instrument: what it does NOT take of its branches."""
    missed = []
    with reach.Instrument(reach.analyses(live=True)) as instrument:
        for witness, branches in by.items():
            scenario, _, sequence = witness.partition(reach.WITNESS)
            instrument.begin()
            play(catalogue.SCENARIOS[scenario], tuple(sequence.split(reach.SEPARATOR)), catalogue.events())
            took = set(instrument.taken())
            missed += [f'{witness} does not take {branch}' for branch in branches if branch not in took]
    return missed


def test_a_sequence_that_does_not_take_the_branch_it_is_on_record_for_is_named_and_one_that_is_none_is_refused():
    """The replay has teeth. The two branches that hang on one scenario each are given each
    other's sequence: neither takes the other's branch, and each is named. And a sequence
    whose symbol does not APPLY where its turn comes (here: a partial fill, with nothing
    working) is no sequence of the exploration: it is refused, and is not "played" to nothing."""
    held = held_of(LEDGER)
    one, other = [name for name, each in held.items() if each['scenarios'] == 1]
    first, second = held[one]['first'], held[other]['first']
    assert not_taken({first: [one], second: [other]}) == []
    assert not_taken({first: [other], second: [one]}) == [f'{first} does not take {other}',
                                                         f'{second} does not take {one}']
    scenario = first.partition(reach.WITNESS)[0]
    assert catalogue.SCENARIOS[scenario].family.given == () and first.startswith(f'{scenario}{reach.WITNESS}simple.')
    with pytest.raises(ExploreError, match='partial does not apply after the start'):
        not_taken({f'{scenario}{reach.WITNESS}partial': [one]})


def test_a_scenario_that_is_not_its_record_is_not_measured(monkeypatch):
    """The ledger is of the exploration that is PINNED. A scenario that does not come to its
    record under the instrument (here: its record is made to say one sequence more) is
    refused, and nothing of it is taken for a measurement."""
    pinned = reach.expected()
    name = SMALL[0]
    monkeypatch.setattr(reach, 'expected', lambda: {**pinned, name: dataclasses.replace(
        pinned[name], sequences=pinned[name].sequences + 1)})
    with pytest.raises(reach.ReachError, match='is not its record under the instrument'):
        reach.measure([name], 'memory')


# ---------------------------------------------------------------------------
# Taking the ledger again: what becomes of a line
# ---------------------------------------------------------------------------

def test_a_ledger_taken_again_from_the_same_measurement_is_the_same_ledger_lines_and_all():
    ledger, notes = reach.build(SOURCE, reach_on_record(), LEDGER['measured'], LEDGER)
    assert ledger == LEDGER and notes == []
    # ... to the byte: the file is what the script writes of it (a decision is three lines, in one order).
    assert reach.LEDGER.read_text() == reach.written(ledger)
    # ... and with no earlier ledger, the same without its lines: every branch that did not run is NO LINE.
    bare, notes = reach.build(SOURCE, reach_on_record(), LEDGER['measured'])
    assert notes == [] and (bare['reached'], bare['branches']) == (LEDGER['reached'], LEDGER['branches'])
    missing = [fault for fault in reach.faults(bare, SOURCE) if 'NO LINE' in fault]
    assert len(missing) == len(reach.faults(bare, SOURCE)) == LEDGER['branches'] - LEDGER['reached']


def test_a_line_is_carried_to_the_branch_it_was_written_for_and_to_no_other():
    """Taken again: a branch that now RUNS retires its line (said); a line whose decision is in
    a statement that was edited, or whose test has another number of siblings than it had, is
    NOT carried (said, with its text, so that a person reads it again); a line whose decision
    is gone is said. Nothing is carried silently to something it was not written for."""
    name = an_unreached(LEDGER, probed=True)
    why = held_of(LEDGER)[name]['why']
    # 1. it runs now
    now = {**reach_on_record(), name: (2, 'a-scenario :: a > b')}
    ledger, notes = reach.build(SOURCE, now, LEDGER['measured'], LEDGER)
    assert held_of(ledger)[name] == {'scenarios': 2, 'first': 'a-scenario :: a > b'}
    assert notes == [f'now reached, and its line is retired: {name} (it was: {why})']
    assert ledger['reached'] == LEDGER['reached'] + 1 and reach.faults(ledger, SOURCE) == []
    # 2. the statement its decision is in was another one when the line was written
    earlier = copy.deepcopy(LEDGER)
    entry = next(decision for _function, entry in earlier['functions'].items() for decision in entry['decisions']
                 if any(decision[outcome] is held_of(earlier)[name] for outcome in reach.OUTCOMES[decision['kind']]))
    entry['within'] = 'if something_else_entirely:'
    ledger, notes = reach.build(SOURCE, reach_on_record(), LEDGER['measured'], earlier)
    assert held_of(ledger)[name] == {'scenarios': 0, 'why': '', 'signed': ''}
    assert f'NOT carried (its statement, or the tests like it, changed): {name}; the line was: {why}' in notes
    assert any(fault.startswith(f'{name}: NO LINE') for fault in reach.faults(ledger, SOURCE))
    # 3. the decision the line was written for is not in the source any more
    earlier = copy.deepcopy(LEDGER)
    function = name.split(' :: ', 1)[0]
    gone = dict(earlier['functions'][function]['decisions'][0], kind='if', test='a_test_that_was_deleted', nth=1,
                true={'scenarios': 0, 'why': 'needs: what it needed', 'signed': 'somebody'},
                false={'scenarios': 1, 'first': 'a-scenario :: a'})
    earlier['functions'][function]['decisions'].append(gone)
    ledger, notes = reach.build(SOURCE, reach_on_record(), LEDGER['measured'], earlier)
    assert ledger == LEDGER
    assert notes == [f'its branch is gone from the source: {function} :: if a_test_that_was_deleted #1 -> true; '
                     'the line was: needs: what it needed']


def test_taking_the_ledger_again_never_makes_a_lost_branch_quiet():
    """``record`` is how a ledger is brought up to date, and it must not be how a branch that
    stopped being reached disappears. A branch that ran when the earlier ledger was taken and
    does not run now is SAID, with the sequence that used to take it; it gets no line from
    anywhere, so the ledger that was written is not whole (the command ends with 1) until a
    person has written what the branch needs now."""
    lost = a_reached(LEDGER)
    then = held_of(LEDGER)[lost]
    now = {name: each for name, each in reach_on_record().items() if name != lost}
    ledger, notes = reach.build(SOURCE, now, LEDGER['measured'], LEDGER)
    assert notes == [f'NO LONGER REACHED, and it has no line: {lost} (it ran in {then["scenarios"]} scenarios, '
                     f'first in {then["first"]})']
    assert held_of(ledger)[lost] == {'scenarios': 0, 'why': '', 'signed': ''}
    assert ledger['reached'] == LEDGER['reached'] - 1
    (fault,) = reach.faults(ledger, SOURCE)
    assert fault.startswith(f'{lost}: NO LINE.')


def test_a_line_of_one_of_several_tests_alike_is_not_carried_when_their_number_changed():
    """``if entry_trade is None`` is four decisions of one function, told apart by their order.
    Had there been five when a line was written for the fourth, the fourth of today may be
    another one: no line of any of them is carried."""
    function, test = 'Trader._place_expressive_order', 'entry_trade is None'
    alike = [decision for decision in LEDGER['functions'][function]['decisions'] if decision['test'] == test]
    assert [decision['nth'] for decision in alike] == [1, 2, 3, 4]
    names = [f'{function} :: if {test} #{nth} -> true' for nth in (1, 2, 3, 4)]
    unreached = [name for name in names if not held_of(LEDGER)[name]['scenarios']]
    assert unreached, 'none of the four is unreached any more: another test is to stand for this one'
    earlier = copy.deepcopy(LEDGER)
    earlier['functions'][function]['decisions'].append(dict(alike[-1], nth=5))
    ledger, notes = reach.build(SOURCE, reach_on_record(), LEDGER['measured'], earlier)
    assert all(held_of(ledger)[name] == {'scenarios': 0, 'why': '', 'signed': ''} for name in unreached)
    assert sum(1 for note in notes if note.startswith('NOT carried')) == len(unreached)


def test_lines_are_put_on_branches_that_did_not_run_and_on_no_other_and_each_is_signed():
    ledger, _notes = reach.build(SOURCE, reach_on_record(), LEDGER['measured'])
    first, second = an_unreached(LEDGER, probed=True, tag='needs: '), an_unreached(LEDGER, tag='out of scope: ')
    probe = held_of(LEDGER)[first]['probe']
    lines = {first: {'why': 'needs: a symbol the catalogue has', 'probe': probe},
             second: 'out of scope: nothing takes it, and here is why'}
    assert reach.sign(ledger, lines, 'a reviewer, today') == []
    assert held_of(ledger)[first] == {'scenarios': 0, 'why': 'needs: a symbol the catalogue has',
                                      'signed': 'a reviewer, today', 'probe': probe}
    assert held_of(ledger)[second] == {'scenarios': 0, 'why': 'out of scope: nothing takes it, and here is why',
                                       'signed': 'a reviewer, today'}
    # Refused, and then NOTHING is put anywhere: a branch that ran, one the ledger does not have, a line of no
    # kind, a probe with the wrong kind of line, and no signature.
    untouched = copy.deepcopy(ledger)
    for bad, said in (({a_reached(LEDGER): 'needs: nothing'}, 'it is reached: a line is for a branch that is not'),
                      ({'Trader.nothing :: if x #1 -> true': 'needs: x'}, 'the ledger has no such branch'),
                      ({second: 'it cannot happen'}, 'a line says "needs: ..." or "out of scope: ..."'),
                      ({second: {'why': 'out of scope: because', 'probe': probe}}, 'a sequence is with a line that'),
                      ({second: {'why': 'needs: x', 'evidence': 1}}, 'a line is its text, or {why, probe}')):
        wrong = reach.sign(ledger, {first: 'needs: this one is fine', **bad}, 'somebody')
        assert len(wrong) == 1 and said in wrong[0] and ledger == untouched
    assert reach.sign(ledger, {first: 'needs: this one is fine'}, '  ') == ['a line is signed: say by whom (--by)']


def a_copy_of_the_ledger(tmp_path, monkeypatch, ledger=None) -> Path:
    """The commands read and write THE ledger: for a test they are pointed at a copy of it."""
    path = tmp_path / 'execution_reach_baseline.json'
    path.write_text(reach.written(LEDGER if ledger is None else ledger))
    monkeypatch.setattr(reach, 'LEDGER', path)
    return path


def test_whoever_has_read_every_line_signs_them_all_as_they_stand(tmp_path, monkeypatch, capsys):
    """The lines on file are signed by the build that wrote them, and say that their owner has
    not read them yet. ``sign --all --by WHO`` is the owner's act once they have: every line as
    it stands, with its probe, under their name; nothing else of the ledger moves. It is not
    a way round a line that is missing: a ledger with a branch that has none is not signed at
    all."""
    path = a_copy_of_the_ledger(tmp_path, monkeypatch)
    assert {each['signed'] for each in held_of(LEDGER).values() if not each['scenarios']} == {
        'C13 build, 2026-12-12 (not yet reviewed by the owner)'}
    assert reach.main(['sign', '--all', '--by', ' the owner, 2026-12-14 ']) == 0
    assert capsys.readouterr().out.strip() == 'signed; 0 branches that did not run have no line yet'
    signed = reach.read_ledger()
    assert reach.faults(signed, SOURCE) == []
    assert held_of(signed) == {name: each if each['scenarios'] else {**each, 'signed': 'the owner, 2026-12-14'}
                               for name, each in held_of(LEDGER).items()}
    assert {key: signed[key] for key in signed if key != 'functions'} == {
        key: LEDGER[key] for key in LEDGER if key != 'functions'}
    # One or the other: lines from a file, or every line as it stands.
    assert reach.main(['sign', '--by', 'somebody']) == 2
    assert reach.main(['sign', str(tmp_path / 'lines.json'), '--all', '--by', 'somebody']) == 2
    assert reach.main(['sign', str(tmp_path / 'no-such-lines.json'), '--by', 'somebody']) == 2
    assert capsys.readouterr().err.count('execution_reach: ') == 3
    # A ledger with lines missing is not signed, and is left as it was.
    bare, _notes = reach.build(SOURCE, reach_on_record(), LEDGER['measured'])
    path.write_text(reach.written(bare))
    assert reach.main(['sign', '--all', '--by', 'somebody']) == 1
    assert capsys.readouterr().out.startswith('nothing was signed (245):')
    assert reach.read_ledger() == bare


def test_the_check_ends_with_1_for_a_lost_branch_an_untrue_line_or_a_failed_probe_and_with_0_when_the_ledger_holds(
        tmp_path, monkeypatch, capsys):
    """``check`` as it is run, on a measurement that is HANDED to it (taking one is the half
    hour; that it takes the right one is the tests above and the three whole runs). The
    ledger's own reach: status 0, and it says the ledger holds. One branch fewer: status 1,
    and the branch is named as no longer reached. One more: status 1, and the line that is
    not true any more is named. A probe that does not take its branch: status 1. And a ledger
    that is not of the source is status 1 before anything is measured at all."""
    then = reach_on_record()
    handed: dict = {'reach': then, 'probes': [], 'measured': 0}

    def measured_for_it(_arguments, names):
        handed['measured'] += 1
        assert names == [scenario.name for scenario in catalogue.scenarios(2)]
        return handed['reach'], LEDGER['measured']
    monkeypatch.setattr(reach, '_measured', measured_for_it)
    monkeypatch.setattr(reach, 'hold_probes', lambda _ledger, _events: list(handed['probes']))
    assert reach.main(['check']) == 0
    out = capsys.readouterr().out
    assert out.endswith("tier 2 of the exploration is its ledger, and each of the ledger's 43 probes takes its "
                        'branch\n')
    assert ['all', 'of', 'them', '395', '/', '640'] in [line.split() for line in out.splitlines()]
    lost, gained = a_reached(LEDGER), an_unreached(LEDGER)
    handed['reach'] = {name: each for name, each in then.items() if name != lost}
    assert reach.main(['check']) == 1
    out = capsys.readouterr().out
    assert '1 differences between the exploration and its ledger' in out and f'NO LONGER REACHED: {lost} (' in out
    assert f'first in {then[lost][1]}' in out
    handed['reach'] = {**then, gained: (2, 'a-scenario :: a > b')}
    assert reach.main(['check']) == 1
    assert f'REACHED, and the ledger says it is not: {gained} (' in capsys.readouterr().out
    handed.update(reach=then, probes=['A PROBE DOES NOT TAKE ITS BRANCH: a branch\n      the probe: a probe'])
    assert reach.main(['check']) == 1
    assert 'A PROBE DOES NOT TAKE ITS BRANCH: a branch' in capsys.readouterr().out
    assert handed['measured'] == 4
    # A ledger that is not of the source as it stands: nothing is measured, and it is not a pass.
    doctored = copy.deepcopy(LEDGER)
    held_of(doctored)[gained].update(signed='')
    a_copy_of_the_ledger(tmp_path, monkeypatch, doctored)
    handed.update(reach=then, probes=[])
    assert reach.main(['check']) == 1 and reach.main(['static']) == 1
    assert capsys.readouterr().out.count(f'{gained}: its line is not signed') == 2
    assert handed['measured'] == 4


# ---------------------------------------------------------------------------
# THE PROBES
# ---------------------------------------------------------------------------

def test_the_probes_of_the_ledger_take_the_branches_they_are_the_lines_of():
    """A line with a probe says: the model can ALREADY do something that takes this branch, and
    no scenario does it. That is a measurement, and it is taken here, of every one of them:
    each probe is played alone in a world of its own, under the instrument (a sequence as
    the exploration plays one, on this tier's event table; a cell as the chokepoint table
    runs one), and takes every branch it is the line of."""
    lines = reach.probes_of(LEDGER)
    probes = list({json.dumps(probe, sort_keys=True): probe for _name, probe in lines}.values())
    took = reach.play_probes(probes, catalogue.events())
    assert reach.hold_probes(LEDGER, took=took) == []
    by = {json.dumps(probe, sort_keys=True): each for probe, each in zip(probes, took)}
    assert all(name in by[json.dumps(probe, sort_keys=True)] for name, probe in lines)      # (said again, by hand)
    # 43 lines, 26 probes: 22 lines are 16 sequences and 21 are 10 cells of the chokepoint table. Thirteen
    # of the sequences are one caller action alone (a cell of the single-step product); two are three symbols in
    # a world the catalogue has the parts of and has not put together; one is four symbols long.
    sequences = [probe for probe in probes if 'cell' not in probe]
    assert (len(lines), len(probes), len(sequences)) == (LINES[0] + LINES[2], 26, 16)
    assert sorted(len(probe['then']) for probe in sequences) == [1] * 13 + [3, 3, 4]
    assert sorted({probe['world'] for probe in sequences} - set(catalogue.WORLDS)) == ['approval-required+quote-silent']
    # None of them takes its branch by taking everything: each leaves most of the ten functions' branches alone.
    assert all(0 < len(each) < LEDGER['branches'] / 3 for each in took)


def test_a_probe_that_does_not_take_its_branch_is_named_with_what_it_is():
    """A line's probe is swapped for another line's (both are probes of the ledger, and both run):
    the branch is not taken by it, and the line is named with the probe it carries."""
    lines = reach.probes_of(LEDGER)
    name, probe = next((each, its) for each, its in lines if 'cell' not in its)
    other_name, other = next((each, its) for each, its in lines if 'cell' in its)
    took = reach.play_probes([probe, other])
    assert name in took[0] and other_name in took[1] and name not in took[1] and other_name not in took[0]
    ledger = copy.deepcopy(LEDGER)
    for branch, held in held_of(ledger).items():
        held.pop('probe', None)
    held_of(ledger)[name]['probe'] = other
    assert reach.probes_of(ledger) == [(name, other)]
    fails = reach.hold_probes(ledger, took=[took[1]])
    assert fails == [f'A PROBE DOES NOT TAKE ITS BRANCH: {name}\n      the probe: {reach.probe_text(other)}']
    # ... and with its own probe back, nothing is said.
    held_of(ledger)[name]['probe'] = probe
    assert reach.hold_probes(ledger, took=[took[0]]) == []


def test_a_probe_names_what_the_catalogue_has_and_is_a_sequence_the_model_can_play_or_is_refused():
    with pytest.raises(reach.ReachError, match='which the catalogue does not have'):
        reach.play_probes([{'world': 'nominal', 'start': 'long-100', 'then': ['simple.sell-41-mkt']}])
    with pytest.raises(reach.ReachError, match='which the catalogue does not have'):
        reach.play_probes([{'world': 'nominal+overnight+nowhere', 'start': 'long-100', 'then': ['simple.sell-40-mkt']}])
    with pytest.raises(reach.ReachError, match='is no value of its column of the chokepoint table'):
        reach.play_probes([{'cell': [False, 'open', 'passed', 'market', 'pinned', 'on-the-moon']}])
    # A symbol that does not APPLY where its turn comes (a partial fill, with nothing working): no sequence.
    with pytest.raises(reach.ReachError, match='is no sequence the model can play: .*partial does not apply'):
        reach.play_probes([{'world': 'nominal', 'start': 'flat', 'then': ['partial']}])


def test_the_probes_that_are_sequences_nobody_else_plays_are_judged_and_nothing_stands_in_them():
    """A probe is about REACH, and the script asks nothing else of it. But three of the sequences
    are longer than one symbol, in a world or at a depth that no scenario has, so nobody else
    plays them: here each is judged as the exploration judges a sequence (the specification,
    strictly, after every step and a second after the last; any pinned finding may answer).
    Nothing stands in any of them and no finding answers for anything. Were that to change it
    would be a verdict about the order path, to be pinned as one (the design, section 9): not
    something a file about reach may pass over. (The thirteen that are one caller action are
    cells of the single-step product, which the model's own table judges.)"""
    model = reach.harness()
    longer = [probe for probe in {json.dumps(probe, sort_keys=True): probe
                                  for _name, probe in reach.probes_of(LEDGER)}.values()
              if 'cell' not in probe and len(probe['then']) > 1]
    assert len(longer) == 3
    orders = []
    for probe in longer:
        played = play(reach.scenario_of(model, probe), tuple(probe['then']), catalogue.events())
        assert (played.stands, played.answered) == ((), ()), reach.probe_text(probe)
        assert played.judged > len(probe['then']), reach.probe_text(probe)
        orders.append(played.orders)
    assert sorted(orders) == [1, 2, 2]                          # (each put an order on the wire: judged of something)


# ---------------------------------------------------------------------------
# THE LINES THAT NAME A REQUEST NO SYMBOL MAKES
# ---------------------------------------------------------------------------

MARKET = {'order_type': 'MARKET', 'outside_rth': True, 'allow_overnight': False}
LIMIT = {'order_type': 'LIMIT', 'limit_price': 9.0, 'outside_rth': True, 'allow_overnight': False}
T, E = 'Trader.', 'TradeExecutioner.'


def _nameless(**fields) -> Contract:
    """The first instrument, routed, with a field of the contract another way."""
    return Contract(**{'secType': 'STK', 'conId': X.conid, 'symbol': X.symbol, 'exchange': 'SMART',
                       'primaryExchange': X.listing, 'currency': 'USD', **fields})


def _asked(method: str, *arguments, **keywords):
    return lambda world: world.request(method, *arguments, **keywords)


def _twice(first, second):
    return lambda world: (first(world), second(world))


# what the request is -> (what is held, how it is made, the branches its lines are of). Each is a request that NO
# symbol of the catalogue makes, made through the service's own entry point (but one, said there).
REQUESTS = {
    'an intent id that is a number': (100, _asked(
        'place_expressive_order', catalogue.contract(X), 'SELL', 40.0, MARKET, client_intent_id=7),
        [T + '_run_order_intent :: if isinstance(intent_id, str) #1 -> false']),
    'an intent id of 200 bytes': (100, _asked(
        'place_expressive_order', catalogue.contract(X), 'SELL', 40.0, MARKET, client_intent_id='x' * 200),
        [T + '_run_order_intent :: if len(intent_id.encode()) > 160 #1 -> true']),
    'an intent id with the reserved delimiter in it': (100, _asked(
        'place_expressive_order', catalogue.contract(X), 'SELL', 40.0, MARKET, client_intent_id='a|mmr:b'),
        [T + "_run_order_intent :: if '|mmr:' in intent_id #1 -> true"]),
    'an intent id asked again with another request': (100, _twice(
        _asked('place_expressive_order', catalogue.contract(X), 'SELL', 40.0, {**LIMIT, 'limit_price': 11.0},
               client_intent_id='a1'),
        _asked('place_expressive_order', catalogue.contract(X), 'SELL', 41.0, {**LIMIT, 'limit_price': 11.0},
               client_intent_id='a1')),
        [T + '_run_order_intent :: except ValueError #1 -> caught']),
    # (Past the service's codec, which this one does not cross: the order path is asked itself.)
    'a quantity that is a Decimal': (100, lambda world: world.call(world.trader.place_expressive_order(
        catalogue.contract(X), 'SELL', Decimal('40'), dict(MARKET), client_intent_id='a1')),
        [T + '_run_order_intent :: if isinstance(value, Action) #1 -> false']),
    'an entry whose execution spec has a field nobody has': (100, _asked(
        'place_expressive_order', catalogue.contract(X), 'SELL', 40.0, {**MARKET, 'colour': 'red'},
        client_intent_id='a1'),
        [T + '_place_expressive_order :: except (TypeError, ValueError) #1 -> caught']),
    'an entry that is good till cancelled': (100, _asked(
        'place_expressive_order', catalogue.contract(X), 'SELL', 40.0, {**LIMIT, 'limit_price': 11.0, 'tif': 'GTC'},
        client_intent_id='a1'),
        [T + "_place_expressive_order :: if spec.tif in ('GTC', 'GTD') #1 -> true"]),
    'an entry whose trailing stop is an amount': (0, _asked(
        'place_expressive_order', catalogue.contract(X), 'BUY', 100.0,
        {**LIMIT, 'exit_type': 'TRAILING_STOP', 'trailing_stop_amount': 0.5}, client_intent_id='a1'),
        [T + '_place_expressive_order :: if spec.trailing_stop_percent #1 -> false',
         T + '_place_expressive_order :: if spec.trailing_stop_amount #1 -> true']),
    'an opening entry with its stop on the wrong side': (0, _asked(
        'place_expressive_order', catalogue.contract(X), 'BUY', 100.0,
        {**LIMIT, 'exit_type': 'STOP_LOSS', 'stop_loss_price': 12.0}, client_intent_id='a1'),
        [T + '_place_expressive_order :: if geometry_errors #1 -> true']),
    'an exit on a contract that names no security type': (100, _asked(
        'place_expressive_order', _nameless(secType=''), 'SELL', 40.0, MARKET, client_intent_id='a1'),
        [T + '_place_expressive_order :: if contract.secType #1 -> false']),
    'an open on a contract that names no security type': (0, _asked(
        'place_expressive_order', _nameless(secType=''), 'BUY', 40.0, LIMIT, client_intent_id='a1'),
        [T + '_place_expressive_order :: if contract.secType #2 -> false',
         T + '_place_expressive_order :: if contract.secType #3 -> false',
         T + 'margin_checks :: if contract.secType #1 -> false']),
    'a direct order with neither a quantity nor an amount': (100, _asked(
        'place_order_simple', catalogue.contract(X), 'SELL', None, None, None, market_order=True,
        client_intent_id='a1'),
        [T + '_place_order_simple :: if equity_amount is not None #1 -> false']),
    'a protective order of a type nobody has': (100, _asked(
        'place_standalone_order', catalogue.contract(X), 'SELL', 100.0, 'MKT', client_intent_id='a1'),
        [T + "_place_standalone_order :: if order_type == 'LMT' #1 -> false"]),
    'a protective trailing stop by an amount': (100, _asked(
        'place_standalone_order', catalogue.contract(X), 'SELL', 100.0, 'TRAIL', aux_price=0.5, client_intent_id='a1'),
        [T + '_place_standalone_order :: if trailing_percent #1 -> false',
         T + '_place_standalone_order :: if aux_price #1 -> true']),
    # (What the catalogue SETS ASIDE as `malformed.protect.no-trail`, for finding FN-Y: it is no symbol.)
    'a protective trailing stop that states no trail at all': (100, _asked(
        'place_standalone_order', catalogue.contract(X), 'SELL', 100.0, 'TRAIL', client_intent_id='a1'),
        [T + '_place_standalone_order :: if aux_price #1 -> false']),
    'a protective order on a contract that names no conId': (100, _asked(
        'place_standalone_order', catalogue.contract(X, 'no-conid'), 'SELL', 100.0, 'STP', aux_price=9.0,
        client_intent_id='a1'),
        [T + "_place_standalone_order :: if getattr(contract, 'conId', 0) #1 -> false",
         T + '_place_standalone_order :: if conid > 0 #1 -> false',
         T + '_place_standalone_order :: if held is None #1 -> true']),
    'a protective order on a contract whose conId is no number': (100, _asked(
        'place_standalone_order', _nameless(conId='abc'), 'SELL', 100.0, 'STP', aux_price=9.0, client_intent_id='a1'),
        [T + '_place_standalone_order :: except Exception #1 -> caught',
         T + "_place_standalone_order :: if hasattr(self.executioner, 'pop_displaced') #2 -> true",
         T + '_place_standalone_order :: if note #2 -> false']),
    'a resize to a target that is no number': (100, _asked(
        'resize_position', catalogue.contract(X), float('nan'), client_intent_id='a1'),
        [T + '_resize_position :: if math.isfinite(target_quantity) #1 -> false']),
    'a resize to the other side of zero': (100, _asked(
        'resize_position', catalogue.contract(X), -50.0, client_intent_id='a1'),
        [T + '_resize_position :: if held * target_quantity < 0 #1 -> true']),
    'a resize on a contract that names no conId': (100, _asked(
        'resize_position', catalogue.contract(X, 'no-conid'), 50.0, client_intent_id='a1'),
        [T + '_resize_position :: if int(contract.conId or 0) <= 0 #1 -> true',
         T + '_resize_position :: if contract.conId #1 -> false']),
}
# ... and two the design leaves out of the loop (its section 13): what their lines say is out of scope, is them.
OUT_OF_THE_LOOP = {
    'an entry that is good till a date': (0, _asked(
        'place_expressive_order', catalogue.contract(X), 'BUY', 40.0,
        {**LIMIT, 'tif': 'GTD', 'good_till_date': '20261231 23:59:59'}, client_intent_id='a1'),
        [T + "_place_expressive_order :: if spec.tif == 'GTD' #1 -> true",
         T + '_place_expressive_order :: if spec.good_till_date #1 -> true',
         T + '_place_expressive_order :: if spec.good_till_date #2 -> true',
         T + "_place_expressive_order :: if _leg_tif == 'GTD' #1 -> true"]),
    'a direct order sized from an amount': (0, _asked(
        'place_order_simple', catalogue.contract(X), 'BUY', 500.0, None, None, market_order=True,
        client_intent_id='a1'),
        [T + '_place_order_simple :: if quantity is None #1 -> true',
         T + '_place_order_simple :: if quantity is None #2 -> true',
         T + '_place_order_simple :: if equity_amount is not None #1 -> true',
         T + '_place_order_simple :: if base_per_local is None #1 -> false',
         T + '_place_order_simple :: if base_per_local <= 0 #1 -> false']),
}


def taken_by(held: int, make) -> set:
    """The branches a request takes, alone in a world of its own (nothing wrong, a prompt broker,
    ``held`` shares of the first instrument). Nothing judges it: this is about what it reaches."""
    with reach.Instrument(reach.analyses(live=True)) as instrument:
        with World(positions={X: held} if held else {}) as world:
            instrument.begin()
            make(world)
            return set(instrument.taken())


@pytest.mark.parametrize('name', list(REQUESTS))
def test_a_line_that_names_a_request_no_symbol_makes_is_true_of_that_request(name):
    """A line without a probe names something the catalogue does not have, and so nothing plays
    it. Where what it names is a REQUEST (an intent id that is malformed, an execution spec
    with a field nobody has, a resize to the other side of zero), the request is made here,
    by hand, through the service's entry point: it takes the branches whose lines say it
    would, each of which the ledger has as not reached, with a line that says ``needs`` and
    no probe. (When the catalogue gets the symbol, the line gets its probe and this its
    retirement.)"""
    held, make, branches = REQUESTS[name]
    took = taken_by(held, make)
    lines = held_of(LEDGER)
    for branch in branches:
        assert branch in took, f'{name} does not take {branch}'
        line = lines[branch]
        assert not line['scenarios'] and line['why'].startswith('needs: ') and 'probe' not in line, branch


@pytest.mark.parametrize('name', list(OUT_OF_THE_LOOP))
def test_what_a_line_says_the_design_leaves_out_of_the_loop_is_the_request_it_names(name):
    held, make, branches = OUT_OF_THE_LOOP[name]
    took = taken_by(held, make)
    lines = held_of(LEDGER)
    for branch in branches:
        assert branch in took, f'{name} does not take {branch}'
        line = lines[branch]
        assert not line['scenarios'] and 'probe' not in line, branch
        assert line['why'].startswith('out of scope: ') and 'not in the loop (the design, section 13)' in line['why']


def test_the_lines_that_nothing_plays_are_counted_by_what_holds_them():
    """107 lines name a symbol the catalogue does not have, so no probe plays them. 70 of them name
    what a LATER component is to bring (67 a storage fault, a kill point or a second caller:
    the faults component's; 3 a broker read that is no number: the executor component's). 29
    are held to the request they name, by the tests above. EIGHT rest on reading alone, and
    are named here so that they are a list and not a feeling: each needs something the
    simulated gateway does not have (a second account, a second client, an order it reports
    in an OCA group, an order that has ended in its open-orders answer) or a database the
    code under test did not make."""
    lines = held_of(LEDGER)
    prose = {name: each['why'] for name, each in lines.items()
             if not each['scenarios'] and 'probe' not in each and each['why'].startswith('needs: ')}
    assert len(prose) == LINES[1] == 107
    later = {name for name, why in prose.items() if 'C18' in why or 'C17' in why}
    by_request = {branch for _held, _make, branches in REQUESTS.values() for branch in branches}
    assert by_request <= set(prose) and not by_request & later
    assert (len(later), sum(1 for name in later if 'C18' in prose[name]), len(by_request)) == (70, 67, 29)
    assert [name for name in prose if name not in later and name not in by_request] == [
        "Trader._resize_position :: if p.account == self.ib_account #1 -> false",
        "Trader._resize_position :: if t.order.account == self.ib_account #1 -> false",
        "Trader._resize_position :: if t.orderStatus.status not in {'Cancelled', 'ApiCancelled', 'Filled', "
        "'Inactive'} #1 -> false",
        "Trader.unobserved_reduction_quantity :: if verdict['scope_error'] #1 -> true",
        "TradeExecutioner._coordinate_reduction :: if t.order.orderId != order.orderId #1 -> false",
        "TradeExecutioner._coordinate_reduction :: if trade.order.ocaGroup #1 -> true",
        "TradeExecutioner._coordinate_reduction :: if trade.order.ocaType in (1, 2) #1 -> true",
        "TradeExecutioner._coordinate_reduction :: if trade.order.ocaType in (1, 2) #1 -> false",
    ]
    # ... and of the 95 that are out of scope with no cell of the table to show for it, nine are held to the
    # request they name (what the design leaves out of the loop, made by hand above); 86 are arguments.
    apart = {name for name, each in lines.items()
             if not each['scenarios'] and 'probe' not in each and each['why'].startswith('out of scope: ')}
    by_hand = {branch for _held, _make, branches in OUT_OF_THE_LOOP.values() for branch in branches}
    assert len(apart) == LINES[3] == 95 and by_hand <= apart and len(by_hand) == 9


# ---------------------------------------------------------------------------
# DETERMINISM, and the script as it is run
# ---------------------------------------------------------------------------

def run_script(*arguments: str, seed: str = '0', **more) -> subprocess.CompletedProcess:
    environment = {**os.environ, 'PYTHONHASHSEED': seed}
    return subprocess.run([sys.executable, str(SCRIPT), *arguments], cwd=REPOSITORY, env=environment,
                          capture_output=True, text=True, timeout=280, **more)


def test_two_more_processes_under_two_hash_seeds_measure_the_same_reach_to_the_digest(tmp_path):
    """One scenario, measured by the script as the reach check measures every scenario (a job in
    a process of its own, held to its record, merged, compared with the ledger), in two
    processes under two values of ``PYTHONHASHSEED``: the same branches, first by the same
    sequences, one digest. And that digest is the one this process gets. (One of the two is
    told where to keep what it measures, and keeps it; the other is not, and leaves nothing
    behind once its run is whole.)"""
    children = [subprocess.Popen(
        [sys.executable, str(SCRIPT), 'check', '--only', SMALL[0], '--events', 'memory', '--jobs', '1', *work],
        cwd=REPOSITORY, env={**os.environ, 'PYTHONHASHSEED': seed}, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
        text=True) for seed, work in (('1', ['--work', str(tmp_path / 'kept')]), ('20261212', []))]
    digests, said = [], []
    for child in children:
        out, err = child.communicate(timeout=280)
        assert child.returncode == 0, out[-2000:] + err[-2000:]
        assert '1 scenarios take nothing the ledger does not have as reached' in out
        digests += [line.split()[-1] for line in out.splitlines() if line.strip().startswith('reach digest')]
        said.append(err)
    here = reach.reach_digest(reach.merged(measured(), SMALL[:1]))
    assert digests == [here, here] and len(here) == 64
    assert len(list((tmp_path / 'kept').glob('measure-*.json'))) == 1
    own = re.search(r'is kept in (\S+) until the run is whole', said[1])
    assert own and 'mmr-execution-reach-' in own.group(1) and not Path(own.group(1)).exists()


def test_what_a_job_measured_is_used_again_for_the_same_tree_and_a_tree_that_changed_under_a_run_is_refused(
        tmp_path, monkeypatch):
    """Tier 2 is half an hour of four processes, so a run that was interrupted goes on from where
    it was: what a job wrote into the work directory is used again, and that job is not run.
    For the SAME tree only. A part that was measured on another tree is measured again; and
    when a job ends on another tree than the run began on (a file was edited while it ran:
    here the run is made to believe it began on another), the run is refused, since what it
    would merge is not a measurement of one tree."""
    said: list = []
    job, extra = [[SMALL[0]]], ['--events', 'memory']
    (first,) = reach.run_jobs('measure', job, extra, 1, tmp_path, said.append)
    assert first[SMALL[0]]['reached'] == measured()[SMALL[0]]['reached']        # another process: the same reach
    assert len(said) == 1 and said[0].startswith(f'[1/1] {SMALL[0]}: ')
    (part,) = tmp_path.glob('measure-*.json')
    assert json.loads(part.read_text())['fingerprint'] == reach.fingerprint()
    written_at = part.stat().st_mtime_ns
    (again,) = reach.run_jobs('measure', job, extra, 1, tmp_path, said.append)
    assert again == first and part.stat().st_mtime_ns == written_at
    assert said[1:] == [f'1 of 1 jobs were measured on this tree before, in {tmp_path}: used again']
    monkeypatch.setattr(reach, 'fingerprint', lambda: 'the tree as it was when the run began')
    with pytest.raises(reach.ReachError, match='was measured on another tree than this run began on'):
        reach.run_jobs('measure', job, extra, 1, tmp_path, said.append)
    assert part.stat().st_mtime_ns != written_at and len(said) == 3             # (it was not used again: measured)


def test_a_job_that_fails_or_hangs_ends_the_run_and_is_said_with_what_it_printed(tmp_path, monkeypatch):
    """A job that cannot measure what it was given (here: a scenario nobody has) fails the run:
    no job after it is started, and the run says which job it was and what it printed. It
    does not wait for ever for jobs it will never start. And a job that is still running
    after its limit (here: a limit of nothing) is killed and said, and is not waited for."""
    said: list = []
    with pytest.raises(reach.ReachError) as refused:
        reach.run_jobs('measure', [['no-such/scenario'], [SMALL[0]]], ['--events', 'memory'], 1, tmp_path, said.append)
    told = str(refused.value)
    assert told.startswith('a job failed (what the others measured is kept in ')
    assert 'the job of no-such/scenario ended with 2: ' in told and "KeyError: 'no-such/scenario'" in told
    assert said == [] and list(tmp_path.glob('measure-*.json')) == []         # (the second job was never started)
    monkeypatch.setattr(reach, 'JOB_LIMIT', 0.0)
    with pytest.raises(reach.ReachError, match=f'the job of {SMALL[0]} was still running after 0s, and was killed'):
        reach.run_jobs('measure', [[SMALL[0]]], ['--events', 'memory'], 1, tmp_path, said.append)
    assert said == [] and list(tmp_path.glob('measure-*.json')) == []


def test_the_fingerprint_of_a_tree_is_of_everything_a_measurement_depends_on_and_of_nothing_else(tmp_path, monkeypatch):
    """Production's code, the model (its record with it), the specification, the configuration
    the worlds are made from, the lock file and the script itself: an edit to any is another
    tree, and so is a file added to production. A document or another test is not."""
    tree = tmp_path / 'tree'
    files = {'trader/trading/order_math.py': 'x = 1\n', 'trader/data/store.py': 'y = 1\n',
             'tests/execution_model/world.py': 'z = 1\n', 'tests/execution_model/expected_counts.json': '{}\n',
             'tests/invariants/execution_spec.py': 'spec = 1\n', 'config_defaults/trader.yaml': 'a: 1\n',
             'uv.lock': 'version = 1\n', 'scripts/execution_reach.py': 'the instrument\n',
             'docs/notes.md': 'notes\n', 'tests/test_something_else.py': 'other = 1\n'}
    for name, text in files.items():
        (tree / name).parent.mkdir(parents=True, exist_ok=True)
        (tree / name).write_text(text)
    monkeypatch.setattr(reach, 'REPOSITORY', tree)
    monkeypatch.setattr(reach, 'SCRIPT', tree / 'scripts' / 'execution_reach.py')
    before = reach.fingerprint()
    assert reach.fingerprint() == before and len(before) == 64
    for name, text in files.items():
        (tree / name).write_text(text + '# edited\n')
        assert (reach.fingerprint() != before) == (name not in ('docs/notes.md', 'tests/test_something_else.py')), name
        (tree / name).write_text(text)
        assert reach.fingerprint() == before, name
    (tree / 'trader' / 'trading' / 'a_new_module.py').write_text('')
    assert reach.fingerprint() != before


def test_a_scenario_that_has_no_record_to_be_held_to_is_refused_before_anything_is_measured(tmp_path, monkeypatch):
    monkeypatch.setattr(reach, 'sequences_on_record', lambda: {})
    asked = types.SimpleNamespace(work=str(tmp_path), events='memory', jobs=1)
    with pytest.raises(reach.ReachError, match='1 scenarios have no record in expected_counts.json'):
        reach._measured(asked, SMALL[:1])
    assert list(tmp_path.iterdir()) == []


def test_the_static_check_runs_from_the_command_line_and_imports_nothing_of_the_code_it_is_about():
    """``static`` is the part of the reach check that takes seconds: the instrument's self-test
    and the ledger against the source. It reads the source as text: neither ``trader`` nor the
    model is imported, so it runs wherever the repository is checked out."""
    done = run_script('static')
    assert done.returncode == 0, done.stdout + done.stderr
    assert done.stdout.strip() == (
        f'the ledger is of the source as it stands: {LEDGER["reached"]} of {LEDGER["branches"]} branches reached, '
        f'and a signed line for each of the other {LEDGER["branches"] - LEDGER["reached"]}')
    probe = ('import importlib.util, sys;'
             'spec = importlib.util.spec_from_file_location("execution_reach", sys.argv[1]);'
             'module = importlib.util.module_from_spec(spec); sys.modules["execution_reach"] = module;'
             'spec.loader.exec_module(module);'
             'assert module.selftest() == [] and module.faults(module.read_ledger(), module.analyses()) == [];'
             'print(sorted(name for name in sys.modules if name.split(".")[0] in ("trader", "execution_model", '
             '"ib_async", "duckdb")))')
    done = subprocess.run([sys.executable, '-c', probe, str(SCRIPT)], cwd=REPOSITORY, capture_output=True, text=True,
                          timeout=120)
    assert done.returncode == 0 and done.stdout.strip() == '[]', done.stdout + done.stderr


def test_the_report_says_reached_of_total_for_each_function_and_every_line():
    done = run_script('report')
    assert done.returncode == 0, done.stderr
    lines = done.stdout.splitlines()
    for function, reached, branches in COMES_TO[:-1]:
        assert any(line.split()[:4] == [function, str(reached), '/', str(branches)] for line in lines), function
    held = held_of(LEDGER)
    whys = [each['why'] for each in held.values() if not each['scenarios']]
    assert all(any(why in line for line in lines) for why in whys[:10])
    assert sum(1 for line in lines if line.strip().startswith(('needs: ', 'out of scope: '))) == len(whys)
    assert done.stdout == reach.report(LEDGER) + '\n'


def test_what_cannot_be_measured_read_or_asked_for_as_it_was_is_status_2_and_never_a_verdict_or_a_pass(
        tmp_path, capsys, monkeypatch):
    """Status 1 is "the ledger does not hold", with every difference named. Whatever else goes
    wrong is status 2 and says what: a ledger that is not there or cannot be read, a scenario
    nobody has, more processes than the machine is shared for, and anything nobody foresaw
    (shown whole). None of them is a verdict about a branch, and none is a pass."""
    with pytest.raises(reach.ReachError, match='there is no ledger at'):
        reach.read_ledger(tmp_path / 'no-ledger.json')
    conflicted = tmp_path / 'conflicted.json'
    conflicted.write_text('<<<<<<< ours\n' + reach.written(LEDGER) + '=======\n{}\n>>>>>>> theirs\n')
    with pytest.raises(reach.ReachError, match='cannot be read as a ledger'):
        reach.read_ledger(conflicted)
    assert reach.main(['check', '--only', 'no-such/scenario', '--events', 'memory', '--jobs', '1']) == 2
    assert "execution_reach: no scenario is called ['no-such/scenario']" in capsys.readouterr().err
    assert reach.main(['check', '--only', SMALL[0], '--jobs', '5', '--work', str(tmp_path / 'work')]) == 2
    assert 'execution_reach: --jobs is 1 to 4: the machine is shared' in capsys.readouterr().err
    assert not (tmp_path / 'work').exists()                     # (refused before anything was made or measured)
    monkeypatch.setattr(reach, 'command_static', lambda _arguments: 1 / 0)
    assert reach.main(['static']) == 2
    assert 'ZeroDivisionError' in capsys.readouterr().err
