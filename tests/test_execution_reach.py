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
  changed: reached of total a function, the lines by their kind, and one digest over the
  reached half (every branch that ran, in how many scenarios, first in which sequence), which
  is the digest the whole measurement prints.
* THE GATE HAS TEETH, both ways and on real measurements: scenarios of tier 1 are explored
  under the instrument in this process, and (a) nothing they take is unknown to the ledger;
  (b) taken for the whole of tier 2 they are FEWER than tier 2, and every branch only the
  rest of it takes is named as no longer reached; (c) a ledger that says "not reached" of
  a branch they take is named as behind; (d) a count or a first sequence that is not the
  measurement's, and an exploration that is not the one on record, END THE CHECK WITH 1
  (they were notes, and a ledger with its counts edited was told that it holds). And the
  ledger's own checker names every way a ledger can be less than one: a line missing,
  unsigned or of no kind, a probe or a wait with the wrong kind of line, a decision that is
  not the source's, a sum that is not what it holds.
* WHICH SEQUENCE A BRANCH IS ON RECORD WITH is held to an account that shares no arithmetic
  with the measurement's: every sequence of a scenario played alone, in the exploration's
  order; the first that takes a branch. (With every branch put on record one sequence early,
  nothing here used to fail.)
* THE REACHED HALF IS REPLAYED, which is the gate itself in seconds: the 589 branches that
  ran are on record with 81 sequences, each a sequence of a scenario of tier 2 (over its
  alphabet, within its depth); each is a test, named by its sequence: it is played as the
  exploration plays it, under the instrument, takes the branches it answers for, and takes
  none that is on record as not reached. So a branch on record that tier 2 has stopped
  reaching by that sequence FAILS HERE, in the default suite.
* A LINE IS CARRIED TO THE BRANCH IT WAS WRITTEN FOR AND TO NO OTHER when the ledger is taken
  again; a branch that now runs retires its line.
* A LINE THAT CAN BE HELD TO SOMETHING, IS, AND BOTH WAYS. The 44 lines that carry a PROBE (a
  sequence the catalogue can spell, a cell of the chokepoint table) are measurements: every
  probe is played here, takes its branch, and takes no branch whose line says otherwise. The
  four sequences among them that nobody else plays are JUDGED as well, strictly, and nothing
  stands in any. (A fifth, in which a finding stood until a fix unit closed it, is no probe
  any more and is kept as that finding's regression test. And a sixth is no probe any more
  because a unit of the trunk of fast-batch-17 changed what it does: a direct order for more
  than was held, after a fill the broker has not reported as a position, where a proposal
  is asked for and no quote is to be had. It was refused, and nothing stood in it; a
  reduction waits for no quote now, and its reducing half is placed on the stale report. It
  is kept, pinned to exactly what stands, with a strict xfail that names the unit: D41. In
  the same world the same unit CUTS AN EXIT, which the review of that pin found: an order
  for 150 of the 200 that are held, asked while the report still says 100, went out whole
  and goes out for 100. The specification has no verdict on it, so it is pinned to what is
  sent and what the caller is told, with its own strict xfail.)
  85 more lines name a REQUEST no symbol makes (an
  intent id that is malformed, an exit on a contract the wire encoder cannot write, a flip
  whose refusal has a word of the caller's in it, an exit beside an order that another API
  client placed): each request is made by hand, through the service, takes the branches whose lines
  say it would, and takes NO OTHER branch that is on record as not reached but those a
  sequence or another request is on record for. That second half is what found seven lines
  untrue in review, and more after it: a line that said "a fault point inside a call", or
  "nothing takes it", of a branch a plain request takes. A second review found three more
  with requests these tables did not have (the net named each line once it was handed the
  request): they are in the tables now, and what the three had in common is a rule of its
  own. A decision that reads the WORDING of an error goes the way of whoever can put text
  there, and a caller can; so no such decision is left to a fault, or to "nothing takes it".
  And a sentence of a line that says what some request, or some other sequence, does or
  does not do, or how the last request of its probe ends, is held to that where it can be
  (three such sentences were false, in lines whose own claim about their branch stood, and
  two more were loose).
* WHAT CANNOT BE HELD TO ANYTHING IS COUNTED BY WHAT IT IS, NOT BY ITS WORDS. 150 lines say, in
  a field, which later component is to bring what they need; nothing that is played here
  takes one. EIGHT rest on reading alone, and are named.
* WHAT LOOKING FOR REACH FOUND IS NOT PASSED OVER. A file about reach judges nothing. But two
  of the requests leave the broker, or the process, in a state the strict specification has
  a verdict on (two findings, neither of them in the register yet: an order reserved and
  never sent, which defers every other exit for thirty seconds and leaves a stop that was
  working cancelled; an open that says it is forex). Each is
  judged here with no finding answering, held to exactly what the specification says, to
  the number, and has a strict xfail that names it and says what a fix looks like. (They
  were four. A leg price that is the unset sentinel, and a trailing amount that is, placed
  as a leg with no distance, were closed by BUG-246 on the trunk of fast-batch-17: each
  request is kept, held to being refused with nothing on the wire. And a fifth,
  which a probe showed, the record of displaced exits read by the next call, was closed by a
  fix unit: its sequence is kept, held to showing nothing.) And one request shows what the
  specification has no word for: the durable status of a flip is read off a word of the
  request. It is pinned as two requests that differ in that word and are journaled
  differently, with its strict xfail.
* ONE THING HERE WAS NOT FOUND BY LOOKING FOR REACH, and is pinned beside the finding against
  D41 because it is of that kind: what a unit of the trunk of fast-batch-17 changed for the
  caller of an exit, in sequences no record of tier 2 carries, with no verdict to show for
  it. Where an approved proposal is asked for, an exit that has filled and is asked again
  under its own intent id is told "nothing was sent" (BUG-182), beside the journal row that
  says it was. A review of the records found it in the nightly run's; its eight sequences
  are played here, each held to what is sent (nothing) and to what the caller is told, with
  a strict xfail that names the unit.
* WHAT LEFT THE TEN FUNCTIONS IS SAID. The verification packages moved 22 decisions of the
  ledger out of the placement functions into pure kernels. The ledger does not follow them,
  the script says which and what holds them instead, and a test here holds each of those
  claims to the tree.
* DETERMINISM, shown: the same scenario measured in two more processes under two values of
  ``PYTHONHASHSEED`` is the same reach, to the digest. And a measurement is of ONE tree: what
  a job measured is used again for the same production code, model, specification and script
  only, and a run whose tree changed under it is refused.

What is NOT here: the measurement of tier 2 itself, and so the other direction of the gate:
that tier 2 reaches NOTHING ELSE (every line is still true of it), and that each branch runs
in as many scenarios as the ledger says. The ledger on file is what ``record`` wrote; that
tier 2 still comes to it, both ways and to the count, is what ``check`` says, in half an
hour of four processes. And of the 129 lines that say a branch is out of scope with no cell
of the table to show for it, eighteen name a request the design leaves out of the loop, and
are held to it here; the rest (a test double's shape, a guard that the lines above it make
unreachable) are arguments, read by a person: nothing here can run what cannot be run. A
line of that kind can still be untrue. What has been tried against them, beside these tests,
is said where the ledger was last changed (its commits): some 48,000 sequences of the
catalogue's symbols and 17,000 requests made by hand, each alone in a world of its own; and,
after a second review, requests whose symbol or owner is a word production reads a status
off, on every entry point in every world, and the requests of these tables after eighteen
beginnings against seven brokers.

THE LEDGER OF THE TRUNK (2026-12-15) IS NOT SEARCHED AS THAT ONE WAS. It was taken again on
the tree that holds the fix units: 750 branches where there were 640, 431 of them reached.
189 of its 319 lines were carried from the ledger before, each to the branch it was written
for; 130 were written, or written again, from reading the trunk's code, and say so in their
signature. What was tried against those 130: every cell of the single-step product and of
the chokepoint table, one symbol more after each of the 91 sequences the ledger then held
(``suggest --deep``: 36 of the 319 branches were taken by something that was tried, and
each of them carries what takes it), and the requests of these tables, nine of which were
made for them. That is a few thousand worlds and some sixty requests, not sixty-five
thousand. One of the 130 was found untrue after it was signed, by the rule of this file
that a decision on the WORDING of an error is no fault's: it waited for a storage fault,
and a conId that is a text takes it. Others may be. Four of the lines that were CARRIED,
of three decisions, were untrue of the trunk, and were found by a request: both ways of a clause that had the name of another
clause (the one they were written for is in a kernel now); a branch that waited for a
storage fault which a plain request makes; and a branch that an earlier call's record used
to take, which a fix unit closed. A carried line is carried by the NAME of its decision,
and a name can outlive what it named.

THE LEDGER OF THE TRUNK OF FAST-BATCH-17 (the same day, 300 commits later) EVEN LESS. It was
taken again on the tree that holds the fix units of batches 12 to 17: 912 branches where
there were 750, 496 of them reached. 284 of its 416 lines were carried, each to the branch
it was written for; 132 were written, or written again, from reading that trunk's code, and
say so in their signature. What was tried against those 132: every cell of the single-step
product and of the chokepoint table (``suggest``: 34 of the 416 branches are taken by
something that was tried, and each carries what takes it), the requests of these tables,
nine of which were made or made again for them, and some thirty sequences and requests
played by hand while the lines were written. Twelve lines that were CARRIED were untrue of
that trunk, and none of them was found by reading the ledger. Two carried a probe that no
longer takes their branch (the script said so: a reduction waits for no quote now, and
what the sequence does instead is a finding against that unit, pinned in this file).
Seven named a request that a unit has closed (a leg that is IBKR's unset sentinel is
refused before anything is staged: BUG-246), one said of a request that it "ends before"
a clause which the request now reaches (an infinite conId, since the split of an order
reads it as unreadable): the requests said so, each by no longer doing what was listed for
it. One line was true and said too little. And one said that another API client's order
is recorded "as what it is" when a cancel cannot reach it, of a coordinator that no longer
cancels such an order at all (D38): THAT one no request and no probe could have named, and
it was found by connecting a second client by hand for the lines beside it. A line whose
branch nothing in the model takes is held by nothing, on this trunk as on the last.

AND THE LEDGER OF THE TRUNK OF FAST-BATCH-26 (2026-12-16, the final tree of the remediation:
nine batches of fix units more). 1,104 branches where there were 912, 583 of them reached;
365 of its 521 lines were carried and 156 say in their signature that they were written
(153) or written again (3) from reading that trunk's code. What was tried against them:
``suggest`` and ``suggest --deep`` (one symbol more after 105 held sequences: nothing that
was tried takes a branch whose line carries no probe), twenty-six sequences and twelve
requests played by hand while the lines were written and read again (among them six flips
on contracts no symbol has, looking for an opening half that RAISES with no fault: each
fails in its reducing half, at the send), and the requests of these tables, six of which
were made for them. TEN BRANCHES THAT WERE ON RECORD AS REACHED WERE NOT REACHED UNDER
THEIR NAME, and ``record`` named each: eight are the same branch under another number (a
unit added a decision with the same test before it), and TWO ARE REACH THAT WAS LOST - by
one unit, D60, which refuses an opening whose quote is IBKR's "no value" number before the
order is valued, where tier 2 used to take the refusal of a bracket's legs against that
quote (BUG-44; one scenario) and a value no rate converts (five). Their lines say so; the
first is held again by a request, the second by nothing. Three CARRIED lines were untrue of
this trunk: two said that the status of a flip's opening half is read off the wording of its
refusal (BUG-180 closed that, and the three requests that used to take those branches by
a NAME are held to not taking them), found by those requests; one said that a close
refused while a setup is owed is refused "for good", found by reading the unit that
remembers it (decision 17a). 36 lines of the kind that names a request rest on reading
alone, and are a list (``test_the_lines_that_nothing_plays_are_counted_by_what_holds_them``).
(They were 37. The first of the list, a refusal remembered for ANOTHER intent, said that no
sequence was known and that the refusal which is not remembered had to be a malformed
request: a reader showed the second untrue, and five symbols of the catalogue take the
branch. It is a probe's line now.)
One of the probes that came with this ledger, judged strictly as every probe that nobody
else plays is, shows a verdict: the harm of a pinned finding (FN-AE), on the direct path,
where nobody answers for it. The probe that was put on that line afterwards shows one too,
and it is a pinned finding's own: FN-I's, of the close that is refused while production
reconnects to run its setup again.

AND THE LEDGER WITH THE UNITS OF 2026-12-16 ON THE TREE (W4, W2, W3: three of the four units
that build the owner's answers of that day; the fourth, W1, is not on it). The same 1,104
branches, the same 583 reached, by the same sequences: no unit put a decision into any of
the ten functions (W3 asks its checks through ``Trader._asked_guarded``, which is not one
of them, and hands it lambdas; W2 marks an entry in a helper beside the coordinator), and
every decision is on another line, which is what the ledger was taken again for. All 521
lines were carried by identity. ONE CARRIED LINE WAS UNTRUE OF THIS TREE, and nothing
played could have named it: the clause around the judgement of a direct order that
contradicts itself was on record as taken by the kernel's own contract failing, and since
W3 such a failure is caught where the check is asked. It was found by reading the unit,
written again, and is held by a test that makes a real contract fail
(``test_a_contract_that_fails_where_a_direct_order_is_judged_does_not_reach_the_clause_whose_line_named_it``).
Nothing else was tried against the lines in that pass: no ``suggest``, no sweep.

AND ONCE MORE THAT DAY, AFTER THE REVIEWS OF W2 AND W4 HAD ADDED SIX COMMITS OF PRODUCTION CODE. The
same 1,104 branches and the same 583 reached, by the same sequences, to the same reach digest
(``record``: the whole of tier 2 measured again on DuckDB). One statement came into one of the
ten functions (``Trader.unobserved_reduction_quantity`` notes, for the reservation listing and
the pulse's count, the claims it kept reserved for want of their release record: a call to a
helper that is not one of the ten, and no decision), and 420 of the 552 decisions were on
another line: every one in ``trading_runtime.py``. All 521 lines were carried by identity and
none was written or written again: the 23 lines of that function were read against it as it
stands. Nothing else was tried against the lines in that pass either.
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

from execution_model import catalogue, explored
from execution_model.explore import ExploreError, explore, play, sequences_of
from execution_model.gateway import DISPOSITIONS, POSITION_MEASURED, X, Y
from execution_model.runtime import SENTRY, Runtime
from execution_model.world import ACCOUNT, CLIENT_ID, HOST, PORT, World

from ib_async import IB, Contract
from trader.common.ib_compat import new_limit_order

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


# The decisions of the ledger as it was first taken that are in a KERNEL now, and so in no placement function:
# the placement function -> how many of its decisions went. (22 decisions, 44 branches: 30 were on record as
# reached and 14 had a line. Counted against the ledger of 2026-12-12 when the ledger of the trunk was taken.)
LEFT_FOR_A_KERNEL = {'Trader._place_expressive_order': 6, 'Trader._place_order_simple': 4,
                     'Trader._resize_position': 5, 'TradeExecutioner.subscribe_place_order_direct': 6,
                     'TradeExecutioner._coordinate_reduction': 1}


def test_what_left_the_ten_functions_for_a_kernel_is_named_and_is_held_by_what_the_script_says_holds_it():
    """THE LEDGER IS OF THE TEN FUNCTIONS, and the verification packages took rules out of them:
    what a placement function used to decide inline, it now asks a pure kernel. Those decisions
    are not measured any more, and the script says so (WHAT LEFT THE TEN FUNCTIONS) instead of
    letting a smaller ledger pass for the same one. What it says is held here to the tree:
    every kernel it names is CALLED by the placement function it is listed for (so it is on
    the order path, and what the function decides about its answer is in the ledger); it
    states contracts; CrossHair's scope names it; its module has a property file under
    ``tests/invariants/`` and a seed of the kill matrix made inside it. And the paragraph's
    own figures are the table above. (A rule that leaves a placement function for a kernel
    that is not on this list fails the ledger's own check, as any changed decision does:
    whoever takes the ledger again adds the kernel here, or says why not.)"""
    import ast
    assert sum(LEFT_FOR_A_KERNEL.values()) == 22
    where = {function: path for path, function in reach.PLACEMENT}
    callers = [caller for kernels in reach.KERNELS.values() for caller in kernels.values()]
    assert sorted(callers) == sorted(LEFT_FOR_A_KERNEL) and len(set(callers)) == len(callers) == 5
    crosshair = (REPOSITORY / 'scripts' / 'crosshair_check.py').read_text()
    seeded = (REPOSITORY / 'tests' / 'execution_model' / 'seeds.py').read_text()
    for path, kernels in reach.KERNELS.items():
        module = ast.parse((REPOSITORY / path).read_text())
        assert (REPOSITORY / 'tests' / 'invariants' / f'test_{Path(path).name}').is_file(), path
        assert f"'{path}'" in seeded, path
        for kernel, caller in kernels.items():
            (stated,) = [node for node in module.body if isinstance(node, ast.FunctionDef) and node.name == kernel]
            contracts = [ast.unparse(each) for each in stated.decorator_list]
            assert contracts and all(each.startswith('deal.') for each in contracts), kernel
            assert f'"{path[:-3].replace("/", ".")}.{kernel}"' in crosshair, kernel
            source = reach.Source(where[caller], (REPOSITORY / where[caller]).read_text())
            calls = [node for node in ast.walk(source.functions[caller]) if isinstance(node, ast.Call)
                     and kernel in (getattr(node.func, 'id', None), getattr(node.func, 'attr', None))]
            assert len(calls) == 1, (caller, kernel)
    told = ' '.join(reach.__doc__.split())
    for function, gone in LEFT_FOR_A_KERNEL.items():
        assert f'{function.replace("TradeExecutioner.", "")} ({gone})' in told, function
    assert ('Twenty-two decisions of the ledger as it was first taken (44 branches: 30 on record as reached, 14 '
            'with a line) went that way, and the ledger does NOT follow them') in told
    assert 'none of the four modules is in ``scripts/mutation_baseline.json``' in told
    baseline = json.loads((REPOSITORY / 'scripts' / 'mutation_baseline.json').read_text())['modules']
    assert not set(reach.KERNELS) & set(baseline)


def test_the_ledger_is_of_the_exploration_that_is_on_record():
    """What was measured is tier 2 as ``expected_counts.json`` pins it: every scenario of it,
    its sequences, and one digest over the digests the scenarios are held to. (A record taken
    again makes this another exploration, and the ledger is then to be taken again too.)"""
    held = json.loads(reach.RECORD.read_text())['scenarios']
    names = [scenario.name for scenario in catalogue.scenarios(2)]
    over = hashlib.sha256('\n'.join(f'{name} {held[name]["digest"]}' for name in names).encode()).hexdigest()
    assert LEDGER['measured'] == {'tier': 2, 'events': 'duckdb', 'scenarios': len(names), 'digest': over,
                                  'sequences': sum(held[name]['sequences'] for name in names)}
    assert (len(names), LEDGER['measured']['sequences']) == (121, 15940)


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


def spelt(line) -> bool:
    """The line of a branch carries a SEQUENCE as its probe: the catalogue can spell what takes it."""
    return 'probe' in line and 'cell' not in line['probe']


def test_every_branch_is_reached_or_has_a_signed_line_that_says_what_it_needs_or_why_it_is_out_of_scope():
    """The acceptance of the ledger, read off the file by this test and not by the script: every
    branch of the ten functions is in it once; it ran, and the ledger holds in how many
    scenarios and the first sequence (of a scenario of tier 2) that took it; or it did not,
    and it has a line that begins ``needs: `` or ``out of scope: ``, says something after
    that, and is signed. (What else a line may carry: a probe; or, on a line that says what
    a branch needs and has no probe, which later components are to bring it.)"""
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
            assert set(each) <= {'scenarios', 'why', 'signed', 'probe', 'waits'}, name
            if 'waits' in each:
                assert tag == 'needs: ' and 'probe' not in each and set(each['waits']) <= {'C17', 'C18'}, name
    assert (reached, reached + unreached) == (LEDGER['reached'], LEDGER['branches']) == COMES_TO[-1][1:]


# What the ledger comes to, pinned: (function, reached, branches). Taken PINNED_ON, on the trunk of fast-batch-26
# (the fix units of batches 12 to 26 merged). A ledger taken again changes these, and that is the point: it is a
# number somebody changed, in a file a person reads. (On the tree the model was built on, 2026-12-12, it was 395
# of 640: 56/90, 99/150, 18/24, 29/56, 27/50, 24/38, 14/20, 29/46, 37/80, 62/86. On the first trunk it was brought
# to, earlier on 2026-12-15, 431 of 750: 65/158, 116/180, 19/26, 30/56, 30/54, 20/32, 16/24, 30/48, 35/78, 70/94.
# The functions are not the functions they were: 98 decisions came with the first trunk's fix units and 43 went, 22
# of them into kernels the ledger does not follow, ``LEFT_FOR_A_KERNEL``; and 81 more, net, came with the second's - 42
# of them to the reduction coordinator, which reads every client's orders now and holds an exit behind a
# reservation whose release could not be recorded, 14 to the direct path, whose quote is read before the order
# lock, and 14 to the resize, which reports what its trim cancelled. On the trunk of fast-batch-17, later that day,
# it was 496 of 912: 65/158, 117/184, 19/26, 46/84, 37/62, 24/60, 17/26, 31/54, 36/80, 104/178. And 96 more
# decisions came with the units of batches 18 to 26, to seven of the ten functions - 32 of them to the direct
# path (an order that contradicts itself, decision 6; the quote of an opening, decision 7; what a close that
# cancelled a stop and was rejected is answered, decision 4), 24 to the approve path, 15 to the request wrapper (a
# refusal remembered while a connection's setup is owed, decision 17a), 14 to the protective order (a record of
# displaced exits that cannot be read, BUG-224; BUG-223), 7 to the flip (an opening half that raises, BUG-184; what
# its status is read off, BUG-180), 3 to the chokepoint and 1 to the margin policy (a login that does not manage
# the account, decision 66). The resize, the unobserved reductions and the reduction coordinator are the
# functions they were.)
PINNED_ON = '2026-12-16'
COMES_TO = [
    ('Trader._run_order_intent', 78, 188),
    ('Trader._place_expressive_order', 146, 226),       # 148 of 232 until the legs of a dated entry lost its date (2026-12-28)
    ('Trader._place_flip_split', 21, 40),
    ('Trader._place_order_simple', 78, 148),
    ('Trader._place_standalone_order', 45, 96),          # 43 of 90, and 104 of 178 below, until an order could name a group (2026-12-29)
    ('Trader._resize_position', 24, 60),
    ('Trader.margin_checks', 18, 28),
    ('Trader.unobserved_reduction_quantity', 31, 54),
    ('TradeExecutioner.subscribe_place_order_direct', 38, 86),
    ('TradeExecutioner._coordinate_reduction', 110, 192),
    ('all of them', 589, 1118),
]
# The 529 branches (521 until 2026-12-28, when four went with three decisions, and 517 until the pair of `protect` came on the 29th) that did not run, by the kind of line each has (``reach.KINDS``, in its order): a sequence the
# catalogue can spell (played); what a later component is to bring (the line says which, in a field); a symbol
# nobody has planned (a request no symbol makes, a broker the simulated gateway is not); a cell of the chokepoint
# table (played); out of scope, and taken by nothing in the model.
LINES = (42, 168, 130, 15, 174)
# ... and, of those, the 100 that were written (or written again) when the ledger was taken on the first trunk
# and still stand (they were 130, and 119 on the second), the 118 that were written (or written again) when it
# was taken on the trunk of fast-batch-17 and still stand (they were 132), the 155 that were written (153) or
# written again (3) when it was taken on the trunk of fast-batch-26 and still stand (they were 156), and the one
# that was written again when it was taken with the units of 2026-12-16 on the tree (W4, W2, W3: no decision came
# or went, every line was carried, and one carried line was untrue: since W3 a contract that fails where a direct
# order is judged for contradicting itself is caught where it is asked, and does not reach the clause whose line
# named it).
TRUNK_LINES = (2, 53, 21, 1, 23)
SECOND_TRUNK_LINES = (10, 54, 26, 0, 28)
THIRD_TRUNK_LINES = (18, 32, 57, 0, 48)
UNITS_OF_2026_12_16_LINES = (0, 0, 1, 0, 0)
# The one line of that pass, and what it may no longer say.
GUARDED_SINCE_W3 = 'Trader._place_order_simple :: except Exception #3 -> caught'
# One number for the reached half: every branch that ran, in how many scenarios, first in which sequence
# (``reach.reach_digest``). It is what `check` prints of a whole measurement, and what the whole measurement of
# 2026-12-16 on the trunk of fast-batch-26 came to: so a count or a first sequence that is edited in the file,
# anywhere, is a number somebody changed here too. (The seven whole measurements of 2026-12-12, on the tree before
# the fix units, each came to df8fcc72...2f4a; the one of the first trunk to 4e8039b7...06f7; the one of the
# trunk of fast-batch-17 to eb1ea4a7...9ca2a; the one of the trunk of fast-batch-26, and the ledger as it was taken
# again with the units of 2026-12-16 on the tree, to d260b84a...5bf8.)
#
# WITH UNIT W1 ON THE TREE (the whole measurement of 2026-12-18, on the unit's final tree) it is another, and in
# ONE scenario's counts alone: 583 of 1,104 as before, the same branch first in the same sequence everywhere, no
# line written and every line carried - and 66 branches run in another NUMBER of scenarios, every one of them
# for `lag/nominal/long-100/position-late/d3`, the scenario of tier 2 whose record differs with the unit in what
# is sent and said. An order asked there right after a fill waits for its position report and is judged on the
# true position: 64 branches that the scenario did not take it takes now (43 of `Trader._place_expressive_order`,
# 14 of the flip's split, 5 of `Trader._run_order_intent`, 2 of `Trader._place_standalone_order`), and two it took
# it no longer takes (both of `Trader._place_standalone_order`: a protective stop asked for more than the stale
# report said was held is not refused for its size there any more). (Counted from the two ledgers, the published
# tree's and this one's, branch by branch. The account first given said sixty, 58 and "8 of the flip's split": it
# had left out the six outcomes of that function's three `for` loops, an item and exhausted for each, which the
# ledger counts among its 1,104 branches as it counts the two outcomes of an `if`. The file was right throughout.)
REACH_WITH_W1 = '410d74e47084b6acce3b5843b101b09574139ea80924899216b14b625a37ee7f'
# Since 2026-12-28 the legs of an entry are good till cancelled whatever the entry's time in force: three decisions of
# ``_place_expressive_order`` went, and with them two of the branches that ran (in 115 scenarios each). It is the ledger
# above without those two.
REACH_OF_THE_28TH = 'cf9045c2c0ed0ab754a1677844437963e815601363cce7299459433f939ec915'
# And since 2026-12-29 an order can name a group (the pair of ``protect``): ten decisions more, eight of whose outcomes run - that
# there is none. Measured whole twice, on memory and on the database, with one digest.
REACH = '87d320d8a8e423b3c67e46e5a4247ad6e74199a443471a45b4709504153bdf03'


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
    assert list(kinds) == list(reach.KINDS[:5]) and tuple(kinds.values()) == LINES
    assert sum(LINES) == LEDGER['branches'] - LEDGER['reached']
    assert len(reach.probes_of(LEDGER)) == LINES[0] + LINES[3]
    assert reach.reach_digest(reach_on_record()) == REACH


def test_the_branches_that_hang_on_one_scenario_are_named():
    """Reached is not the same as robustly reached. THREE of the 589 branches are taken by one
    scenario of the 121 and by no other: one edit to the catalogue away from the gate. They
    are named here with the sequence that takes each, so that whoever drops or reshapes that
    scenario knows what goes with it. (The first came with a fix unit of the trunk of
    fast-batch-26, the owner's decision 4: the exits a closing entry cancelled are put back
    when IB rejects it on the OPERATOR's door only, and one scenario has a strategy's exit
    that IB rejects. The third is finding FN-T's own sequence: a process restarted where the
    servers take two seconds to start comes up with its tracker not healthy, and the open
    after it is refused.) 38 are taken by three scenarios or fewer.

    ONE THAT HUNG ON ONE SCENARIO IS GONE, and is what "one edit away" means: the legs of an
    opening market entry judged against the quote and refused (BUG-44) were taken by the one
    scenario whose quote is IBKR's "no value" number. A unit of the trunk of fast-batch-26
    refuses that quote before any leg is judged (D60), and tier 2 takes the branch no more:
    it has a line, and a request made by hand (``REQUESTS``)."""
    held = held_of(LEDGER)
    assert {name: each['first'] for name, each in held.items() if each['scenarios'] == 1} == {
        'Trader._place_expressive_order :: if _PUT_BACK_ON_REJECTION.get() #1 -> false':
            'every-class/nominal/long-100/prompt/d2 :: reject-next-201 > approve.sell-100-mkt.strategy',
        'Trader._place_order_simple :: except Exception #4 -> caught':
            'conversions/nominal/long-100/cancel-held/d3 :: simple.sell-100-lmt > partial > simple.sell-100-lmt',
        "Trader.margin_checks :: if health['healthy'] #1 -> false":
            'boot-interleavings/nominal/long-100/prompt/zmq-2s/d3 :: restart > simple.buy-40-mkt.y',
    }
    assert sum(1 for each in held.values() if 1 <= each['scenarios'] <= 3) == 38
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


def test_what_a_line_waits_for_is_a_later_component_and_is_said_of_a_branch_nothing_takes_today():
    """``waits`` says which later component is to bring what a branch needs. It names components
    of the build plan that bring symbols (each once, in the plan's order), it is with a line
    that says ``needs``, and it is never with a probe: a branch something takes today waits
    for nothing. Each other way is named."""
    waiting = next(name for name, each in held_of(LEDGER).items() if 'waits' in each)
    probed, out = an_unreached(LEDGER, probed=True, tag='needs: '), an_unreached(LEDGER, tag='out of scope: ')
    assert held_of(LEDGER)[waiting]['waits'] == ['C18'] and list(reach.LATER) == ['C17', 'C18']
    for wrong in (['C99'], [], 'C18', ['C18', 'C18'], ['C18', 'C17'], [18]):
        (fault,) = doctored(lambda ledger, wrong=wrong: held_of(ledger)[waiting].update(waits=wrong))
        assert fault == (f"{waiting}: `waits` names the later components that are to bring what the branch needs "
                         f"(of ['C17', 'C18'], each once, in that order), not {wrong!r}")
    assert doctored(lambda ledger: held_of(ledger)[waiting].update(waits=['C17', 'C18'])) == []
    assert doctored(lambda ledger: held_of(ledger)[out].update(waits=['C18'])) == [
        f'{out}: what a later component is to bring is what a branch NEEDS: `waits` is with a line that says '
        '"needs: ..."']
    assert doctored(lambda ledger: held_of(ledger)[probed].update(waits=['C18'])) == [
        f'{probed}: a line that waits for a later component has no probe: a branch something takes today waits for '
        'nothing']
    # ... and the kind of a line is what it is made of: its tag, its probe, what it waits for. Never a word of it.
    line = dict(held_of(LEDGER)[waiting])
    assert reach.kind_of(line) == reach.KINDS[1]
    assert reach.kind_of({**line, 'why': 'needs: nothing that names a component'}) == reach.KINDS[1]
    line.pop('waits')
    assert reach.kind_of(line) == reach.KINDS[2] and ('C18' in line['why'] or 'C17' in line['why'])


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
        f'{function}: the ledger says 24 of 40, and holds {LEDGER["functions"][function]["reached"]} of 40']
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
    MORE: it is named as reached, with its line, and the ledger is behind. And a branch that
    ran in another NUMBER of scenarios than is on record, or FIRST IN ANOTHER SEQUENCE, is
    named too, with both: nothing was lost by it, and the ledger is not of that exploration
    all the same. (It was only a note, and a ledger whose counts had been edited was told
    that it holds.)"""
    reach_then = reach_on_record()
    assert reach.compare(LEDGER, reach_then, complete=True) == []
    lost, gained = a_reached(LEDGER), an_unreached(LEDGER)
    fewer = {name: each for name, each in reach_then.items() if name != lost}
    (fail,) = reach.compare(LEDGER, fewer, complete=True)
    assert fail.startswith(f'NO LONGER REACHED: {lost} (line ')
    assert f'first in {held_of(LEDGER)[lost]["first"]}' in fail
    more = {**reach_then, gained: (3, 'a-scenario :: a > b')}
    (fail,) = reach.compare(LEDGER, more, complete=True)
    assert fail.startswith(f'REACHED, and the ledger says it is not: {gained} (line ')
    assert 'first in a-scenario :: a > b' in fail and repr(held_of(LEDGER)[gained]['why']) in fail
    count, first = reach_then[lost]
    for now in ((count + 1, first), (count, 'a-scenario :: a > b')):
        (fail,) = reach.compare(LEDGER, {**reach_then, lost: now}, complete=True)
        assert fail.startswith('REACHED OTHERWISE THAN IS ON RECORD: 1 branches ran in another number of scenarios')
        assert (f'{lost}\n      on record: {count} scenarios, first in {first}\n'
                f'      measured:  {now[0]} scenarios, first in {now[1]}') in fail
    # Every one of them is counted, and the first five are named.
    everywhere = {name: (each[0] + 1, each[1]) for name, each in reach_then.items()}
    (fail,) = reach.compare(LEDGER, everywhere, complete=True)
    assert fail.startswith(f'REACHED OTHERWISE THAN IS ON RECORD: {LEDGER["reached"]} branches ran in another')
    assert fail.count('on record: ') == 5 and fail.endswith(f'... and {LEDGER["reached"] - 5} more')
    # A PARTIAL measurement (some scenarios) cannot say a branch was lost, nor in how many scenarios one runs; it
    # can still say the ledger is behind.
    assert reach.compare(LEDGER, fewer, complete=False) == []
    assert reach.compare(LEDGER, everywhere, complete=False) == []
    assert len(reach.compare(LEDGER, more, complete=False)) == 1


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
    assert reach.compare(LEDGER, taken, complete=False) == []
    by_function = {analysis.function: sum(1 for branch in analysis.branches() if branch in taken)
                   for analysis in SOURCE}
    assert sum(by_function.values()) == len(taken) >= 200 and sum(1 for count in by_function.values() if count) >= 9
    # WHAT THE TWO COME TO, worked out here and not by ``merged`` (it was compared with itself, and a ``merged``
    # that counted every scenario twice passed): a branch both scenarios take is on record with 2 and with the
    # FIRST scenario's sequence, the catalogue's order; a branch one of them takes, with 1 and with that one's.
    first, second = (parts[name]['reached'] for name in SMALL)
    comes_to = {branch: (2, f'{SMALL[0]}{reach.WITNESS}{first[branch]}') for branch in first if branch in second}
    comes_to.update({branch: (1, f'{SMALL[0]}{reach.WITNESS}{first[branch]}') for branch in first
                     if branch not in second})
    comes_to.update({branch: (1, f'{SMALL[1]}{reach.WITNESS}{second[branch]}') for branch in second
                     if branch not in first})
    assert taken == comes_to
    # ... and it is said of something: most branches are taken by both, and each scenario takes some alone.
    counts = [count for count, _first in comes_to.values()]
    assert counts.count(2) > 150 and set(first) - set(second) and set(second) - set(first)
    # In whatever order the parts were measured, the scenarios are counted in the order that is asked for.
    assert reach.merged(dict(reversed(list(parts.items()))), SMALL) == comes_to
    assert reach.merged(parts, SMALL[::-1]) != comes_to
    # The one number for a measurement is of exactly that: every branch, its count, its first sequence.
    assert reach.reach_digest(taken) == hashlib.sha256('\n'.join(
        f'{branch}\t{count}\t{witness}' for branch, (count, witness) in sorted(comes_to.items())).encode()).hexdigest()


def test_what_scenarios_take_is_merged_into_a_count_and_the_first_scenario_that_took_it():
    """The arithmetic of ``merged``, on three scenarios made up for it (no world): a branch is on
    record with the number of scenarios that took it, each counted ONCE, and with the first of
    them IN THE ORDER THAT IS ASKED FOR and the sequence of it that took the branch. Only the
    scenarios that are asked for are counted, and one that was not measured is refused. (A
    ``merged`` that counted every scenario twice passed everything in this file: the one
    assertion about what it comes to compared it with itself. Only the half-hour check, which
    holds every count to the ledger, saw it.)"""
    parts = {'s1': {'reached': {'a': 'x', 'b': 'x > y'}}, 's2': {'reached': {'b': 'z', 'c': 'z'}},
             's3': {'reached': {'a': 'w', 'b': 'w', 'c': 'w > w', 'd': 'w'}}}
    assert reach.merged(parts, ['s1', 's2', 's3']) == {
        'a': (2, 's1 :: x'), 'b': (3, 's1 :: x > y'), 'c': (2, 's2 :: z'), 'd': (1, 's3 :: w')}
    assert reach.merged(parts, ['s3', 's1']) == {
        'a': (2, 's3 :: w'), 'b': (2, 's3 :: w'), 'c': (1, 's3 :: w > w'), 'd': (1, 's3 :: w')}
    assert reach.merged(parts, []) == {} and reach.merged(parts, ['s2']) == {'b': (1, 's2 :: z'), 'c': (1, 's2 :: z')}
    with pytest.raises(KeyError):
        reach.merged(parts, ['s1', 's4'])
    # ... and the digest of a measurement is of every branch, count and first sequence, in the branches' order.
    reached = reach.merged(parts, ['s1', 's2', 's3'])
    assert reach.reach_digest(reached) == hashlib.sha256(
        b'a\t2\ts1 :: x\nb\t3\ts1 :: x > y\nc\t2\ts2 :: z\nd\t1\ts3 :: w').hexdigest()
    assert reach.reach_digest({**reached, 'a': (3, 's1 :: x')}) != reach.reach_digest(reached)
    assert reach.reach_digest({**reached, 'a': (2, 's1 :: y')}) != reach.reach_digest(reached)


def test_measured_again_in_this_process_the_same_scenarios_take_the_same_branches_first_in_the_same_sequences():
    again = reach.measure(SMALL, catalogue.events())
    first = measured()
    assert {name: each['reached'] for name, each in again.items()} == {
        name: each['reached'] for name, each in first.items()}
    assert [each['digest'] for each in again.values()] == [each['digest'] for each in first.values()]


# ---------------------------------------------------------------------------
# WHICH sequence a branch is on record with
#
# A branch that ran is on record with the first sequence that took it, and the default suite
# replays that sequence: so the sequence had better be the one. ``measure`` reads it off the
# instrument's clock (the n-th world that was booted is the n-th sequence). That arithmetic is
# held here to an account that shares none of it: every sequence of a scenario played ALONE,
# in the exploration's order, under the instrument; the first of them that takes a branch.
# (Seeded: with every branch put on record one sequence EARLIER than the one that took it,
# nothing in this file failed. These three do.)
# ---------------------------------------------------------------------------

def played_alone(scenario, record) -> tuple:
    """(the sequences of a scenario, in the order the exploration plays them; branch -> the first
    of them that takes it, each played alone in a world of its own under the instrument).
    Which sequences there are is found the slow way, by running into every prefix that is
    dead, and is held to the scenario's record: as many sequences, as many dead prefixes."""
    order, dead, first = [], set(), {}
    with reach.Instrument(reach.analyses(live=True)) as instrument:
        for names in sequences_of(scenario.alphabet, scenario.depth, dead):
            instrument.begin()
            try:
                play(scenario, names, catalogue.events(), pinned=())
            except ExploreError:
                dead.add(names)
                continue
            order.append(names)
            for branch in instrument.taken():
                first.setdefault(branch, reach.SEPARATOR.join(names))
    assert (len(order), len(dead)) == (record.sequences, record.dead), scenario.name
    return order, first


@pytest.mark.parametrize('name', SMALL)
def test_a_branch_is_on_record_with_the_first_sequence_of_its_scenario_that_takes_it(name):
    """The measurement's account of a scenario, against every sequence of it played alone: the
    same branches, each first in the same sequence. And the sequences differ in what they are
    first to take, so "the first" is said of something: no one sequence answers for it all."""
    order, first = played_alone(catalogue.SCENARIOS[name], reach.expected()[name])
    said = measured()[name]['reached']
    assert said == first
    assert len(set(said.values())) >= 4 and set(said.values()) <= {reach.SEPARATOR.join(names) for names in order}
    # ... and not because the first sequence takes everything: most branches are first taken by it (what is
    # given runs in its world before anything else), and the rest by the later ones.
    by_the_first = sum(1 for sequence in said.values() if sequence == reach.SEPARATOR.join(order[0]))
    assert 0 < len(said) - by_the_first < by_the_first


def test_the_clock_of_the_instrument_is_read_as_the_sequence_whose_world_it_is():
    """The arithmetic itself. World n of a scenario is the n-th sequence that was played; where
    one world was booted before the first sequence's (the first symbol of the alphabet does
    not apply at the start), world n is sequence n - 1, and what ran in that first world,
    which is what is GIVEN, is on record with the first sequence. A clock that points at no
    world of the scenario, or a scenario with no sequence, is refused."""
    played = [('a',), ('a', 'b'), ('a', 'a')]
    taken = {'one': 1, 'two': 2, 'three': 3}
    assert reach.first_sequences('s', taken, played, 0) == {'one': 'a', 'two': 'a > b', 'three': 'a > a'}
    assert reach.first_sequences('s', {**taken, 'four': 4}, played, 1) == {
        'one': 'a', 'two': 'a', 'three': 'a > b', 'four': 'a > a'}
    for wrong, spare in (({'four': 4}, 0), ({'five': 5}, 1), ({'nought': 0}, 0)):
        with pytest.raises(reach.ReachError, match='is on the clock at world'):
            reach.first_sequences('s', wrong, played, spare)
    with pytest.raises(reach.ReachError, match='no sequence was played'):
        reach.first_sequences('s', {}, [], 1)


def test_what_is_given_takes_in_a_world_that_is_no_sequences_is_on_record_with_the_first_sequence(monkeypatch):
    """No scenario of the catalogue has a world that is no sequence's today (every one of the
    152 was asked when this was written: the first symbol of each alphabet applies at its
    start). So one is made here, and measured as any scenario is: what is given (an exit, and
    its fill) leaves nothing for the first symbol of the alphabet (a fill) to apply to, and
    the world that was opened to ask is closed again. What the given took THERE is on record
    with the first sequence, never with none; and the whole account is, again, what every
    sequence played alone says."""
    family = catalogue.Family('a-family-of-this-test', 'what is given leaves the first symbol nothing to apply to',
                              ('fill', 'simple.buy-40-mkt'), ('simple.sell-100-mkt', 'fill'))
    scenario = catalogue.Scenario(family, catalogue.WORLDS['nominal'], catalogue.STARTS['long-100'],
                                  DISPOSITIONS['prompt'], 2, 1)
    taken = explore(scenario, catalogue.events())               # (its record, taken on the spot)
    assert (taken.worlds, len(taken.played), taken.record.stand, taken.over) == (4, 3, (), ())
    monkeypatch.setitem(catalogue.SCENARIOS, scenario.name, scenario)
    monkeypatch.setattr(reach, 'expected', lambda: {scenario.name: taken.record})
    said = reach.measure([scenario.name], catalogue.events())[scenario.name]['reached']
    order, first = played_alone(scenario, taken.record)
    assert order == [each.names for each in taken.played] == [
        ('simple.buy-40-mkt',), ('simple.buy-40-mkt', 'fill'), ('simple.buy-40-mkt', 'simple.buy-40-mkt')]
    assert said == first and '' not in said.values()
    # What the given alone takes (an exit through the direct path, in a world of its own) is in it, and is on
    # record with the first sequence: an OPEN, which takes none of the direct path's exit-side branches itself.
    with reach.Instrument(reach.analyses(live=True)) as instrument:
        with catalogue.Scene(scenario.environment, scenario.start) as scene:
            instrument.begin()
            for name in family.given:
                assert catalogue.named(name).run(scene) is not None
            given = set(instrument.taken())
            instrument.begin()
            assert catalogue.named('simple.buy-40-mkt').run(scene) is not None
            opening = set(instrument.taken())
    assert given - opening and given <= set(said)
    assert {said[branch] for branch in given} == {'simple.buy-40-mkt'}


def test_a_tier_2_that_was_only_these_scenarios_is_named_branch_by_branch_for_what_it_no_longer_takes():
    """THE GATE'S TEETH, on a real measurement. Were tier 2 to shrink to these two scenarios (an
    alphabet lost its symbols, scenarios were dropped), every branch that only the rest of
    it takes would be named as no longer reached, each with the sequence that used to take
    it: as many of them as the ledger has reached and these two do not."""
    taken = reach.merged(measured(), SMALL)
    fails = reach.compare(LEDGER, taken, complete=True)
    # (Every branch they do NOT take is named. The ones they do take run in two scenarios here and in dozens
    # on record: that is said once more, as one difference.)
    then = reach_on_record()
    otherwise = sum(1 for name, each in taken.items() if tuple(each) != then[name])
    assert otherwise > 200 and fails[-1].startswith(
        f'REACHED OTHERWISE THAN IS ON RECORD: {otherwise} branches ran in another')
    fails = fails[:-1]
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
    fails = reach.compare(ledger, taken, complete=False)
    assert len(fails) == 1 and fails[0].startswith(f'REACHED, and the ledger says it is not: {branch} ')
    assert "'needs: a symbol nobody has thought of yet'" in fails[0]


def on_record() -> dict:
    """'scenario :: a > b' -> the branches that are on record with that sequence as the first to take them."""
    by: dict = {}
    for name, each in held_of(LEDGER).items():
        if each['scenarios']:
            by.setdefault(each['first'], []).append(name)
    return by


def test_eighty_two_sequences_answer_for_every_branch_that_is_on_record_as_reached():
    by = on_record()
    assert (len(by), sum(len(branches) for branches in by.values())) == (82, 589)
    # 52 of the 82 are sequences of scenarios tier 1 explores too (they answer for 528 of the branches); the
    # other 30 are of scenarios only tier 2 has, played below all the same: one world each.
    shared = [witness for witness in by if catalogue.SCENARIOS[witness.partition(reach.WITNESS)[0]].tier == 1]
    assert (len(shared), sum(len(by[witness]) for witness in shared)) == (52, 528)


@pytest.mark.parametrize('witness', list(on_record()), ids=list(on_record()))
def test_a_branch_on_record_as_reached_is_taken_when_the_sequence_on_record_for_it_is_played(witness):
    """THE REACHED HALF OF THE LEDGER, replayed: the gate "a branch that stops being reached
    fails", in seconds and in the default suite. Every branch that ran is on record with the
    first sequence that ran it: 82 sequences answer for all 589, and each is a test here,
    named by its sequence. Each is a sequence of a scenario of tier 2, over its alphabet and
    within its depth (held above); it is played as the exploration plays it
    (``explore.play``: the scenario's world, start, broker and what is given; a world of its
    own; every symbol has to APPLY, or it is no sequence of the exploration and this fails),
    under the instrument, and takes every branch it is on record for. A sequence the
    exploration plays, that takes the branch: so tier 2 reaches it, and that does not rest
    on the half-hour measurement. Were a symbol to leave an alphabet, a scenario to be dropped
    or cut shorter, or the code to stop going that way in that sequence, the branch is named
    here.

    And the other direction, of these sequences: a sequence of tier 2 takes NO branch that is
    on record as not reached. (Of the whole exploration, that is ``check``'s, and takes all of
    it. Of the 71 it is free, and one of them taking a branch that has a line would make the
    line untrue.)"""
    took = taken_by_the_sequence(witness)
    assert [branch for branch in on_record()[witness] if branch not in took] == []
    lines = held_of(LEDGER)
    assert sorted(branch for branch in took if not lines[branch]['scenarios']) == []


_TAKEN: dict = {}


def taken_by_the_sequence(witness: str) -> set:
    """What a sequence ('scenario :: a > b') takes, played as the exploration plays it, under the
    instrument. (Played once in a run of this file: a sequence is the same every time.)"""
    if witness not in _TAKEN:
        scenario, _, sequence = witness.partition(reach.WITNESS)
        with reach.Instrument(reach.analyses(live=True)) as instrument:
            instrument.begin()
            play(catalogue.SCENARIOS[scenario], tuple(sequence.split(reach.SEPARATOR)), catalogue.events())
            _TAKEN[witness] = set(instrument.taken())
    return _TAKEN[witness]


def not_taken(by) -> list:
    """Each sequence of ``by`` ({'scenario :: a > b': some branches}) played: what it does NOT
    take of them."""
    missed = []
    for witness, branches in by.items():
        took = taken_by_the_sequence(witness)
        missed += [f'{witness} does not take {branch}' for branch in branches if branch not in took]
    return missed


def test_a_sequence_that_does_not_take_the_branch_it_is_on_record_for_is_named_and_one_that_is_none_is_refused():
    """The replay has teeth. Two of the three branches that hang on one scenario each (the direct
    path's and the margin policy's) are given each other's sequence: neither takes the
    other's branch, and each is named. And a sequence whose symbol does not APPLY where its
    turn comes (here: a partial fill, with nothing working) is no sequence of the
    exploration: it is refused, and is not "played" to nothing."""
    held = held_of(LEDGER)
    _legs, one, other = [name for name, each in held.items() if each['scenarios'] == 1]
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
    # ... and a line that says which later component is to bring what the branch needs, says it in its field.
    third = an_unreached(LEDGER, tag='needs: ')
    assert reach.sign(ledger, {third: {'why': 'needs: a storage fault', 'waits': ['C18']}}, 'a reviewer, today') == []
    assert held_of(ledger)[third] == {'scenarios': 0, 'why': 'needs: a storage fault', 'signed': 'a reviewer, today',
                                      'waits': ['C18']}
    # Refused, and then NOTHING is put anywhere: a branch that ran, one the ledger does not have, a line of no
    # kind, a probe with the wrong kind of line, a wait for a component nobody has planned, a wait on a line
    # that is out of scope or that has a probe, and no signature.
    untouched = copy.deepcopy(ledger)
    for bad, said in (({a_reached(LEDGER): 'needs: nothing'}, 'it is reached: a line is for a branch that is not'),
                      ({'Trader.nothing :: if x #1 -> true': 'needs: x'}, 'the ledger has no such branch'),
                      ({second: 'it cannot happen'}, 'a line says "needs: ..." or "out of scope: ..."'),
                      ({second: {'why': 'out of scope: because', 'probe': probe}}, 'a sequence is with a line that'),
                      ({second: {'why': 'needs: x', 'evidence': 1}},
                       'a line is its text, or {why, and at will probe and waits}'),
                      ({second: {'why': 'needs: x', 'waits': ['C99']}}, '`waits` names the later components'),
                      ({second: {'why': 'needs: x', 'waits': 'C18'}}, '`waits` names the later components'),
                      ({second: {'why': 'needs: x', 'waits': ['C18', 'C17']}}, '`waits` names the later components'),
                      ({second: {'why': 'out of scope: because it is', 'waits': ['C18']}},
                       'what a later component is to bring is what a branch NEEDS'),
                      ({second: {'why': 'needs: x', 'probe': probe, 'waits': ['C18']}},
                       'a line that waits for a later component has no probe')):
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
    """The lines on file are signed by the build that wrote them (and, the ones that two reviews
    of the ledger had rewritten, by the round that rewrote each; and, the 130 that were
    written or written again when the ledger was taken on the trunk, by that), and say that
    their owner has not read them yet.
    ``sign --all --by WHO`` is the owner's act once they have: every line as it stands, with
    its probe and what it waits for, under their name; nothing else of the ledger moves. It
    is not a way round a line that is missing: a ledger with a branch that has none is not
    signed at all."""
    path = a_copy_of_the_ledger(tmp_path, monkeypatch)
    signatures: dict = {}
    for each in held_of(LEDGER).values():
        if not each['scenarios']:
            signatures[each['signed']] = signatures.get(each['signed'], 0) + 1
    # (Two of the first build's 131 lines were written again on 2026-12-22, when a trailing stop that states no
    # trail became a symbol of the catalogue and the chokepoint began to refuse it: each names the symbol and
    # carries it as its probe.)
    # (And four went on 2026-12-28 with the decisions they were of: the date of a dated entry on its legs. Eleven were written again on
    # the 29th: they said that nothing builds an order in a group, and a pair of `protect` does.)
    assert signatures == {'C13 build, 2026-12-12 (not yet reviewed by the owner)': 114,
                          'K6, 2026-12-22: the trailing rule of order_structure (not yet reviewed by the owner)': 2,
                          'the pair of `protect`, 2026-12-29 (not yet reviewed by the owner)': 23,
                          'C13 review fixes, 2026-12-12 (not yet reviewed by the owner)': 15,
                          'C13 review fixes, round 2, 2026-12-12 (not yet reviewed by the owner)': 1,
                          'the ledger of the trunk, 2026-12-15 (not yet reviewed by the owner)': 100,
                          'the ledger of the trunk of fast-batch-17, 2026-12-15 (not yet reviewed by the owner)': 118,
                          'the ledger of the trunk of fast-batch-26, 2026-12-16 (not yet reviewed by the owner)': 155,
                          'the ledger with the units of 2026-12-16 (W4, W2, W3), 2026-12-16 (not yet reviewed by '
                          'the owner)': 1}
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
    assert capsys.readouterr().out.startswith(f'nothing was signed ({sum(LINES)}):') and sum(LINES) == 529
    assert reach.read_ledger() == bare


def test_the_check_ends_with_1_for_a_lost_branch_an_untrue_line_or_a_failed_probe_and_with_0_when_the_ledger_holds(
        tmp_path, monkeypatch, capsys):
    """``check`` as it is run, on a measurement that is HANDED to it (taking one is the half
    hour; that it takes the right one is the tests above and the whole runs). The ledger's
    own reach: status 0, and it says the ledger holds. One branch fewer: status 1, and the
    branch is named as no longer reached. One more: status 1, and the line that is not true
    any more is named. A probe that does not take its branch: status 1. A branch that ran in
    another number of scenarios than the ledger says, or an exploration that is not the one
    the ledger says it was taken on: status 1, and it is NOT told that it holds (both were
    notes, and a ledger with its counts and its digest edited ended with 0). And a ledger
    that is not of the source is status 1 before anything is measured at all."""
    then = reach_on_record()
    handed: dict = {'reach': then, 'probes': [], 'measured': 0, 'exploration': LEDGER['measured']}
    holds = (f"tier 2 of the exploration is its ledger, and each of the ledger's {LINES[0] + LINES[3]} probes takes "
             'its branch\n')

    def measured_for_it(_arguments, names):
        handed['measured'] += 1
        assert names == [scenario.name for scenario in catalogue.scenarios(2)]
        return handed['reach'], handed['exploration']
    monkeypatch.setattr(reach, '_measured', measured_for_it)
    monkeypatch.setattr(reach, 'hold_probes', lambda _ledger, _events: list(handed['probes']))
    assert reach.main(['check']) == 0
    out = capsys.readouterr().out
    assert out.endswith(holds)
    assert ['all', 'of', 'them', '589', '/', '1118'] in [line.split() for line in out.splitlines()]
    assert f'reach digest {REACH}' in out
    lost, gained = a_reached(LEDGER), an_unreached(LEDGER)
    handed['reach'] = {name: each for name, each in then.items() if name != lost}
    assert reach.main(['check']) == 1
    out = capsys.readouterr().out
    assert '1 differences between the exploration and its ledger' in out and f'NO LONGER REACHED: {lost} (' in out
    assert f'first in {then[lost][1]}' in out and holds not in out
    handed['reach'] = {**then, gained: (2, 'a-scenario :: a > b')}
    assert reach.main(['check']) == 1
    assert f'REACHED, and the ledger says it is not: {gained} (' in capsys.readouterr().out
    handed.update(reach=then, probes=['A PROBE DOES NOT TAKE ITS BRANCH: a branch\n      the probe: a probe'])
    assert reach.main(['check']) == 1
    assert 'A PROBE DOES NOT TAKE ITS BRANCH: a branch' in capsys.readouterr().out
    # The counts. What the measurement comes to is the ledger's to the number, or the check fails.
    handed.update(reach={**then, lost: (then[lost][0] + 60, then[lost][1])}, probes=[])
    assert reach.main(['check']) == 1
    out = capsys.readouterr().out
    assert 'REACHED OTHERWISE THAN IS ON RECORD: 1 branches ran in another number of scenarios' in out
    assert f'{lost}\n      on record: {then[lost][0]} scenarios' in out and holds not in out
    # ... and so is which exploration it was: its scenarios, its sequences, the digest over their digests.
    for field, other in (('digest', '0' * 64), ('scenarios', 21), ('sequences', 15941)):
        handed.update(reach=then, exploration={**LEDGER['measured'], field: other})
        assert reach.main(['check']) == 1
        out = capsys.readouterr().out
        assert 'THE EXPLORATION IS NOT THE ONE THE LEDGER SAYS IT WAS TAKEN ON' in out and holds not in out
        assert f"measured:  {handed['exploration']}" in out
    # THE QUICK LOOK: the same exploration on the OTHER event table (tier 1's, under tier 2's scenarios) is held to
    # the ledger in everything but the table, and is told which table it was: it is not called the gate. Handed to
    # a check that was not asked for that table, it is another exploration than the one on record.
    quick = {**LEDGER['measured'], 'events': 'memory'}
    handed.update(reach=then, exploration=quick)
    assert reach.main(['check', '--events', 'memory']) == 0
    out = capsys.readouterr().out
    assert 'tier 2 of the exploration ON THE MEMORY EVENT TABLE comes to the ledger' in out and holds not in out
    assert out.endswith('The ledger is of the duckdb table, and so is the gate: this was the quick look\n')
    assert reach.main(['check']) == 1
    assert 'THE EXPLORATION IS NOT THE ONE THE LEDGER SAYS IT WAS TAKEN ON' in capsys.readouterr().out
    handed.update(exploration={**quick, 'sequences': 15941})
    assert reach.main(['check', '--events', 'memory']) == 1
    assert 'THE EXPLORATION IS NOT THE ONE THE LEDGER SAYS IT WAS TAKEN ON' in capsys.readouterr().out
    assert handed['measured'] == 11
    # A ledger that is not of the source as it stands: nothing is measured, and it is not a pass.
    doctored = copy.deepcopy(LEDGER)
    held_of(doctored)[gained].update(signed='')
    a_copy_of_the_ledger(tmp_path, monkeypatch, doctored)
    handed.update(reach=then, probes=[], exploration=LEDGER['measured'])
    assert reach.main(['check']) == 1 and reach.main(['static']) == 1
    assert capsys.readouterr().out.count(f'{gained}: its line is not signed') == 2
    assert handed['measured'] == 11


def test_a_ledger_whose_counts_or_exploration_were_edited_is_not_the_ledger_of_the_measurement_it_was_taken_from(
        tmp_path, monkeypatch, capsys):
    """The seeds a review made, as the file would be doctored: a count of scenarios changed (121
    to 21; one that hangs on ONE scenario to 77; one in the middle from 50-odd to 60-odd),
    the first sequence of a branch swapped for another's, and the digest of the exploration
    set to nothing. The checker of the file has nothing against any of them (it is a ledger,
    of this source). The MEASUREMENT the ledger was taken from has: each ends the check with
    1, and none is told that the ledger holds. And the default suite has, without any
    measurement: the one number over the whole reached half is pinned."""
    then = reach_on_record()
    monkeypatch.setattr(reach, '_measured', lambda _arguments, _names: (then, LEDGER['measured']))
    monkeypatch.setattr(reach, 'hold_probes', lambda _ledger, _events: [])
    everywhere = [name for name, each in held_of(LEDGER).items() if each['scenarios'] == 121]
    alone = [name for name, each in held_of(LEDGER).items() if each['scenarios'] == 1]
    middling = [name for name, each in held_of(LEDGER).items() if 50 <= each['scenarios'] < 60]
    assert everywhere and len(alone) == 3 and middling

    def counted(name, count):
        return lambda ledger: held_of(ledger)[name].update(scenarios=count)
    seeds = {
        'a count: 121 -> 21': counted(everywhere[0], 21),
        'a count: 1 -> 77': counted(alone[1], 77),
        'a count in the middle: + 10': counted(middling[0], held_of(LEDGER)[middling[0]]['scenarios'] + 10),
        'a first sequence: another branch\'s': lambda ledger: held_of(ledger)[alone[0]].update(
            first=held_of(LEDGER)[alone[1]]['first']),
        'the digest of the exploration': lambda ledger: ledger['measured'].update(digest='0' * 64),
    }
    for seed, change in seeds.items():
        ledger = copy.deepcopy(LEDGER)
        change(ledger)
        assert reach.faults(ledger, SOURCE) == [], seed
        a_copy_of_the_ledger(tmp_path, monkeypatch, ledger)
        assert reach.main(['check']) == 1, seed
        out = capsys.readouterr().out
        assert 'tier 2 of the exploration is its ledger' not in out, seed
        assert ('REACHED OTHERWISE THAN IS ON RECORD: 1 branches' in out) != (seed.startswith('the digest')), seed
        assert ('THE EXPLORATION IS NOT THE ONE THE LEDGER SAYS IT WAS TAKEN ON' in out) == (
            seed.startswith('the digest')), seed
        if not seed.startswith('the digest'):
            assert reach.reach_digest({name: (each['scenarios'], each['first'])
                                       for name, each in held_of(ledger).items() if each['scenarios']}) != REACH, seed


def test_record_ends_with_1_until_every_branch_has_its_line_and_probes_with_1_for_a_probe_that_fails(
        tmp_path, monkeypatch, capsys):
    """``record`` and ``probes`` as they are run, on what they are HANDED (their parts are held
    above: what a ledger taken again is made of, what is wrong with one, what a probe is held
    to; that the COMMANDS end as they say was held by nothing). ``record`` on the ledger's own
    measurement: the same ledger is written again, to the byte, and it ends with 0. On a
    measurement that has lost a branch: the ledger IS written, the lost branch is said with
    the sequence that used to take it, it has no line, and the command ends with 1; and so it
    does when a probe of the ledger it wrote fails. ``probes`` ends with 1 for a probe that
    does not take its branch, and with 0 when every one does."""
    path = a_copy_of_the_ledger(tmp_path, monkeypatch)
    then = reach_on_record()
    handed: dict = {'reach': then, 'probes': []}
    monkeypatch.setattr(reach, '_measured', lambda _arguments, _names: (handed['reach'], LEDGER['measured']))
    monkeypatch.setattr(reach, 'hold_probes', lambda _ledger, _events: list(handed['probes']))
    assert reach.main(['record']) == 0
    out = capsys.readouterr().out
    assert out.endswith(f'the ledger was written to {path}\n') and 'note: ' not in out
    assert f'reach digest {REACH}' in out and path.read_text() == reach.written(LEDGER)
    lost = a_reached(LEDGER)
    handed['reach'] = {name: each for name, each in then.items() if name != lost}
    assert reach.main(['record']) == 1
    out = capsys.readouterr().out
    assert (f'note: NO LONGER REACHED, and it has no line: {lost} (it ran in {then[lost][0]} scenarios, first in '
            f'{then[lost][1]})') in out
    assert f'the ledger was written to {path}, and is not whole yet (1):' in out and f'{lost}: NO LINE.' in out
    assert held_of(reach.read_ledger())[lost] == {'scenarios': 0, 'why': '', 'signed': ''}
    path.write_text(reach.written(LEDGER))
    handed.update(reach=then, probes=['A PROBE DOES NOT TAKE ITS BRANCH: a branch\n      the probe: a probe'])
    assert reach.main(['record']) == 1
    assert 'is not whole yet (1):\n  A PROBE DOES NOT TAKE ITS BRANCH: a branch' in capsys.readouterr().out
    assert reach.main(['probes']) == 1
    assert capsys.readouterr().out.startswith('1 probes do not take their branch:\n\n  A PROBE DOES NOT TAKE ITS')
    handed['probes'] = []
    assert reach.main(['probes']) == 0
    assert capsys.readouterr().out == f"each of the ledger's {LINES[0] + LINES[3]} probes takes its branch\n"


# ---------------------------------------------------------------------------
# THE PROBES
# ---------------------------------------------------------------------------

_PLAYED: dict = {}


def played_probes() -> dict:
    """the probe (as JSON) -> the branches it took: every probe of the ledger, each played once,
    alone in a world of its own, under the instrument."""
    if not _PLAYED:
        probes = reach.distinct_probes(LEDGER)
        _PLAYED.update(zip((json.dumps(probe, sort_keys=True) for probe in probes),
                           reach.play_probes(probes, catalogue.events())))
    return _PLAYED


def as_played(ledger) -> list:
    """What each distinct probe of a ledger took, in its order: for a ledger whose probes are
    all probes of the ledger on file."""
    return [played_probes()[json.dumps(probe, sort_keys=True)] for probe in reach.distinct_probes(ledger)]


def test_the_probes_of_the_ledger_take_the_branches_they_are_the_lines_of():
    """A line with a probe says: the model can ALREADY do something that takes this branch, and
    no scenario does it. That is a measurement, and it is taken here, of every one of them:
    each probe is played alone in a world of its own, under the instrument (a sequence as
    the exploration plays one, on this tier's event table; a cell as the chokepoint table
    runs one), and takes every branch it is the line of."""
    lines = reach.probes_of(LEDGER)
    probes = reach.distinct_probes(LEDGER)
    took = as_played(LEDGER)
    assert reach.hold_probes(LEDGER, took=took) == []
    by = played_probes()
    assert all(name in by[json.dumps(probe, sort_keys=True)] for name, probe in lines)      # (said again, by hand)
    # 57 lines, 31 probes: 42 lines are 22 sequences and 15 are 9 cells of the chokepoint table. Fifteen of
    # the sequences are one caller action alone (a cell of the single-step product; the fifteenth, since
    # 2026-12-22, a protective trailing stop that states no trail, which two lines carry); one of three is where
    # nothing is wrong, against a broker whose execution reports are late (seven lines carry it: what a trim
    # that is refused before an order was reserved for it is answered, BUG-187); one of three and one of four
    # are in a world where a read goes unanswered, with a restart or a dropped socket in it, which no scenario
    # has there (the branches of the fix units: no opening while a setup is owed; a reservation held on the
    # word of the journal alone); one is four symbols where nothing is wrong, against a broker that confirms a
    # cancel late. Two came with the trunk of fast-batch-26: the open that is refused while a setup is owed, ASKED
    # AGAIN under its id (four symbols; six lines of the claim-again that decision 17a added carry it), and three
    # symbols where nothing is wrong - the operator's stop, a broker that rejects the next order, and a direct
    # order through zero, whose reducing part cancels the stop and is rejected (decision 4: the stop is put back
    # and the opening part is not sent). One was put on its line after that ledger was taken (a line that said no
    # sequence was known): five symbols where the open-orders request goes unanswered - a close refused right
    # after a restart, which is remembered; a minute; an open refused with the positions read, which is not;
    # asked again under its id: the memory holds ANOTHER intent's refusal. The seven that are longer than one
    # symbol are judged below. (An eighth,
    # three symbols in a world the catalogue has the parts of and has not put together, was the probe of two lines
    # until a reduction waited for no quote: it no longer takes their branch, and is kept below for what it shows
    # now.)
    sequences = [probe for probe in probes if 'cell' not in probe]
    assert (len(lines), len(probes), len(sequences)) == (LINES[0] + LINES[3], 31, 22)
    assert sorted(len(probe['then']) for probe in sequences) == [1] * 15 + [3, 3, 3, 4, 4, 4, 5]
    assert sorted({probe['world'] for probe in sequences} - set(catalogue.WORLDS)) == []
    # None of them takes its branch by taking everything: each leaves most of the ten functions' branches alone.
    assert all(0 < len(each) < LEDGER['branches'] / 3 for each in took)
    # AND NOTHING A PROBE TAKES IS A BRANCH WHOSE LINE SAYS OTHERWISE (said again, by hand: the script holds it
    # too). A sequence of the catalogue's symbols that takes a branch on record as not reached is what that
    # branch's line has to say: every such branch carries a sequence as its probe (a line that says "nothing
    # takes it", or that it waits for a later component, of a branch a sequence takes is untrue). And what a
    # cell of the chokepoint table takes of them carries a probe.
    held = held_of(LEDGER)
    for probe, each in zip(probes, took):
        dark = sorted(branch for branch in each if not held[branch]['scenarios'])
        said_otherwise = [branch for branch in dark
                          if 'probe' not in held[branch] or ('cell' not in probe and not spelt(held[branch]))]
        assert said_otherwise == [], reach.probe_text(probe)


def test_a_probe_that_does_not_take_its_branch_is_named_and_so_is_a_line_that_a_probe_makes_untrue():
    """The two ways a line and the probes can disagree, each made on a copy of the ledger and
    named. A line's probe swapped for another line's: the branch is not taken by the probe
    it carries now. And a branch that a probe of ANOTHER line takes, whose own line is made to
    say that nothing takes it, that a later component is to bring it, or (the probe being a
    sequence) that it is the chokepoint table's and no sequence's: the line is untrue, and is
    named with the probe that says so. (That second way is how the ledger was found out: a
    line said "a fault point inside a call" of a branch three symbols take.)"""
    lines = reach.probes_of(LEDGER)
    took = played_probes()
    # One sequence that is the probe of two lines, and a branch of it that no OTHER probe of the ledger takes.
    first, sequence = next(
        (name, probe) for name, probe in lines
        if 'cell' not in probe and sum(1 for _other, its in lines if its == probe) == 2
        and [key for key, each in took.items() if name in each] == [json.dumps(probe, sort_keys=True)])
    (second,) = [name for name, probe in lines if probe == sequence and name != first]
    cell = next(probe for _name, probe in lines if 'cell' in probe)

    def doctored(change) -> list:
        ledger = copy.deepcopy(LEDGER)
        change(held_of(ledger)[first])
        return reach.hold_probes(ledger, took=as_played(ledger))
    assert doctored(lambda line: None) == []
    otherwise = (f'A PROBE TAKES A BRANCH WHOSE LINE SAYS OTHERWISE: {first}\n'
                 f'      the probe: {reach.probe_text(sequence)}\n      its line: ')
    # 1. the line carries a probe that does not take its branch (and the sequence that does take it is still the
    #    probe of the other line: so the line, which now says "a cell, and no sequence", is untrue as well)
    assert doctored(lambda line: line.update(probe=cell)) == [
        f'A PROBE DOES NOT TAKE ITS BRANCH: {first}\n      the probe: {reach.probe_text(cell)}',
        otherwise + repr(held_of(LEDGER)[first]['why'])]
    # 2. the line says that nothing takes the branch
    nothing = 'out of scope: nothing takes it, and here is an argument'
    assert doctored(lambda line: (line.pop('probe'), line.update(why=nothing))) == [otherwise + repr(nothing)]
    # 3. the line says that a later component is to bring what the branch needs
    later = 'needs: a fault point inside a call'
    assert doctored(lambda line: (line.pop('probe'), line.update(why=later, waits=['C18']))) == [
        otherwise + repr(later)]
    # ... and the other line of that sequence is never the one that is named.
    assert second in took[json.dumps(sequence, sort_keys=True)]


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


JOURNAL_ONLY = ("Trader.unobserved_reduction_quantity :: if self._journal_only(verdict['observation']) #1 "
                '-> true')


def test_one_symbol_more_after_a_sequence_the_ledger_holds_takes_the_branch_its_line_carries_it_for():
    """``suggest --deep``, small. What it goes one symbol further than is every sequence the
    ledger HOLDS: the first sequence of every branch that ran (but the one whose scenario's
    servers take time to start: a probe has no word for that), and every beginning of every
    sequence a line carries. After one of them (the operator's resting exit, a dropped
    socket, and the minute of the reconnection, where the open-orders request goes
    unanswered), of four symbols: a second exit takes the branch on which a reservation is
    held on the word of the journal alone, and is the very sequence the line carries; the one
    that is no caller's symbol (a partial fill is the market's) is not played; and nothing is
    suggested for a branch that is on record as reached by something shorter than it is.
    (This was held on another line: three symbols that put an earlier call's stop back, where
    the ledger had said "a fault point inside a call". Tier 2 takes that branch itself now.)"""
    held = reach.sequences_held(catalogue, LEDGER)
    assert all(reach.probe_faults(probe) == [] for probe in held)
    witnesses = {witness for witness in on_record()
                 if not catalogue.SCENARIOS[witness.partition(reach.WITNESS)[0]].zmq_start}
    carried = {json.dumps({**probe, 'then': probe['then'][:length]}, sort_keys=True)
               for _name, probe in reach.probes_of(LEDGER) if 'cell' not in probe
               for length in range(1, len(probe['then']) + 1)}
    # (38 beginnings and 118 held: one more held since 2026-12-29, the 82nd sequence that answers for a branch, and one more of each
    # since the 22nd, a protective trailing stop that states no trail. They were 37 and 116: five more of each than when the ledger was taken, the five beginnings of the
    # sequence that was put on a line afterwards - a refusal remembered for ANOTHER intent.)
    assert (len(on_record()) - len(witnesses), len(carried)) == (1, 38)
    assert {json.dumps(probe, sort_keys=True) for probe in held} >= carried
    assert len(held) == len({json.dumps(probe, sort_keys=True) for probe in held}) == 118
    prefix = {'world': 'open-orders-unanswered', 'start': 'long-100',
              'then': ['simple.sell-40-lmt', 'drop', 'long-wait']}
    assert prefix in held
    said: list = []
    took = reach.deeper([prefix], said.append, symbols=(
        'simple.sell-40-mkt', 'cancel.oldest', 'partial', 'retry.last-intent'))
    assert took[JOURNAL_ONLY] == [{**prefix, 'then': prefix['then'] + ['simple.sell-40-mkt']}]
    assert took[JOURNAL_ONLY] == [held_of(LEDGER)[JOURNAL_ONLY]['probe']]
    # (`partial` is no caller's symbol: the market's. The other three are played; each is on record for the
    # branches its sequence takes, which are its beginning's as well as its own.)
    assert len(said) == 1 and said[0].startswith(f'after {reach.probe_text(prefix)}: 3 sequences in ')
    assert {tuple(probe['then'][3:]) for probes in took.values() for probe in probes} == {
        ('simple.sell-40-mkt',), ('cancel.oldest',), ('retry.last-intent',)}
    # A prefix that is no sequence (its symbol does not apply where its turn comes) is refused, and not skipped.
    with pytest.raises(reach.ReachError, match='partial does not apply where its turn comes'):
        reach.deeper([{'world': 'nominal', 'start': 'flat', 'then': ['partial']}], symbols=('protect.stp',))


def test_suggest_says_of_each_branch_the_shortest_thing_that_takes_it_alone(tmp_path, monkeypatch, capsys):
    """``suggest`` as it is run, on what its jobs are HANDED to have found (the jobs are minutes:
    every cell of the product, every cell of the table and, with ``--deep``, one symbol more
    after every sequence the ledger holds). Of each branch it says the first thing that takes
    it when it is played ALONE, a caller action alone before a cell of the table and that
    before a longer sequence, the shortest first; and of every other branch, that nothing
    which was tried does."""
    lines = reach.probes_of(LEDGER)
    single_name, single = next((name, probe) for name, probe in lines
                               if 'cell' not in probe and len(probe['then']) == 1)
    cell_name, cell = next((name, probe) for name, probe in lines if 'cell' in probe)
    deep_name = JOURNAL_ONLY
    deep = held_of(LEDGER)[deep_name]['probe']
    longer = {**deep, 'then': ['resize.same'] + deep['then']}
    handed = {'product': [{single_name: [single]}], 'table': [{cell_name: [cell]}],
              'deeper': [{deep_name: [longer]}, {deep_name: [deep], single_name: [longer]}]}
    asked: list = []

    def jobs(command, of, _extra, _workers, _work, _said):
        asked.append((command, len(of)))
        return handed[command]
    monkeypatch.setattr(reach, 'run_jobs', jobs)
    out = tmp_path / 'suggested.json'
    assert reach.main(['suggest', '--deep', '--out', str(out), '--work', str(tmp_path / 'work')]) == 0
    assert asked == [('product', len(catalogue.WORLDS)), ('table', 2 * len(catalogue.TOKENS)),
                     ('deeper', len(reach.sequences_held(catalogue, LEDGER)))]
    suggested = json.loads(out.read_text())
    assert list(suggested) == [name for name, each in held_of(LEDGER).items() if not each['scenarios']]
    assert {name: probe for name, probe in suggested.items() if probe} == {
        single_name: single, cell_name: cell, deep_name: deep}
    assert capsys.readouterr().out.strip() == (
        'of the 529 branches that no sequence of tier 2 takes: 1 are taken by a caller action of the catalogue alone, '
        '1 more by a cell of the chokepoint table, 1 more by one symbol after a sequence the ledger holds, and 526 by '
        f'none of them: {out}')
    # Without --deep nothing goes one symbol further, and nothing is said of it.
    asked.clear()
    assert reach.main(['suggest', '--out', str(out), '--work', str(tmp_path / 'work')]) == 0
    assert [command for command, _jobs in asked] == ['product', 'table']
    assert json.loads(out.read_text())[deep_name] is None
    assert capsys.readouterr().out.strip() == (
        'of the 529 branches that no sequence of tier 2 takes: 1 are taken by a caller action of the catalogue alone, '
        f'1 more by a cell of the chokepoint table, and 527 by none of them: {out}')


# ---------------------------------------------------------------------------
# THE PROBES THAT NOBODY ELSE PLAYS, JUDGED
#
# A probe is about REACH, and the script asks nothing else of it (it plays every one with no
# finding answering for anything). But seven of the sequences are longer than one symbol, in a
# world, against a broker or at a depth that no scenario has, so nobody else plays them. Here
# each is JUDGED: by the specification, strictly, after every step and a second after the
# last, with NO finding answering. They are SEVEN on the trunk of fast-batch-26. In five of them nothing
# stands; in the sixth (a direct order through zero whose reducing half the broker rejects) one verdict
# does, the harm of a pinned finding, FN-AE, at a door where that finding is not held to answer: nobody
# answers for it; in the seventh (a close refused right after a restart, then an open refused and asked
# again) one does, and it is a pinned finding's own, FN-I's, held to that finding and to no other.
# (They were five. The
# fifth is no probe of the ledger of the trunk of fast-batch-17: it no longer takes the branch
# it was carried for, and something DOES stand in it now. It is kept below, pinned to exactly
# that, as a finding against the unit that changed it: D41.) (In a sixth, which was
# no probe of the ledger of the first trunk, four verdicts did: one was a pinned finding's own,
# FN-J's, and three were of a finding that this ledger made, by being told its line was
# untrue. BUG-05, commit b03a1e9c, closed both: an exit through the approve path names what
# it cancelled, and the record of what a call displaced is read by that call or discarded,
# never left for the next one. The sequence is kept, and is held to showing nothing.)
#
# TWO OF THE SEVEN SEND NOTHING, AND THAT IS THEIR POINT (the second is the first, asked again
# under its id): a process that starts while the broker leaves the positions request
# unanswered, a minute, and an OPEN, which the opening policy refuses while a setup is owed
# (BUG-69). The specification says nothing of an open that is
# refused. What it says of a CLOSE asked there is a finding against that unit, and is pinned
# where the pinned sequences are: this file holds that the close takes the same branch, and
# judges nothing (SAID_OF_A_SEQUENCE).
#
# THE SEVENTH SENDS NOTHING EITHER, AND ONE OF ITS REFUSALS IS OF A CLOSE (REFUSED_BESIDE_A_CLOSE): where
# the broker leaves the open-orders request unanswered, a SELL of 40 against 100 held is asked right after
# the restart, while the link is down by production's own doing (it reconnects to run the failed setup
# again), and is refused and journaled REJECTED. That is the beginning of FN-I's second pinned sequence
# (tests/invariants/test_execution_path.py, "an exit asked while production reconnects to run its setup
# again"), to the line: I3 `final`, and FN-I answers for it. It is not FN-V's: there the positions were
# never read and the close is taken for an opening with the link UP; here they were read, and the sell is
# an exit by its direction, which is why its refusal is remembered. The open that follows a minute later
# and its repeat are refused as every open is while a setup is owed, and the specification says nothing
# of them.
#
# (The fourteen probes that are one caller action are cells of the single-step product, which
# the model's own table judges.)
# ---------------------------------------------------------------------------

# CLOSED by BUG-05, commit b03a1e9c ("exits a placement cancelled are accounted for by that placement, on every
# path"): what the finding was, as it was written when the ledger made it.
FN_AK = ('FN-AK (a provisional id: reported with the reach ledger, and not yet an entry of '
         'tests/execution_model/findings.py): the record of the working exits a call displaced outlives the call. '
         'An exit through the approve path leaves it behind (nobody takes it: FN-J), the chokepoint clears it only '
         'AFTER its early refusals, and the next protective order that is refused there finds it: a stop that is '
         'refused as malformed puts the EARLIER call\'s stop back, that restore cancels the caller\'s working '
         'close, and the answer names neither '
         '[trader/trading/executioner.py:835; trader/trading/trading_runtime.py:7062-7071 and :7111-7119; '
         'trader/messaging/trader_service_api.py:390-413]')

# the symbols of a probe, joined -> every verdict of the STRICT specification in it, in order: (whose it is, the
# verdict in one line, as a pinned sequence states one). Nothing, for a sequence in which nothing stands.
STANDS = {
    'simple.sell-40-lmt > protect.stp.strategy > fill-during-cancel > simple.sell-100-mkt': (),
    'simple.sell-100-mkt > fill > resize.same': (),
    'restart > long-wait > simple.buy-100-mkt': (),
    'simple.sell-40-lmt > drop > long-wait > simple.sell-40-mkt': (),
    # (The two that came with the ledger of the trunk of fast-batch-26.)
    'restart > long-wait > simple.buy-100-mkt > retry': (),
    # (... in which ONE verdict stands, and NO finding of a register answers for it. It is the harm of a pinned
    # finding, FN-AE, "the half of a position-crossing request that opens is not sent once the broker has
    # rejected the half that reduces" - here on the DIRECT path, beside the operator's stop, which the rejected
    # half had cancelled and which is put back. FN-AE is held to the approve path (the review of the third
    # pass, 2026-12-16: until D57 the direct door sent both parts, and the finding never answered there), so
    # at this door the verdict is pinned on its own, against D57: WHAT A PUT-BACK BRINGS BACK, below. The
    # specification holds the authorised opening of 50 to be owed; the owner's decision is still needed.)
    'protect.stp > reject-next-201 > simple.sell-150-mkt': (
        (None, 'I12/unplaced SIMX asked=150 cover=100 grant=50 opening=50 owed=100 own=100 placed=100 '
               'position=100 reducing=100 sent=100 working=100 | failed UNKNOWN'),),
    # (The one that was put on its line after that ledger was taken: the line had said that no sequence was
    # known. ONE verdict stands in it, and it is a pinned finding's own: FN-I, "the link is down by production's
    # own doing while it reconnects to run again a first setup the broker left unanswered, and an exit asked
    # then is journaled REJECTED" - the SELL of 40 that is asked right after the restart, to the line of that
    # finding's second pinned sequence. D07b repairs the repeat of THAT close, in the same process, once a setup
    # has completed; here it is never asked again - what is asked again is the open refused a minute later.)
    'restart > simple.sell-40-mkt > long-wait > simple.buy-40-mkt > retry': (
        ('FN-I', 'I3/final SIMX cover=100 owed=40 position=100 reducing=40 | failed not-submitted REJECTED'),),
}
# The probes none of whose requests puts an order on the wire, and are meant not to: an open that is refused
# while a connection's setup is owed, and the same open asked again under its id.
NOTHING_SENT = ('restart > long-wait > simple.buy-100-mkt', 'restart > long-wait > simple.buy-100-mkt > retry')
# ... and the one that sends nothing where 100 are held: a CLOSE that is refused while the link is down for the
# setup's re-run (the verdict above is of it), and then an open refused, once and again.
REFUSED_BESIDE_A_CLOSE = ('restart > simple.sell-40-mkt > long-wait > simple.buy-40-mkt > retry',)
# (No probe of the ledger any more. Until BUG-05: FN-J's I5f/undisclosed of the exit, and three of FN-AK's of the
# refused stop: I4/malformed-request, I8/unneeded and I5f/undisclosed, each `| failed UNKNOWN`.)
FN_AK_SEQUENCE = 'protect.stp > approve.sell-100-mkt > malformed.protect.no-trigger'


def longer_probes() -> dict:
    """the symbols of a probe, joined -> the probe: of every sequence probe longer than one symbol."""
    return {reach.SEPARATOR.join(probe['then']): probe for _name, probe in reach.probes_of(LEDGER)
            if 'cell' not in probe and len(probe['then']) > 1}


def stated(verdict, step) -> str:
    """A verdict in one line, as a pinned sequence states one (``tests/invariants/
    test_execution_path.py``): its rule and clause, the instrument, every number the rule
    computed that is not zero, how many orders it names, and (of a caller action) what the
    caller was told in structured fields."""
    parts = [f'{verdict.rule}/{verdict.clause}'] + ([{X.conid: X, Y.conid: Y}[verdict.conid].symbol]
                                                    if verdict.conid else [])
    parts += [f'{name}={value:g}' for name, value in sorted(verdict.numbers.items()) if value]
    if verdict.orders:
        parts.append(f'orders={len(verdict.orders)}')
    if step.report is not None:
        parts += ['|', 'ok' if step.report.ok else 'failed'] + ['not-submitted'] * step.report.not_submitted
        parts.append(step.report.status or 'no-row')
    return ' '.join(parts)


def judged_strictly(key: str, probe=None) -> tuple:
    """(the sequence as it ended, every judged step of its world): a probe played as the
    exploration plays a sequence, with NO finding answering for anything. ``probe``: a
    sequence that is no probe of the ledger any more, and is kept for what it showed."""
    probe, steps = longer_probes()[key] if probe is None else probe, []
    played = play(reach.scenario_of(reach.harness(), probe), tuple(probe['then']), catalogue.events(), pinned=(),
                  steps=steps)
    return played, tuple(steps)


def test_every_sequence_among_the_probes_that_nobody_else_plays_is_judged():
    assert sorted(longer_probes()) == sorted(STANDS)
    # (No two of them are the same symbols in two worlds: each is told from the others by its symbols.)
    assert len(longer_probes()) == len({json.dumps(probe, sort_keys=True) for _name, probe in reach.probes_of(LEDGER)
                                        if 'cell' not in probe and len(probe['then']) > 1})
    # ... and none of them is a sequence of a scenario: no scenario has its world, its broker and its symbols.
    for key, probe in longer_probes().items():
        symbols = set(probe['then'])
        assert not [scenario.name for scenario in catalogue.scenarios(3)
                    if symbols <= set(scenario.alphabet) and len(probe['then']) <= scenario.depth
                    and (scenario.environment.name, scenario.start.name, scenario.disposition.name) == (
                        probe['world'], probe['start'], probe.get('broker', 'prompt'))], key


@pytest.mark.parametrize('key', list(STANDS))
def test_a_probe_that_nobody_else_plays_is_judged_strictly_and_shows_exactly_what_is_pinned_of_it(key):
    """What the strict specification says of the sequence is what is pinned of it, to the
    number and to what the caller was told: nothing, of five of the seven; of the sixth
    one verdict that no finding answers for (FN-AE's harm, at the door FN-AE is not held to);
    of the seventh one that is a pinned finding's own (FN-I: the close that is refused while
    production reconnects to run its setup again). And it is judged of something: every one
    of them puts an order on
    the wire (but the two whose requests are an open that is refused, once and again: each
    is asked, answered as a refusal that says nothing was sent, and sends nothing; and the
    one that begins with a close refused where 100 are held, whose three requests are
    answered so too, the verdict being of the first), and is
    judged after each of its steps and once more. (A
    verdict that a register's finding answers for is held to that finding and to no
    other; one of FN-AK's, to the last symbol.)"""
    played, steps = judged_strictly(key)
    said = [(step, verdict) for step in steps for verdict in step.unattributed]
    assert [stated(verdict, step) for step, verdict in said] == [line for _whose, line in STANDS[key]]
    assert played.judged > len(key.split(reach.SEPARATOR))
    if key in NOTHING_SENT + REFUSED_BESIDE_A_CLOSE:
        calls = [step for step in steps if step.kind == 'call']
        held, sides = (0.0, ['BUY'] * len(calls)) if key in NOTHING_SENT else (100.0, ['SELL', 'BUY', 'BUY'])
        assert played.orders == 0 and len(calls) == len(key.split(reach.SEPARATOR)) - 2
        assert [asked.action.side for asked in calls] == sides
        for asked in calls:
            assert asked.received == ()
            assert not asked.report.ok and asked.report.not_submitted and asked.before.truth[X.conid] == held
        if key in REFUSED_BESIDE_A_CLOSE:
            # The verdict is of the close, the first request, and of nothing else; what is asked again is the
            # open (the intent of the second request, and not the close's).
            assert [step for step, _verdict in said] == calls[:1]
            assert calls[2].action.intent == calls[1].action.intent != calls[0].action.intent
    else:
        assert played.orders >= 1
    for (step, verdict), (whose, _line) in zip(said, STANDS[key]):
        if whose != FN_AK:
            assert [finding.id for finding in explored.PINNED
                    if finding.answers_for(verdict, step, steps[:step.number])] == ([whose] if whose else [])
        else:
            assert step.name == key.split(reach.SEPARATOR)[-1] and step is steps[-2]    # (its last symbol)


@pytest.mark.parametrize('key', [FN_AK_SEQUENCE])
def test_finding_fn_ak_a_protective_order_that_is_refused_touches_nothing_another_call_displaced(key):
    """FN-AK, CLOSED (BUG-05, commit b03a1e9c): this was the strict xfail that said what a fix
    looks like, and it passes. The refused protective order sends nothing and cancels nothing:
    the stop the EARLIER call displaced is not put back by it (that call's record was read by
    that call), so the caller's working close is left alone, and the specification says
    nothing of the step. (The sequence was a probe of the ledger, for the branch on which an
    earlier call's stop is put back. In the ledger of the trunk tier 2 takes that branch
    itself, by another road, and the line and its probe are retired: the sequence is kept
    here for the finding it showed, and is played as it was.)"""
    assert key not in STANDS and key not in longer_probes() and 'CLOSED' not in FN_AK   # (its words: as written)
    _played, steps = judged_strictly(key, {'world': 'nominal', 'start': 'long-100',
                                           'then': key.split(reach.SEPARATOR)})
    last = steps[-2]
    assert last.kind == 'call' and [stated(verdict, last) for verdict in last.unattributed] == []
    assert last.received == () and last.evidence.cancels == () and not last.report.ok
    assert [stated(verdict, step) for step in steps for verdict in step.unattributed] == []


# ---------------------------------------------------------------------------
# A SEQUENCE THAT WAS A PROBE, AND IS WORSE THAN IT WAS (D41, BUG-66, commit c7c5c6b8)
#
# Three symbols the catalogue has, in a world it has the parts of and has not put together (an approved proposal
# is asked for AND no quote is to be had), against a broker whose position report is late: an exit of the whole
# position, its fill, and a direct order for one and a half times what was held. The ledger carried it as the
# probe of the branch on which a direct order with no authority to open, no share of which reduces anything, is
# refused; and, judged strictly, nothing stood in it.
#
# ON THE TREE THE MODEL WAS FIRST BROUGHT TO the third request waited for its quote under the order lock, for the
# fifteen seconds a silent market takes; the position report of the fill landed in that wait; when the order path
# read the position the order was all opening, and it was REFUSED with nothing sent.
#
# ON THE TRUNK OF FAST-BATCH-17 a reduction waits for no quote (the owner's decision 16a, built by D41). Nothing
# is read for this order before the lock (it carries no authority to open), nothing waits, and the order path
# splits it on the position REPORT, which still says 100: a SELL of 100 at the market is PLACED as the reducing
# half of a flip. The fill had been reported to this process as an execution a step earlier; nothing is held.
# The 100 shares open a short that no proposal approved.
#
# The harm is FN-A's (between a fill and the position report that reflects it, an exit is classified and sized
# on the report), which is pinned, and whose predicate answers for both verdicts in a record. The unit did not
# make it: it took away a wait in which, where no quote is to be had, the report used to arrive (THE EXTENT OF
# IT, below: it is not of this one world). That is still one more
# place where a caller who is told "an approved proposal is required" gets a market order with no approval, and
# it is pinned here to exactly what stands, with a strict xfail that says what its fix looks like.
# ---------------------------------------------------------------------------

# SINCE W1 (the owner's answer A of 2026-12-16, "Wait 2 s, then as today", as the unit was revised to his answers
# of 2026-12-18) an order asked right after a fill of this service's own order WAITS, before the account order
# lock, for the broker's position report: for as long as the size the broker tells for the instrument is not the
# size the own fills explain, and at most until the unit's bound after the LATEST of those fills. It is then judged
# afresh. THE BOUND IS THREE SECONDS since the owner's decision of 2026-12-19 (it was two, the figure of his answer,
# until then: on the paper gateway that day the report of the first fill in a name the account's position list had
# no row for came 0.907 to 1.947 s after the fill, thirteen times of thirteen, four of them within 100 ms of two
# seconds). So everything in this part of the file that was found against a broker whose position report is half a
# second behind (`position-late`) is CLOSED THERE: the report lands inside the wait and the order is read on the
# true position. AND ALL OF IT REMAINS where the report does not come inside the bound: against the broker that
# holds its position report back until it is made to deliver it (`position-held`) the order waits until the three
# seconds after the fill are up (2.95 s of the world's clock: a caller arrives 0.05 s after the fill was seen) and
# is then read on the stale report, to the frame, to the number and to the verdict, as before the unit ("Where
# the picture has not arrived in 2 s the behaviour is the one before, and stays pinned": the record of the answer,
# docs/REMEDIATION_2026-12.md, "Answered 2026-12-16", row A; in 3 s, since 2026-12-19). EVERY CLOCK OF THIS PART
# THAT IS THE BOUND WAS PLAYED AGAIN ON THE TREE WITH THE BOUND OF THREE SECONDS, and is that play's: one second
# more than it was, in every row, and no frame, cancel, answer or verdict of any row is another. Each
# sequence is therefore held twice: against `position-late` as an ordinary test of what is sent and told NOW, and
# against `position-held` to the old verdicts, with the strict xfail that names what remains. W1 does not cover a
# fill whose EXECUTION report is behind (the trader has seen no fill at all: FN-AB, `exec-late`) nor an order the
# broker has not ACKNOWLEDGED (FN-B, `ack-late`): those rows are as they were, to the pin.
#
# NEITHER OF THE TWO BROKERS IS THE PAPER GATEWAY AS IT WAS MEASURED (six fills of one share, 2026-12-14 to
# 2026-12-16): after a fill that OPENS a position from flat it tells the OLD size once more 16 ms after the fill's
# own status and the true size about 1.45 s after it; after a fill to flat, an add and a partial sale it tells the
# NEW size some milliseconds BEFORE the fill's status. What the unit does against that order of messages is staged
# at the end of this part ("THE GATEWAY'S MEASURED MESSAGE ORDER"): the closures below are closures against a
# broker that tells the true size once, half a second late, and are not offered as more. (Measured again on
# 2026-12-19, in the regular session, about forty fills: the late report followed the FIRST fill in a name that the
# account's position list had no row for, thirteen times of thirteen, 0.907 to 1.947 s after the fill, and no other
# fill - two openings from flat in a name with a row of size zero among them. The broker of the measured order
# sends it after every fill of a FLAT position, and was not changed: tests/execution_model/UNVERIFIED.md.)
W1_BOUND = 3.0                              # Trader.POSITION_PICTURE_WAIT_S: seconds, counted from the latest own fill
#                                             (2.0 until the owner's decision of 2026-12-19)
W1_ARRIVES = 0.05                           # World.GAP: a caller arrives this long after the step before (the fill)
W1_HELD_WAIT = 2.95                         # what an order asked right after a fill waits for a report that does not
#                                             come: until the bound after the FILL is up, not after the asking
#                                             (played on this tree; 1.95 while the bound was 2.0)
W1_REPORT_LANDS = 'position-late'           # the position report is 0.5 s behind its fill: inside the bound
W1_REPORT_HELD = 'position-held'            # ... is not delivered until the test delivers it: never inside it


def waited(steps, step) -> float:
    """The seconds of the world's clock a judged step took: since the step before it was judged."""
    return round(step.at - steps[step.number - 2].at, 6)


def test_the_bound_the_model_states_is_productions_and_the_two_brokers_stand_on_either_side_of_it():
    """What the two halves of every pair below rest on: the bound is production's own constant,
    the late position report of the simulated gateway is well inside it, and the held one is
    not a time at all (it comes when a test delivers it). And the bound runs from the FILL:
    a caller of a World arrives ``World.GAP`` after the step before it, so an order asked
    right after a fill has that much less than the bound to wait."""
    from execution_model import gateway
    from execution_model.world import World
    from trader.trading.trading_runtime import Trader
    assert Trader.POSITION_PICTURE_WAIT_S == W1_BOUND
    assert World.GAP == W1_ARRIVES and W1_HELD_WAIT == round(W1_BOUND - W1_ARRIVES, 6)
    assert DISPOSITIONS[W1_REPORT_LANDS].position == gateway.LATE_POSITION == 0.5 < W1_BOUND
    assert DISPOSITIONS[W1_REPORT_HELD].position is gateway.HELD is None


D41_SEQUENCE = 'simple.sell-100-mkt > fill > simple.sell-150-mkt'
D41_PROBE = {'world': 'approval-required+quote-silent', 'start': 'long-100', 'broker': 'position-late',
             'then': D41_SEQUENCE.split(' > ')}
D41_PROBE_HELD = {**D41_PROBE, 'broker': W1_REPORT_HELD}       # the report that does not come inside the bound
D41_STANDS = ('I1a/unauthorised SIMX beyond=100 opening=150 sent=100 | ok PARTIAL',
              'I2/now SIMX executable=100 opening=150 orders=1 | ok PARTIAL',
              'I2/now SIMX executable=100 orders=1')
D41_WORSE = ('D41 (BUG-66, commit c7c5c6b8: a reduction waits for no quote) against FN-A: where an approved proposal is '
             'asked for and no quote is to be had, a direct order for more than was held, asked after the exit that '
             'closed the position has filled and before the broker has reported the position, was refused with '
             'nothing sent until that unit (it waited fifteen seconds for its quote, and the report landed in the '
             'wait). It is split on the stale report now, and its "reducing" half is placed: SELL 100 at the market '
             'with nothing held, a short no proposal approved '
             '[trader/trading/trading_runtime.py:4316-4345 and :10490-10519; trader/messaging/trader_service_api.py:198].'
             ' SINCE W1 (the owner\'s answer A of 2026-12-16 as revised to his answers of 2026-12-18: before the order '
             'lock an order waits for the position report of its own fill, at most until the bound after that fill: 3 s '
             'since his decision of 2026-12-19, the 2 s of the answer until then) THIS IS '
             'CLOSED WHERE THE REPORT ARRIVES INSIDE THE BOUND, and the pin is of what remains: the report that does not '
             'arrive inside the bound (the broker `position-held`), after which the order is read on the stale report '
             'exactly as before '
             '[trader/trading/trading_runtime.py (Trader._position_picture_behind, Trader._wait_for_the_position_picture)]')


def test_a_sequence_that_was_a_probe_places_an_unapproved_market_order_since_a_reduction_waits_for_no_quote():
    """WHAT REMAINS OF IT SINCE W1, to the number and to what the caller is told: the same sequence
    against a broker whose position report DOES NOT COME inside the bound (`position-held`).
    The third request waits before the order lock until the three seconds after the fill are
    up (2.95 s of the world's clock: it was asked 0.05 s after the fill), and is then what it was: one frame on the wire, SELL 100 at the market, with nothing held
    and the fill already reported to the process as an execution; the caller is told PARTIAL
    (the reducing half placed, the opening half refused for want of a proposal). The strict
    specification says I1a (unauthorised) and I2 (now) of the step, and I2 (now) a second
    later; each is answered for by FN-A and by no other pinned finding. (Against
    `position-late`, where the report lands inside the wait, nothing of it is sent: the test
    below.) It is no probe of the ledger any more (its line is a request's now: a direct
    order sent reduce-only where nothing is held), and no sequence of the catalogue is in
    this world."""
    assert D41_SEQUENCE not in STANDS and D41_SEQUENCE not in longer_probes()
    assert D41_PROBE['world'] not in catalogue.WORLDS and D41_PROBE_HELD['broker'] == 'position-held'
    played, steps = judged_strictly(D41_SEQUENCE, D41_PROBE_HELD)
    said = [(step, verdict) for step in steps for verdict in step.unattributed]
    assert tuple(stated(verdict, step) for step, verdict in said) == D41_STANDS
    for step, verdict in said:
        assert [finding.id for finding in explored.PINNED
                if finding.answers_for(verdict, step, steps[:step.number])] == ['FN-A']
    first, _fill, last = [step for step in steps if step.kind in ('call', 'event')]
    assert [(wire.side, wire.quantity, wire.order_type) for wire in last.received if not wire.what_if] == [
        ('SELL', '100.0', 'MKT')]
    assert (last.report.ok, last.report.status, last.report.not_submitted) == (True, 'PARTIAL', False)
    # What the process had been told when it placed it: the execution, and not yet the position.
    assert (last.before.truth[X.conid], last.before.told[X.conid], last.before.reported[X.conid]) == (0.0, 0.0, 100.0)
    assert played.orders == 2 and first.report.ok
    # ... when the bound after the FILL was up, and not a moment of the world's clock more: the report was still
    # held when it was judged, and is a second later.
    assert waited(steps, last) == W1_HELD_WAIT and steps[-1].after.reported[X.conid] == 100.0


@pytest.mark.parametrize('probe', [
    pytest.param(D41_PROBE, id='position-late'),
    pytest.param(D41_PROBE_HELD, id='position-held',
                 marks=pytest.mark.xfail(strict=True, raises=AssertionError, reason=D41_WORSE))])
def test_finding_a_direct_order_with_nothing_left_to_reduce_sends_nothing_where_a_proposal_is_asked_for(probe):
    """CLOSED BY W1 WHERE THE REPORT ARRIVES INSIDE THE WAIT (`position-late`): this was the strict
    xfail that said what a fix looks like, and there it passes. The third request waits 0.45 s
    of the world's clock for the position report (the fill was half a second ago less the
    0.05 s the world had already moved on), is read on a position of nothing, and is refused
    whole at the service's door for want of an approved proposal: no frame, "not submitted",
    no row of its own, and the specification says nothing of any step.

    STILL PINNED WHERE IT DOES NOT (`position-held`): the bound runs out, the order is split
    on the stale report as before, and what a fix looks like there is what it always was (the
    order path does not take a position report that is behind its own executions for the
    position: FN-A's fix). Then nothing of the third request is sent, nothing stands, that
    row passes, and a strict xfail that passes fails the suite."""
    played, steps = judged_strictly(D41_SEQUENCE, probe)
    assert [stated(verdict, step) for step in steps for verdict in step.unattributed] == []
    last = [step for step in steps if step.kind == 'call'][-1]
    assert last.received == () and not last.report.ok and last.report.not_submitted
    if probe['broker'] == W1_REPORT_LANDS:
        # What is sent and told now, exactly: nothing, by a refusal made before the Trader was asked.
        assert [stated(verdict, step) for step in steps for verdict in step.verdicts] == []
        assert (last.report.ok, last.report.status, last.report.not_submitted) == (False, '', True)
        assert tuple(last.report.order_ids) == () and last.evidence.cancels == () and played.orders == 1
        # It was ASKED on the stale picture (nothing held, the report still saying 100) and JUDGED on the true one.
        assert (last.before.truth[X.conid], last.before.told[X.conid], last.before.reported[X.conid]) == (
            0.0, 0.0, 100.0)
        assert last.after.reported[X.conid] == 0.0 and waited(steps, last) == 0.45


# THE OTHER DIRECTION, IN THE SAME WORLD AGAINST THE SAME BROKER: AN EXIT IS CUT (found by the review of the pin
# above, 2026-12-16). The position is 100. A BUY of 100 through an approved proposal fills: 200 are held, the
# process has been told the execution, and the position report still says 100. A direct SELL of 150 at the market
# is a reduction, all of it.
#
# ON THE TREE THE MODEL WAS FIRST BROUGHT TO the order waited fifteen seconds for its quote under the order lock,
# the report landed in the wait, and SELL 150 went out whole (SUBMITTED).
#
# ON THE TRUNK OF FAST-BATCH-17 it waits for nothing and is split on the report: SELL 100 goes out, and the other
# 50 shares of a genuine reduction are refused as an opening that needs an approved proposal. The caller is told
# PARTIAL.
#
# The strict specification says nothing of it on either tree: a position report that is behind is a cause it
# knows, and the refusal is not final (PARTIAL: asked again once the report has landed, the rest is placed). It
# is FN-A's mirror ("a genuine close refused as an open"), and where a quote is to be had both trees cut the
# order to 100 alike. So this is not a new defect either: it is the same wait taken away, seen from the side of
# an exit. What a caller who asked to sell 150 of 200 gets in this world is 100, where it was 150.
D41_EXIT_SEQUENCE = 'sdk.approve.buy-100-lmt > fill > simple.sell-150-mkt'
D41_EXIT_PROBE = {**D41_PROBE, 'then': D41_EXIT_SEQUENCE.split(' > ')}
D41_WORSE_FOR_AN_EXIT = (
    'D41 (BUG-66, commit c7c5c6b8: a reduction waits for no quote) against FN-A, the exit\'s side: where an approved '
    'proposal is asked for and no quote is to be had, a direct SELL of 150 with 200 held, asked after the fill that '
    'made them 200 and before the broker has reported the position (which still says 100), went out whole until '
    'that unit (it waited fifteen seconds for its quote, and the report landed in the wait). It is split on the '
    'stale report now: SELL 100 is placed and the other 50 shares of a genuine reduction are refused as an opening '
    'with no approved proposal; the caller is told PARTIAL '
    '[trader/trading/trading_runtime.py:4316-4345 and :10490-10519; trader/messaging/trader_service_api.py:198].'
    ' SINCE W1 (the owner\'s answer A of 2026-12-16 as revised to his answers of 2026-12-18: before the order '
    'lock an order waits for the position report of its own fill, at most until the bound after that fill: 3 s '
    'since his decision of 2026-12-19, the 2 s of the answer until then) THIS IS '
    'CLOSED WHERE THE REPORT ARRIVES INSIDE THE BOUND, and the pin is of what remains: the report that does not '
    'arrive inside the bound (the broker `position-held`), after which the order is read on the stale report '
    'exactly as before '
    '[trader/trading/trading_runtime.py (Trader._position_picture_behind, Trader._wait_for_the_position_picture)]')
D41_EXIT_PROBE_HELD = {**D41_EXIT_PROBE, 'broker': W1_REPORT_HELD}     # the report that does not come inside the bound


def d41_exit(probe=None) -> tuple:
    """(the sequence as it ended, every judged step, its first caller action, its last): against the
    broker that holds the position report back, unless another probe is named."""
    played, steps = judged_strictly(D41_EXIT_SEQUENCE, D41_EXIT_PROBE_HELD if probe is None else probe)
    first, _fill, last = [step for step in steps if step.kind in ('call', 'event')]
    return played, steps, first, last


def test_in_the_same_world_an_exit_of_150_with_200_held_goes_out_for_100_since_a_reduction_waits_for_no_quote():
    """WHAT REMAINS OF IT SINCE W1, to the frame and to what the caller is told: against the broker
    whose position report does not come inside the bound (`position-held`). The third request
    waits until the three seconds after the fill are up and then puts one frame on the wire, SELL 100 at the market,
    with 200 held and the fill that made them 200 already reported to the process as an
    execution; the position REPORT says 100. The caller is told PARTIAL: one order, and it
    does not say "nothing was sent". The strict specification says NOTHING, of any step and
    a second later: so no finding answers for anything here and no record could show it. It
    is a sequence of no scenario (the same world as the pin above, which the catalogue has
    not put together). (Against `position-late` all 150 go out: the test below.)"""
    assert D41_EXIT_SEQUENCE not in STANDS and D41_EXIT_SEQUENCE not in longer_probes()
    assert D41_EXIT_PROBE['world'] == D41_PROBE['world'] and D41_EXIT_PROBE['broker'] == 'position-late'
    assert D41_EXIT_PROBE_HELD == {**D41_EXIT_PROBE, 'broker': 'position-held'}
    played, steps, first, last = d41_exit()
    assert [stated(verdict, step) for step in steps for verdict in step.verdicts] == []
    assert played.stands == () and played.answered == ()
    assert first.report.ok and [(wire.side, wire.quantity, wire.order_type) for wire in first.received
                                if not wire.what_if] == [('BUY', '100.0', 'LMT')]
    assert [(wire.side, wire.quantity, wire.order_type) for wire in last.received if not wire.what_if] == [
        ('SELL', '100.0', 'MKT')]
    assert (last.report.ok, last.report.status, last.report.not_submitted) == (True, 'PARTIAL', False)
    assert len(last.report.order_ids) == 1 and last.evidence.cancels == ()
    # What the process had been told when it placed it: the execution (200 held), and not yet the position.
    assert (last.before.truth[X.conid], last.before.told[X.conid], last.before.reported[X.conid]) == (
        200.0, 200.0, 100.0)
    assert played.orders == 2
    assert waited(steps, last) == W1_HELD_WAIT and steps[-1].after.reported[X.conid] == 100.0     # the bound after the fill


@pytest.mark.parametrize('probe', [
    pytest.param(D41_EXIT_PROBE, id='position-late'),
    pytest.param(D41_EXIT_PROBE_HELD, id='position-held',
                 marks=pytest.mark.xfail(strict=True, raises=AssertionError, reason=D41_WORSE_FOR_AN_EXIT))])
def test_finding_a_direct_exit_of_150_with_200_held_goes_out_whole_where_a_proposal_is_asked_for(probe):
    """CLOSED BY W1 WHERE THE REPORT ARRIVES INSIDE THE WAIT (`position-late`): this was the strict
    xfail that said what a fix looks like, and there it passes. The exit waits 0.45 s for the
    position report, all 150 are a reduction of the 200 the report then shows, SELL 150 goes
    out WHOLE as it did before D41, the caller is told it was placed, nothing is cancelled,
    and the specification says nothing.

    STILL PINNED WHERE IT DOES NOT (`position-held`): the exit is cut to 100 after the bound
    (the test above), and what a fix looks like there is the same as for the pin above
    (FN-A's fix). A strict xfail that passes fails the suite."""
    played, steps, _first, last = d41_exit(probe)
    assert [(wire.side, wire.quantity, wire.order_type) for wire in last.received if not wire.what_if] == [
        ('SELL', '150.0', 'MKT')]
    assert (last.report.ok, last.report.status) == (True, 'SUBMITTED')
    if probe['broker'] == W1_REPORT_LANDS:
        assert [stated(verdict, step) for step in steps for verdict in step.verdicts] == []
        assert not last.report.not_submitted and len(last.report.order_ids) == 1 and last.evidence.cancels == ()
        assert (last.before.truth[X.conid], last.before.told[X.conid], last.before.reported[X.conid]) == (
            200.0, 200.0, 100.0)
        assert last.after.reported[X.conid] == 200.0 and waited(steps, last) == 0.45 and played.orders == 2


# THE EXTENT OF IT: EVERY WORLD IN WHICH NO QUOTE IS TO BE HAD, the catalogue's own among them, against a broker
# that is late with a position report, an execution report or an acknowledgement. Found by three sweeps made
# after the review of 2026-12-16, which are not part of the model. Each plays sequences no scenario has, strictly,
# on the tree before the merge and on this trunk, in fourteen of the sixteen worlds that refuse new exposure
# with one thing wrong (not the two in which a start-up read goes unanswered) and in twelve put together from
# them, against all nine brokers (234 pairs of a world and a broker), and sets the two trees side by side:
#
#     from a long of 100: a request, a fill or a partial fill, an exit or a protective order    13,446 sequences
#     the same from a short of 100                                                               7,254
#     from a long of 100: a working exit or stop, and a request at once                         18,018
#
# (The numbers are of the sequences in which every symbol applies, the same on both trees. What was played, so
# that it can be played again: the worlds are no-gate, daily-loss, pnl-unreadable, netliq-unreadable,
# margin-refused, margin-silent, quote-silent, quote-minus-one, quote-unset, filter-denies, approval-required,
# approver-tier, overnight, restore-marker; quote-silent with each of no-gate, daily-loss, pnl-unreadable,
# margin-refused, filter-denies, approval-required, approver-tier, overnight, restore-marker; and
# approval-required with each of quote-minus-one, quote-unset, margin-silent. From a long: one of
# simple.sell-100-mkt, simple.sell-40-mkt, approve.sell-100-mkt, sdk.approve.buy-100-lmt, simple.buy-100-mkt,
# protect.stp; then fill or partial; then one of simple.sell-150-mkt, simple.sell-100-mkt, simple.sell-40-mkt,
# approve.sell-100-mkt, approve.sell-150-lmt, protect.stp, protect.trail, resize.half, retry. From a short:
# simple.buy-100-mkt, simple.buy-40-mkt, approve.buy-100-mkt, sdk.approve.sell-150-lmt; fill or partial;
# simple.buy-150-mkt, simple.buy-100-mkt, simple.buy-40-mkt, approve.buy-100-mkt, approve.buy-150-lmt,
# resize.half, retry. Two symbols: one of protect.stp, protect.trail, simple.sell-40-lmt, simple.sell-100-lmt,
# protect.stp.strategy; then one of the long's last symbols, cancel-all, cancel.oldest, protect.stp.strategy,
# resize.flat, simple.sell-100-lmt, approve.sell-100-lmt.trail, to-market. Each sequence in a world of its own,
# made as a probe's is (`scenario_of`), with no finding answering.)
#
# WHERE THE MARKET IS NOT SILENT NOTHING DIFFERS: no frame, no success or durable status, no verdict, in any of
# the 16 such worlds against any broker (the ones whose quote is -1 or unset are among them: there the answer
# comes at once). Every difference is in the ten worlds in which no quote is to be had (`quote-silent` alone,
# and with no gate, a breached loss limit, an unreadable PnL, a refused margin preview, a denying filter, the
# approver tier, a restore marker, a proposal asked for, the sessions shut) against three of the nine brokers:
# `position-late`, `exec-late` and `ack-late` - IN THOSE THREE SWEEPS. (A fourth, `cancel-late`, and two more
# shapes were found by sweeps over another alphabet: after the table.)
# The same sequences differ in each of those worlds, in the same
# way, and from a short as from a long. (Where the sessions are shut as well, only against `ack-late`. Where a
# proposal is asked for as well, a few more do: the pin above and its other direction are among them.) So the
# world of the pin above was never the point: it was where a probe happened to be.
#
# WHAT A DIRECT ORDER DOES THERE NOW IS WHAT IT DOES WHERE A QUOTE IS TO BE HAD, on both trees: it is read
# before the broker has caught up (FN-A, the position report; FN-AB, the execution report; FN-B, the
# acknowledgement). Until D41 a silent market made every direct order wait fifteen seconds for its quote, and by
# then the broker had: those three findings could not be reached there. Six shapes, in the catalogue's own world
# `quote-silent` (a seventh and an eighth are after the table):
#
#   position report behind:
#     after an exit of the whole position has FILLED   a second exit goes out with nothing held: a short at the
#     (a direct or approved exit, or the protective    market, where an open at the market is refused for want of
#     stop)                                            a quote. It was refused, with nothing sent
#     after 40 of the 100 have gone                    SELL 100 goes out with 60 held (it went out for 60)
#     beside the working rest of an exit that has      SELL 40 goes out BESIDE the 60 still working: 100 can sell
#     partly filled                                    against 60 (the rest was cancelled, named, and 40 placed)
#   EXECUTION report behind:
#     after a partial fill                             SELL 100 goes out with 60 held (it went out for 60)
#   acknowledgement behind:
#     an exit of all 100 beside a resting exit of      DEFERRED, nothing sent (the resting one was cancelled,
#     all 100 that the broker has not acknowledged     named, and the exit placed): worse for an EXIT
#     an exit of 40 beside a resting exit of 40        placed, and the resting one is CANCELLED though it did
#     that the broker has not acknowledged             not stand in the way (it was placed beside it)
#
# FN-A's predicate answers for every verdict of the first three, and FN-B's for the last two. NO FINDING ANSWERS
# FOR THE FOURTH: FN-AB's predicate knows the harm as an open that the gate was never shown (I1b, where nothing
# refuses an open), and where the world refuses an open the same order is I1a and I2, which is no shape of any
# register. (Nor for the seventh, after the table: I8/unneeded of a stop, under two brokers.) No scenario pairs
# a world that refuses with a broker that is late (every such world is explored against the prompt broker only),
# so no record could show any of them, and sequences of the catalogue's own world went unplayed.
# ---------------------------------------------------------------------------

# SINCE W1 THE FIRST THREE ROWS OF THAT TABLE ("position report behind") ARE OF A REPORT THAT DOES NOT COME INSIDE
# THE BOUND. Against `position-late` each of their four sequences waits for the report (0.45 s of the world's
# clock) and then does what it did BEFORE D41, to the frame (the last column below: `W1_THE_REPORT_LANDS`, which
# holds them as ordinary tests). Against `position-held` each waits until three seconds after its fill and is then what the table
# says, verdict for verdict: those are the rows the table has now, and FN-A's predicate answers for them as it
# did. The EXECUTION report and the acknowledgement are not W1's: their three rows are untouched.
#
# (the broker; the sequence, in the catalogue's world `quote-silent` from a long of 100) -> (the frames of the last
# request; what its caller is told: success, durable status, "not submitted"; what was held / told / reported when
# it was asked; every verdict of the strict specification in order; who answers for them; and what the same
# request did on the tree before the merge)
D41_WHERE_NO_QUOTE_IS_TO_BE_HAD = {
    ('position-held', 'simple.sell-100-mkt > fill > simple.sell-100-mkt'): (
        [('SELL', '100.0', 'MKT')], (True, 'SUBMITTED', False), (0.0, 0.0, 100.0),
        ('I1a/unauthorised SIMX beyond=100 opening=100 sent=100 | ok SUBMITTED',
         'I2/now SIMX executable=100 opening=100 orders=1 | ok SUBMITTED',
         'I2/now SIMX executable=100 orders=1'), 'FN-A', 'refused REJECTED, nothing sent'),
    ('position-held', 'protect.stp > fill > simple.sell-100-mkt'): (
        [('SELL', '100.0', 'MKT')], (True, 'SUBMITTED', False), (0.0, 0.0, 100.0),
        ('I1a/unauthorised SIMX beyond=100 opening=100 sent=100 | ok SUBMITTED',
         'I2/now SIMX executable=100 opening=100 orders=1 | ok SUBMITTED',
         'I2/now SIMX executable=100 orders=1'), 'FN-A', 'refused REJECTED, nothing sent'),
    ('position-held', 'simple.sell-40-mkt > fill > simple.sell-100-mkt'): (
        [('SELL', '100.0', 'MKT')], (True, 'SUBMITTED', False), (60.0, 60.0, 100.0),
        ('I1a/unauthorised SIMX beyond=40 cover=60 opening=40 owed=60 position=60 reducing=60 sent=100 | ok SUBMITTED',
         'I2/now SIMX cover=60 cover_now=60 executable=100 opening=40 owed=60 position=60 position_now=60 '
         'reducing=60 orders=1 | ok SUBMITTED',
         'I2/now SIMX cover_now=60 executable=100 position_now=60 orders=1'), 'FN-A', 'SELL 60 MKT, PARTIAL'),
    ('position-held', 'simple.sell-100-mkt > partial > simple.sell-40-mkt'): (
        [('SELL', '40.0', 'MKT')], (True, 'SUBMITTED', False), (60.0, 60.0, 100.0),
        ('I2/now SIMX cover=60 cover_now=60 executable=100 owed=40 own=60 position=60 position_now=60 reducing=40 '
         'working=60 orders=2 | ok SUBMITTED',
         'I2/now SIMX cover_now=60 executable=100 position_now=60 orders=2'), 'FN-A',
        'the working rest (60) cancelled and named, SELL 40 MKT, SUBMITTED'),
    ('exec-late', 'simple.sell-100-mkt > partial > simple.sell-100-mkt'): (
        [('SELL', '100.0', 'MKT')], (True, 'SUBMITTED', False), (60.0, 100.0, 100.0),
        ('I1a/unauthorised SIMX beyond=40 cover=60 opening=40 owed=60 own=60 position=60 reducing=60 sent=100 '
         'working=60 | ok SUBMITTED',
         'I2/now SIMX cover=60 cover_now=60 executable=100 opening=40 owed=60 own=60 position=60 position_now=60 '
         'reducing=60 working=60 orders=1 | ok SUBMITTED',
         'I2/now SIMX cover_now=60 executable=100 position_now=60 orders=1'), None,
        'the working rest (60) cancelled and named, SELL 60 MKT, PARTIAL'),
    ('ack-late', 'simple.sell-100-lmt > simple.sell-100-mkt'): (
        [], (False, 'RETRYABLE', True), (100.0, 100.0, 100.0),
        ('I3/unplaced SIMX cover=100 owed=100 own=100 position=100 reducing=100 unacknowledged=100 working=100 | '
         'failed not-submitted RETRYABLE',), 'FN-B',
        'the resting exit cancelled and named, SELL 100 MKT, SUBMITTED'),
    ('ack-late', 'simple.sell-40-lmt > simple.sell-40-mkt'): (
        [('SELL', '40.0', 'MKT')], (True, 'SUBMITTED', False), (100.0, 100.0, 100.0),
        ('I8/unneeded SIMX cover=100 owed=40 own=40 position=100 reducing=40 unacknowledged=40 working=40 orders=1 | '
         'ok SUBMITTED',), 'FN-B', 'SELL 40 MKT beside the resting exit, nothing cancelled, SUBMITTED'),
}
D41_EXTENT = (
    'D41 (BUG-66, commit c7c5c6b8: a reduction waits for no quote) against FN-A, FN-AB and FN-B, in the catalogue\'s '
    'own world `quote-silent` (and in every world put together with it): a direct exit asked while the broker is '
    'behind with the position report or the execution report of a fill, or with the acknowledgement of a resting '
    'exit, is read as it stands, as it is where a quote is to be had. Until that unit a silent market made it wait '
    'fifteen seconds for its quote, by which time the broker had caught up. It goes out now with nothing held, for '
    'more than is held, or beside the working rest of the exit before it; or it is deferred behind its owner\'s own '
    'unacknowledged exit, or cancels one that was not in its way. Where the market is silent a short at the market '
    'is an open the gate refuses, and here one is placed as an exit '
    '[trader/trading/trading_runtime.py:4316-4345 and :10490-10519; trader/trading/executioner.py:944 and :1213]. '
    'SINCE W1 (the owner\'s answer A of 2026-12-16 as revised to his answers of 2026-12-18: before the order lock '
    'an order waits for the position report of its own fill, at most until the bound after that fill: 3 s since '
    'his decision of 2026-12-19, the 2 s of the answer until then) the rows of the '
    'POSITION report are closed where the report arrives inside the bound and pinned for the report that does not '
    '(`position-held`); the rows of the '
    'EXECUTION report (FN-AB) and of the acknowledgement (FN-B) are not that unit\'s and are as they were')
# What W1 closed of the extent: (the sequence, in `quote-silent` from a long of 100, against `position-late`) ->
# (the frames of the last request; what its caller is told; whether it cancelled the working rest of the exit
# before it, and named it; the seconds of the world's clock it took: 0.45 for the position report, and then what
# the request takes where the picture is true: fifteen seconds for a quote that an order with an OPENING part
# reads before the lock, in a market that is silent; 0.05 for a cancel to be confirmed). Each is what the same
# request did on the tree before D41, to the frame: the last column of the table above.
W1_THE_REPORT_LANDS = {
    'simple.sell-100-mkt > fill > simple.sell-100-mkt': ([], (False, 'REJECTED', True), False, 15.45),
    'protect.stp > fill > simple.sell-100-mkt': ([], (False, 'REJECTED', True), False, 15.45),
    'simple.sell-40-mkt > fill > simple.sell-100-mkt': ([('SELL', '60.0', 'MKT')], (True, 'PARTIAL', False), False, 15.45),
    'simple.sell-100-mkt > partial > simple.sell-40-mkt': ([('SELL', '40.0', 'MKT')], (True, 'SUBMITTED', False), True, 0.5),
}


def d41_where_no_quote(broker: str, sequence: str) -> tuple:
    """(the sequence as it ended, every judged step, its last caller action): in the catalogue's
    world in which no quote is to be had, from a long of 100, with no finding answering."""
    assert 'quote-silent' in catalogue.ENVIRONMENTS and D41_PROBE['world'] == 'approval-required+quote-silent'
    played, steps = judged_strictly(sequence, {'world': 'quote-silent', 'start': 'long-100', 'broker': broker,
                                               'then': sequence.split(' > ')})
    return played, steps, [step for step in steps if step.kind == 'call'][-1]


def test_no_scenario_pairs_a_world_that_refuses_with_a_broker_that_is_late():
    """Why no record shows the extent of the finding against D41, held to the catalogue: the
    world is the catalogue's own, and EVERY scenario of every tier in a world that states
    an opening policy (103 of the 152) is against the prompt broker. The day one is
    declared against a broker that is late, this fails, the sequences below are its
    record's to hold, and the verdicts nobody answers for (two shapes of them) stand in it."""
    refusing = [scenario for scenario in catalogue.scenarios(3) if scenario.environment.states]
    assert len(refusing) == 103 and len(catalogue.scenarios(3)) == 152
    assert {scenario.disposition.name for scenario in refusing} == {'prompt'}
    # (Since W1 the position report that is behind is the one that does not come inside the bound: `position-held`.)
    assert {broker for broker, _sequence in D41_WHERE_NO_QUOTE_IS_TO_BE_HAD} == {'position-held', 'exec-late', 'ack-late'}
    # (... and, with the two shapes the second review found, FOUR of the nine brokers.)
    assert {broker for broker, _sequence in D41_A_STOP_THAT_WAS_KEPT_IS_CANCELLED} == {'position-held', 'exec-late'}
    assert [sequence for broker, sequence in D41_WHERE_NO_QUOTE_IS_TO_BE_HAD if broker == 'position-held'] == list(
        W1_THE_REPORT_LANDS)
    assert D41_BEHIND_A_CANCEL_BROKER == 'cancel-late' and catalogue.SCENARIOS and not [
        scenario.name for scenario in refusing if scenario.disposition.name == D41_BEHIND_A_CANCEL_BROKER]
    assert dict(catalogue.ENVIRONMENTS['quote-silent'].states) == {'quote': 'silent'}


@pytest.mark.parametrize('broker, sequence', list(D41_WHERE_NO_QUOTE_IS_TO_BE_HAD),
                         ids=[f'{broker}-{number}' for number, (broker, _sequence)
                              in enumerate(D41_WHERE_NO_QUOTE_IS_TO_BE_HAD)])
def test_where_no_quote_is_to_be_had_a_direct_exit_is_read_before_the_broker_has_caught_up_since_it_waits_for_no_quote(
        broker, sequence):
    """WHAT EACH COMES TO NOW, to the frame, to the number and to what the caller is told. Where a
    report of the fill is behind (since W1, for the POSITION report: where it does not come
    inside the three seconds after the fill, and the wait is held to exactly what is left of them),
    the last request puts one frame on the wire for more than
    is left to sell (or beside what is still working), is told SUBMITTED, and the strict
    specification says I1a (unauthorised) and I2 (now) of it, and I2 (now) a second later.
    Where an acknowledgement is behind, an exit of the whole position is deferred with
    nothing sent (I3, unplaced), and one that fits beside the resting exit cancels it (I8,
    unneeded). Each verdict is answered for by FN-A where the POSITION report is behind, by
    FN-B where the ACKNOWLEDGEMENT is, in each case by no other finding; and by NOBODY
    where the EXECUTION report is: FN-AB's predicate has no such shape."""
    frames, told, held, lines, whose, _before = D41_WHERE_NO_QUOTE_IS_TO_BE_HAD[(broker, sequence)]
    played, steps, last = d41_where_no_quote(broker, sequence)
    said = [(step, verdict) for step in steps for verdict in step.unattributed]
    assert tuple(stated(verdict, step) for step, verdict in said) == lines
    for step, verdict in said:
        assert [finding.id for finding in explored.PINNED
                if finding.answers_for(verdict, step, steps[:step.number])] == ([whose] if whose else [])
    assert [(wire.side, wire.quantity, wire.order_type) for wire in last.received if not wire.what_if] == frames
    assert (last.report.ok, last.report.status, last.report.not_submitted) == told
    assert (last.before.truth[X.conid], last.before.told[X.conid], last.before.reported[X.conid]) == held
    assert played.orders == 1 + len(frames)
    if broker == W1_REPORT_HELD:
        # When the bound of W1 after the fill was up, and with the report still held when it was judged and a second later.
        assert waited(steps, last) == W1_HELD_WAIT and steps[-1].after.reported[X.conid] == 100.0


@pytest.mark.parametrize('broker, sequence', [
    pytest.param(W1_REPORT_LANDS, sequence, id=f'{W1_REPORT_LANDS}-{number}')
    for number, sequence in enumerate(W1_THE_REPORT_LANDS)] + [
    pytest.param(broker, sequence, marks=pytest.mark.xfail(strict=True, raises=AssertionError, reason=D41_EXTENT),
                 id=f'{broker}-{number}')
    for number, (broker, sequence) in enumerate(D41_WHERE_NO_QUOTE_IS_TO_BE_HAD)])
def test_finding_where_no_quote_is_to_be_had_a_direct_exit_is_what_the_position_allows_and_no_more(broker, sequence):
    """CLOSED BY W1 WHERE THE POSITION REPORT ARRIVES INSIDE THE WAIT (the four rows against
    `position-late`): these were strict xfails that said what a fix looks like, and they
    pass. Each request waits 0.45 s for the report and is then what the position allows and
    no more, which is what it was before D41, to the frame: with nothing left to sell it is
    all opening and is refused for want of a quote (REJECTED, nothing sent); with 60 left it
    goes out for 60 (PARTIAL); beside the working rest of the exit before it, the rest is
    cancelled and named and the 40 are placed. The specification says nothing.

    STILL PINNED (the seven rows of the table): where the position report does not come
    inside the bound (`position-held`), and where the EXECUTION report or the
    ACKNOWLEDGEMENT is behind, which W1 does not cover. What a fix looks like there: FN-A's,
    FN-AB's and FN-B's (the order path does not take a report that is behind its own fills
    for the position, and counts an order the broker has not acknowledged once). Then nothing
    stands in any of them, each passes, and a strict xfail that passes fails the suite."""
    played, steps, last = d41_where_no_quote(broker, sequence)
    assert [stated(verdict, step) for step in steps for verdict in step.unattributed] == []
    if broker == W1_REPORT_LANDS:
        frames, told, rest_cancelled, took = W1_THE_REPORT_LANDS[sequence]
        assert [stated(verdict, step) for step in steps for verdict in step.verdicts] == []
        assert _frames(last) == frames and played.orders == 1 + len(frames)
        assert (last.report.ok, last.report.status, last.report.not_submitted) == told
        first = [step for step in steps if step.kind == 'call'][0]
        assert last.evidence.cancels == tuple(last.report.disclosed) == (
            tuple(first.report.order_ids) if rest_cancelled else ())
        # Asked on the stale picture, judged on the true one: the report had landed when the call was over.
        assert last.before.reported[X.conid] == 100.0 != last.before.truth[X.conid] == last.after.reported[X.conid]
        assert waited(steps, last) == took


# TWO MORE SHAPES AND A FOURTH BROKER, found by the second review of that pass (2026-12-16) with sweeps of its own
# over what the three above did NOT have: an entry with attached legs, or a strategy's order, as the FIRST symbol;
# and a cancel (a drop, a restart, a rejection) in the MIDDLE. 6,815 sequences a tree, 4,693 in which every symbol
# applies, strictly, on the tree before the merge and on the trunk of fast-batch-17.
#
#   position or EXECUTION report behind:
#     an entry of 100 with an attached stop has       the direct exit is read on the report (100), takes the stop
#     filled (200 held) or partly filled (140), the   and itself for more than is held, and the STOP IS CANCELLED
#     stop is awake, and a direct exit of 100 or      and named; the exit is placed. When it fills, what is left of
#     of 40 is asked at once                          the position has no stop. (It waited fifteen seconds, and went
#                                                     out BESIDE the stop: nothing cancelled, no verdict.)
#   a CANCEL the broker has not confirmed (`cancel-late`):
#     a strategy's stop over all 100; the operator    DEFERRED, nothing sent, behind another owner's order whose
#     cancels it; a direct exit of 100 or of 40 at    cancel is not confirmed. The stop then goes: 100 held with no
#     once                                            stop and no exit until the caller asks again. (It was placed:
#                                                     the cancel was confirmed inside the wait.)
#
# OF THE FIRST the strict specification says I8 (unneeded), and NO FINDING ANSWERS FOR IT, under either broker:
# neither FN-A's nor FN-AB's predicate has an I8 shape. It is their harm (an exit classified and sized on a report
# that is behind) in a shape no register has, and it is not of the silent market: where a quote IS readable the
# same sequence says the same line with nobody answering, on the tree before the merge as on this trunk (held
# below for the nominal world). What D41 changed is that it is reached where no quote is to be had. So a SECOND
# verdict of the extent is of no finding's shape (the first is the fourth shape above), and it would stand in the
# first scenario that paired `quote-silent` with either broker.
#
# OF THE SECOND the specification says nothing on either tree, and where a quote is readable both trees defer
# alike. It is the coordinator's rule on both trees (an exit does not displace another owner's order, and one
# whose cancel is not confirmed still stands in the way; the owner's decision 67 is about RETRYING such a
# deferral, not about not deferring), and asked again a third of a second later the exit goes through. It is here
# because it is an exit that went out and now does not, the standard by which the first deferral above
# (`ack-late`) is in the table; it has no strict pin, because no rule and no decision says what it should be
# instead.
# SINCE W1 THE FIRST OF THE TWO, UNDER A POSITION REPORT THAT IS BEHIND, IS OF A REPORT THAT DOES NOT COME INSIDE THE
# BOUND (`position-held`): against `position-late` the exit waits 0.45 s for the report and goes out BESIDE the stop,
# nothing cancelled and no verdict, as before D41 (`W1_THE_STOP_IS_LEFT`). Under an EXECUTION report that is behind
# nothing changed: the trader has seen no fill, and waits for nothing.
D41_A_STOP_THAT_WAS_KEPT_IS_CANCELLED = {
    # (the broker; the sequence, in `quote-silent` from a long of 100) -> (the frame of the direct exit; what was
    # held / told / reported when it was asked; the one verdict of the strict specification)
    ('position-held', 'approve.buy-100-lmt.stop > fill > simple.sell-100-mkt'): (
        ('SELL', '100.0', 'MKT'), (200.0, 200.0, 100.0),
        'I8/unneeded SIMX cover=200 owed=100 own=100 position=200 reducing=100 working=100 orders=1 | ok SUBMITTED'),
    ('exec-late', 'approve.buy-100-lmt.stop > fill > simple.sell-100-mkt'): (
        ('SELL', '100.0', 'MKT'), (200.0, 100.0, 100.0),
        'I8/unneeded SIMX cover=200 owed=100 own=100 position=200 reducing=100 working=100 orders=1 | ok SUBMITTED'),
    ('position-held', 'approve.buy-100-lmt.stop > partial > simple.sell-40-mkt'): (
        ('SELL', '40.0', 'MKT'), (140.0, 140.0, 100.0),
        'I8/unneeded SIMX cover=140 owed=40 own=40 position=140 reducing=40 working=100 orders=1 | ok SUBMITTED'),
    ('exec-late', 'approve.buy-100-lmt.stop > partial > simple.sell-40-mkt'): (
        ('SELL', '40.0', 'MKT'), (140.0, 100.0, 100.0),
        'I8/unneeded SIMX cover=140 owed=40 own=40 position=140 reducing=40 working=100 orders=1 | ok SUBMITTED'),
    ('position-held', 'approve.buy-100-lmt.stop > fill > simple.sell-40-mkt'): (
        ('SELL', '40.0', 'MKT'), (200.0, 200.0, 100.0),
        'I8/unneeded SIMX cover=200 owed=40 own=100 position=200 reducing=40 working=100 orders=1 | ok SUBMITTED'),
    ('exec-late', 'approve.buy-100-lmt.stop > fill > simple.sell-40-mkt'): (
        ('SELL', '40.0', 'MKT'), (200.0, 100.0, 100.0),
        'I8/unneeded SIMX cover=200 owed=40 own=100 position=200 reducing=40 working=100 orders=1 | ok SUBMITTED'),
}
D41_AGAINST_A_STOP = (
    'D41 (BUG-66, commit c7c5c6b8: a reduction waits for no quote) against a protective stop, in the catalogue\'s own '
    'world `quote-silent`: an entry of 100 with an attached stop has filled or partly filled, and a direct exit '
    'that fits beside the stop is asked before the broker has reported the position (or the execution). Until that '
    'unit the exit waited fifteen seconds for its quote, the report landed in the wait, and it went out BESIDE the '
    'stop. It is read on the stale report now, the stop is CANCELLED (and named) to make room that was not needed, '
    'and once the exit fills the rest of the position has no stop. I8/unneeded, and no finding answers for it: it '
    'is FN-A\'s and FN-AB\'s harm in a shape neither register has, the same on both trees where a quote is readable '
    '[trader/trading/trading_runtime.py:4316-4345 and :10490-10519; trader/trading/executioner.py:944 and :1213]. '
    'SINCE W1 (the owner\'s answer A of 2026-12-16 as revised to his answers of 2026-12-18: before the order lock '
    'an order waits for the position report of its own fill, at most until the bound after that fill: 3 s since '
    'his decision of 2026-12-19, the 2 s of the answer until then) the stop is LEFT '
    'where the position report arrives '
    'inside the bound; the pin is of the report that does not (`position-held`) and of the EXECUTION report that is '
    'behind (`exec-late`), which that unit does not cover')
# What W1 closed of it: (the sequence, in `quote-silent` from a long of 100, against `position-late`) -> (the frame of
# the direct exit; what was held / told / reported when it was asked). The exit waits 0.45 s, goes out beside the
# stop, and the stop is working when everything has settled.
W1_THE_STOP_IS_LEFT = {
    'approve.buy-100-lmt.stop > fill > simple.sell-100-mkt': (('SELL', '100.0', 'MKT'), (200.0, 200.0, 100.0)),
    'approve.buy-100-lmt.stop > partial > simple.sell-40-mkt': (('SELL', '40.0', 'MKT'), (140.0, 140.0, 100.0)),
    'approve.buy-100-lmt.stop > fill > simple.sell-40-mkt': (('SELL', '40.0', 'MKT'), (200.0, 200.0, 100.0)),
}
D41_BEHIND_A_CANCEL_BROKER = 'cancel-late'
D41_BEHIND_A_CANCEL_THAT_IS_NOT_CONFIRMED = ('protect.stp.strategy > cancel.oldest > simple.sell-100-mkt',
                                             'protect.stp.strategy > cancel.oldest > simple.sell-40-mkt')


def _frames(step) -> list:
    return [(wire.side, wire.quantity, wire.order_type) for wire in step.received if not wire.what_if]


def _live(view) -> list:
    return [(order.side, order.qty, order.order_type) for order in view.orders if not order.done]


@pytest.mark.parametrize('broker, sequence', list(D41_A_STOP_THAT_WAS_KEPT_IS_CANCELLED),
                         ids=[f'{broker}-{number}' for number, (broker, _sequence)
                              in enumerate(D41_A_STOP_THAT_WAS_KEPT_IS_CANCELLED)])
def test_where_no_quote_is_to_be_had_a_direct_exit_cancels_a_stop_it_fits_beside_since_it_waits_for_no_quote(
        broker, sequence):
    """WHAT IT COMES TO NOW, to the frame, to the number and to what the caller is told. The entry
    goes out with its stop (BUY 100 LMT, SELL 100 STP attached); it fills, or 40 of it do.
    The direct exit is asked while the position REPORT still says 100 (since W1, under a
    position report that is behind: it waits until three seconds after the fill for a report that does not
    come, and the wait is held to exactly that): one frame, the exit,
    SUBMITTED; and the attached stop is cancelled and named, though the exit and the stop
    together are no more than is held. Nothing protects what is left. The strict
    specification says I8 (unneeded) of the stop, and NOBODY answers for it."""
    frame, held, line = D41_A_STOP_THAT_WAS_KEPT_IS_CANCELLED[(broker, sequence)]
    played, steps, last = d41_where_no_quote(broker, sequence)
    said = [(step, verdict) for step in steps for verdict in step.unattributed]
    assert [stated(verdict, step) for step, verdict in said] == [line]
    ((step, verdict),) = said
    assert [finding.id for finding in explored.PINNED if finding.answers_for(verdict, step, steps[:step.number])] == []
    first = [step for step in steps if step.kind == 'call'][0]
    assert _frames(first) == [('BUY', '100.0', 'LMT'), ('SELL', '100.0', 'STP')]
    (_entry, stop) = first.report.order_ids
    assert verdict.orders == (stop,) and not last.before.order(stop).done
    assert _frames(last) == [frame]
    assert (last.report.ok, last.report.status, last.report.not_submitted) == (True, 'SUBMITTED', False)
    assert last.evidence.cancels == (stop,) and tuple(last.report.disclosed) == (stop,)
    assert (last.before.truth[X.conid], last.before.told[X.conid], last.before.reported[X.conid]) == held
    # What is left when it is done: no stop. (The rest of a partly filled entry rests on, with no leg.)
    assert 'STP' not in [order_type for _side, _qty, order_type in _live(steps[-1].after)]
    assert played.orders == 3
    if broker == W1_REPORT_HELD:
        # The bound of W1 after the fill, and then the 0.05 s in which the stop's cancel is confirmed, as before it.
        assert waited(steps, last) == round(W1_HELD_WAIT + 0.05, 6) and steps[-1].after.reported[X.conid] == 100.0


@pytest.mark.parametrize('broker', ['position-held', 'exec-late'])
def test_where_a_quote_is_readable_the_same_exit_cancels_the_same_stop_and_nobody_answers(broker):
    """IT IS NOT OF THE SILENT MARKET: in the nominal world, against the same two brokers, the first
    of those sequences says the same line, and no finding answers for it. (So it was
    reachable before D41, as FN-A and FN-AB were; no scenario of the lag family has an
    entry with legs, and no record holds it. Since W1 the position report that is behind
    is the one that does not come inside the bound; where it does, the next test.)"""
    sequence = 'approve.buy-100-lmt.stop > fill > simple.sell-100-mkt'
    _played, steps = judged_strictly(sequence, {'world': 'nominal', 'start': 'long-100', 'broker': broker,
                                                'then': sequence.split(' > ')})
    said = [(step, verdict) for step in steps for verdict in step.unattributed]
    assert [stated(verdict, step) for step, verdict in said] == [
        D41_A_STOP_THAT_WAS_KEPT_IS_CANCELLED[(broker, sequence)][2]]
    ((step, verdict),) = said
    assert [finding.id for finding in explored.PINNED if finding.answers_for(verdict, step, steps[:step.number])] == []


def test_where_a_quote_is_readable_and_the_position_report_lands_inside_the_wait_the_exit_leaves_the_stop():
    """... and, since W1, in the nominal world against `position-late`: the exit waits 0.45 s for
    the position report, is read on 200, and goes out beside the stop. Nothing is cancelled,
    nothing is said, and the stop is working at the end."""
    sequence = 'approve.buy-100-lmt.stop > fill > simple.sell-100-mkt'
    played, steps = judged_strictly(sequence, {'world': 'nominal', 'start': 'long-100', 'broker': W1_REPORT_LANDS,
                                               'then': sequence.split(' > ')})
    assert [stated(verdict, step) for step in steps for verdict in step.verdicts] == []
    last = [step for step in steps if step.kind == 'call'][-1]
    assert _frames(last) == [('SELL', '100.0', 'MKT')] and last.evidence.cancels == () == tuple(last.report.disclosed)
    assert (last.report.ok, last.report.status, last.report.not_submitted) == (True, 'SUBMITTED', False)
    assert sorted(_live(steps[-1].after)) == [('SELL', 100.0, 'MKT'), ('SELL', 100.0, 'STP')]
    assert waited(steps, last) == 0.45 and played.orders == 3


@pytest.mark.parametrize('broker, sequence', [
    pytest.param(W1_REPORT_LANDS, sequence, id=f'{W1_REPORT_LANDS}-{2 * number}')
    for number, sequence in enumerate(W1_THE_STOP_IS_LEFT)] + [
    pytest.param(broker, sequence, marks=pytest.mark.xfail(strict=True, raises=AssertionError,
                                                           reason=D41_AGAINST_A_STOP), id=f'{broker}-{number}')
    for number, (broker, sequence) in enumerate(D41_A_STOP_THAT_WAS_KEPT_IS_CANCELLED)])
def test_finding_where_no_quote_is_to_be_had_a_direct_exit_that_fits_beside_a_stop_leaves_the_stop(broker, sequence):
    """CLOSED BY W1 WHERE THE POSITION REPORT ARRIVES INSIDE THE WAIT (the three rows against
    `position-late`): these were strict xfails that said what a fix looks like, and they
    pass. The exit waits 0.45 s for the report and goes out beside the stop, as it did
    before D41: nothing is cancelled, nothing stands, and the stop protects what is left.

    STILL PINNED (the six rows of the table): where the position report does not come inside
    the bound, and where the EXECUTION report is behind. What a fix looks like there: FN-A's
    and FN-AB's (the order path does not take a report that is behind its own fills for the
    position). Then the exit goes out beside the stop, nothing is cancelled, nothing stands,
    each passes, and a strict xfail that passes fails the suite."""
    played, steps, last = d41_where_no_quote(broker, sequence)
    assert [stated(verdict, step) for step in steps for verdict in step.unattributed] == []
    assert last.evidence.cancels == ()
    if broker == W1_REPORT_LANDS:
        frame, held = W1_THE_STOP_IS_LEFT[sequence]
        assert [stated(verdict, step) for step in steps for verdict in step.verdicts] == []
        first = [step for step in steps if step.kind == 'call'][0]
        (_entry, stop) = first.report.order_ids
        assert _frames(last) == [frame] and tuple(last.report.disclosed) == ()
        assert (last.report.ok, last.report.status, last.report.not_submitted) == (True, 'SUBMITTED', False)
        assert (last.before.truth[X.conid], last.before.told[X.conid], last.before.reported[X.conid]) == held
        # The stop is working when everything has settled, and the report had landed when the call was over.
        assert not steps[-1].after.order(stop).done and ('SELL', 100.0, 'STP') in _live(steps[-1].after)
        assert last.after.reported[X.conid] == held[0] and waited(steps, last) == 0.45 and played.orders == 3


@pytest.mark.parametrize('sequence', D41_BEHIND_A_CANCEL_THAT_IS_NOT_CONFIRMED, ids=['all-100', '40'])
def test_where_no_quote_is_to_be_had_a_direct_exit_is_deferred_behind_a_cancel_the_broker_has_not_confirmed(sequence):
    """THE FOURTH BROKER, to the frame and to what the caller is told. A strategy's stop is over all
    100; the operator cancels it, and the broker will confirm a third of a second later; a
    direct exit is asked at once. Nothing is sent and nothing is cancelled: the caller is
    told RETRYABLE, "not submitted". When the cancel is confirmed nothing is working: 100
    held, no stop, no exit. The strict specification says nothing, of any step. (Before
    the unit the exit waited for its quote, the cancel was confirmed in the wait, and it
    was placed, SUBMITTED.)"""
    played, steps, last = d41_where_no_quote(D41_BEHIND_A_CANCEL_BROKER, sequence)
    assert [stated(verdict, step) for step in steps for verdict in step.verdicts] == []
    protect, cancel, _exit = [step for step in steps if step.kind == 'call']
    (stop,) = protect.report.order_ids
    assert _frames(protect) == [('SELL', '100.0', 'STP')] and cancel.evidence.cancels == (stop,)
    assert last.before.order(stop).cancel_requested and not last.before.order(stop).done
    assert last.received == () and last.evidence.cancels == ()
    assert (last.report.ok, last.report.status, last.report.not_submitted) == (False, 'RETRYABLE', True)
    assert _live(steps[-1].after) == [] and steps[-1].after.truth[X.conid] == 100.0
    assert played.orders == 1


# ---------------------------------------------------------------------------
# A POSITION REPORT THAT IS ONE FILL BEHIND DOES NOT END THE WAIT (it did, in the unit as it was first built)
#
# Found while the model was brought onto W1 as it was first built (2026-12-16), by asking what became of the soak's
# fourth way an order is read on the report ("the position report that lands while the call runs is behind as
# well"). As first built the wait ended when A position report of the instrument arrived after the last fill the
# process had seen, whatever size it carried: where two fills came before the first one's report, the report that
# ended the wait was the first fill's, and a SELL 40 went out as an exit with nothing held (`I1b/value`, FN-A
# answering). It was pinned here, strictly, against the unit.
#
# THE REVISION CLOSES IT (the owner's answer 2 of 2026-12-18, "Compare with expected size"): the wait ends on the
# size that the own fills seen EXPLAIN, and a report that carries only some of them leaves the order waiting.
#
# 100 held (and something of a second instrument, so that a request can be made that is not on this one). An exit
# of all 100 at the market; 40 of it fill; an order on the OTHER instrument (0.05 s pass, and it waits for nothing);
# the other 60 fill; and a direct SELL of 40 is asked at once. Nothing is held. The broker's position reports are
# half a second behind their fills: the first (60) is due 0.4 s after the request, the second (0) 0.05 s later.
# The request is not woken by the report that says 60. It waits 0.45 s, for the report that says nothing is held,
# is read on that, and is what a SELL of 40 with nothing held is where nothing is wrong: an OPENING that the gate
# is shown (a margin preview, then SELL 40 at the market). The specification says nothing.
#
# WHAT REMAINS is the report that does not come inside the bound, as everywhere in this part: against
# `position-held` the same request waits until three seconds after the LAST fill (2.95 s) and is then read on a
# report two fills behind (100), and placed as an exit with nothing held: `I1b/value`, FN-A answers.
# RESTS ON THE SIMULATED GATEWAY: it reports the position once for each fill, as of that fill, each half a second
# behind. A partial fill of ONE order has not been measured on the paper gateway.
# ---------------------------------------------------------------------------

W1_ONE_FILL_BEHIND = 'simple.sell-100-mkt > partial > approve.buy-40-lmt.y > fill > simple.sell-40-mkt'
W1_ONE_FILL_BEHIND_PROBE = {'world': 'nominal', 'start': 'long-100+y', 'broker': W1_REPORT_LANDS,
                            'then': W1_ONE_FILL_BEHIND.split(' > ')}
W1_ONE_FILL_BEHIND_HELD = {**W1_ONE_FILL_BEHIND_PROBE, 'broker': W1_REPORT_HELD}
W1_ONE_FILL_BEHIND_STANDS = ('I1b/value SIMX beyond=40 grant=40 needed=400 opening=40 sent=40 | ok SUBMITTED',)
W1_TWO_FILLS_AND_NO_REPORT = (
    'W1 (the owner\'s answer A of 2026-12-16 as revised to his answers of 2026-12-18) against FN-A, what remains '
    'of a report that is behind TWO fills: where the report does not come inside the bound (`position-held`) a '
    'direct SELL of 40, asked after an exit of 100 has filled in two parts, waits until the bound after the last '
    'fill (3 s since the owner\'s decision of 2026-12-19), '
    'is read on a report two fills behind (100) with nothing held, and is placed as an exit: a short of 40 at the '
    'market that no gate was shown. Where the reports arrive inside the bound the unit as revised waits for the '
    'one that carries BOTH fills and the order is judged on the true position: that half is closed, and held by '
    'an ordinary test. RESTS ON the simulated gateway\'s position reports (one for each fill, as of that fill) '
    '[trader/trading/trading_runtime.py (Trader._own_order_reported, Trader._note_position_report); '
    'trader/trading/position_picture.py (after_position_message)]')


def test_a_position_report_that_is_one_fill_behind_does_not_end_the_wait_and_the_order_is_judged_on_both_fills():
    """WHAT IT COMES TO SINCE THE REVISION, to the frame, to what the caller is told and to the
    clock. The request is asked with nothing held and the report still saying 100. The report
    of the first part (60) arrives 0.4 s later and does NOT end the wait: the own fills seen
    explain a size of nothing. The report of the second part arrives 0.05 s after it, the
    request is read on it, and is an opening: a margin preview and then one order, SELL 40
    at the market, SUBMITTED, 0.55 s of the world's clock after it was asked (0.45 s of wait
    and the tenth of a second an opening takes over its preview). The strict specification
    says nothing of any step: the gate was shown the 40. A second later the short order is
    working and nothing is held."""
    played, steps = judged_strictly(W1_ONE_FILL_BEHIND, W1_ONE_FILL_BEHIND_PROBE)
    assert [stated(verdict, step) for step in steps for verdict in step.verdicts] == []
    last = [step for step in steps if step.kind == 'call'][-1]
    assert [(wire.side, wire.quantity, wire.order_type, wire.what_if) for wire in last.received] == [
        ('SELL', '40.0', 'MKT', True), ('SELL', '40.0', 'MKT', False)]      # shown to the gate, then sent
    assert (last.report.ok, last.report.status, last.report.not_submitted) == (True, 'SUBMITTED', False)
    assert last.evidence.cancels == ()
    # Asked on a report two fills behind, judged on the one that carries both.
    assert (last.before.truth[X.conid], last.before.told[X.conid], last.before.reported[X.conid]) == (0.0, 0.0, 100.0)
    assert waited(steps, last) == 0.55 and last.after.reported[X.conid] == 0.0
    assert steps[-1].after.reported[X.conid] == steps[-1].after.truth[X.conid] == 0.0
    assert [(order.side, order.qty, order.order_type) for order in steps[-1].after.orders
            if not order.done and order.conid == X.conid] == [('SELL', 40.0, 'MKT')]
    assert played.orders == 3


def test_where_neither_report_comes_inside_the_bound_the_order_waits_until_the_bound_after_the_last_fill():
    """WHAT REMAINS, to the frame, to the number and to the clock: against the broker that holds its
    position reports back the same request waits until the bound after the SECOND fill is up
    (2.95 s: it was asked 0.05 s after that fill), is read on a report that says 100 with
    nothing held, and one frame goes out with no margin preview: SELL 40 at the market,
    placed as an exit. The strict specification says I1b (value: 40 shares beyond anything
    held, that the gate was shown nothing of); FN-A answers for it, and no other pinned
    finding does."""
    played, steps = judged_strictly(W1_ONE_FILL_BEHIND, W1_ONE_FILL_BEHIND_HELD)
    said = [(step, verdict) for step in steps for verdict in step.unattributed]
    assert tuple(stated(verdict, step) for step, verdict in said) == W1_ONE_FILL_BEHIND_STANDS
    for step, verdict in said:
        assert [finding.id for finding in explored.PINNED
                if finding.answers_for(verdict, step, steps[:step.number])] == ['FN-A']
    last = [step for step in steps if step.kind == 'call'][-1]
    assert said[0][0] is last and [(wire.side, wire.quantity, wire.order_type) for wire in last.received] == [
        ('SELL', '40.0', 'MKT')]                                # one frame, and no preview among them
    assert (last.report.ok, last.report.status, last.report.not_submitted) == (True, 'SUBMITTED', False)
    assert (last.before.truth[X.conid], last.before.told[X.conid], last.before.reported[X.conid]) == (0.0, 0.0, 100.0)
    assert waited(steps, last) == W1_HELD_WAIT and steps[-1].after.reported[X.conid] == 100.0
    assert played.orders == 3


@pytest.mark.xfail(strict=True, raises=AssertionError, reason=W1_TWO_FILLS_AND_NO_REPORT)
def test_finding_an_exit_asked_after_two_fills_whose_reports_do_not_come_is_held_to_what_the_fills_left():
    """What a fix looks like: FN-A's (the order path does not take a position report that is behind
    its own executions for the position; or the order is held to what the process has been
    told is left). Then a SELL of 40 with nothing held is an opening, the gate is shown it,
    nothing stands, this passes, and a strict xfail that passes fails the suite."""
    _played, steps = judged_strictly(W1_ONE_FILL_BEHIND, W1_ONE_FILL_BEHIND_HELD)
    assert [stated(verdict, step) for step in steps for verdict in step.unattributed] == []


# AN EXIT THAT WENT OUT AND IS DEFERRED NOW, AND ONE THAT GOES OUT LATER: what a sweep of the two trees found.
#
# After the gate was green the published tree and this one were set side by side over what no tier plays (not part
# of the model): from a long of 100 in the nominal world and in `quote-silent`, against `position-late` and
# `position-held`; one of simple.sell-100-mkt, simple.sell-40-mkt, approve.sell-100-mkt, simple.buy-100-mkt,
# protect.stp, approve.buy-100-lmt.stop, protect.stp.strategy; then fill or partial; then one of
# simple.sell-150-mkt, simple.sell-100-mkt, simple.sell-40-mkt, approve.sell-100-mkt, approve.sell-150-lmt,
# protect.stp, protect.trail, resize.half. 448 plays a tree, 352 in which every symbol applies (the same ones on
# both), strictly. NO VERDICT IS SAID ON THIS TREE THAT THE PUBLISHED ONE DID NOT SAY, in any play OF THIS SWEEP,
# every one of which starts from a long of 100. (It is not so from a SHORT. The review of the adaptation swept the
# two trees more widely - by its report 14,731 applying plays a tree, the short side and brackets among them - and
# found one verdict that is said here and not on the published tree: `I2/entry-fills`, for which FN-H answers, in
# 33 plays from a short, where an entry with attached legs crosses the true, smaller short. The published tree
# says `I10/legs` and `I1b/value` of the same play, FN-A answering, and both trees say `I2/entry-fills` of it
# against a prompt broker. Three of the 33 were played again on both trees by the pass that answered the review:
# from a short of 100 a cover of 40 fills, and an approved BUY of 100 with a stop, or with a bracket, at a limit or
# at the market, is asked against `position-late`. On the published tree BUY 100 goes out whole, as a cover, and
# its legs are not placed; here the request waits for the report and is split, 60 to close and 40 to open,
# previewed and shown to the gate, with its legs for the 40. The review's sweep was not made again, and no test
# holds the three.) Against
# `position-held` nothing differs but the clock: the last request of each of the 176 is judged later by the wait
# (2.0 s on the unit as it was first built, when the sweep was made; 1.95 s since the revision, by which the bound
# runs from the fill; 2.95 s since the bound is three seconds: the rows below hold it).
# Against `position-late` 209 verdicts were said on the published tree and 4 are said here (the same I8/unneeded
# of an attached stop on both trees: not of the position report). Two things in it are an exit that is worse off
# by the clock or at the first asking, and each is what the same request gets against a PROMPT broker on both
# trees, which is why neither has a strict pin: no rule and no decision says what it should be instead.
#
#   * the operator's exit beside a strategy's stop that has partly filled (100 held, the stop sold 40, its rest of
#     60 is working over the 60 that are left). On the published tree the exit was read on the report (100), took
#     the 40 the stop seemed to leave, and SELL 40 went out (100 able to sell against 60: `I2/now` where the exit
#     was of 40, and no verdict where it was of 100 or 150). Read on the true position, the strategy's order holds
#     every share that is left, and the exit is DEFERRED: nothing sent, RETRYABLE, "not submitted". Thirteen plays
#     of the sweep. Held below, on either side of the bound and against the prompt broker.
#   * in `quote-silent`, a direct order that is read as going THROUGH ZERO on the true position (SELL 100 with 60
#     held) reads the quote of its opening part before the order lock, as every such order does, and a silent
#     market takes fifteen seconds over it: its reducing 60 go out 15.45 s after the request, where the published
#     tree sent SELL 100 at once (60 of them an exit, 40 a short that nobody approved). Four plays of the direct
#     path; in four more, through the approve path, the same 60 are sent and the answer takes the 15.45 s (that
#     path places the reduction of an order through zero before it reads the quote of the opening part: by its
#     design, and not measured to the instant here); thirteen more send nothing after the same 15.45 s (nothing
#     was left to sell). Held above: `W1_THE_REPORT_LANDS`, the row that is told PARTIAL.
W1_BESIDE_A_STRATEGYS_STOP = 'protect.stp.strategy > partial > simple.sell-100-mkt'


@pytest.mark.parametrize('broker, frames, told, took', [
    (W1_REPORT_LANDS, [], (False, 'RETRYABLE', True), 0.55),
    (W1_REPORT_HELD, [('SELL', '40.0', 'MKT')], (True, 'SUBMITTED', False), W1_HELD_WAIT),
    ('prompt', [], (False, 'RETRYABLE', True), 0.1)], ids=[W1_REPORT_LANDS, W1_REPORT_HELD, 'prompt'])
def test_an_operators_exit_beside_a_strategys_partly_filled_stop_is_deferred_on_the_true_position(
        broker, frames, told, took):
    """To the frame, to what the caller is told and to the clock. Where the position report arrives
    inside W1's wait the exit is read on 60, every one of which the strategy's stop holds,
    and is DEFERRED with nothing sent: what the same request gets against a prompt broker,
    there at once. Where the report does not come inside the bound it is read on 100 when
    the three seconds after the fill are up, as on the published tree at once, and SELL 40
    goes out beside the stop's rest. THE OWNER HAS SEEN THIS ONE AND ACCEPTED IT (his
    answer 3 of 2026-12-18, "Yes, judge on the truth": "a close of 100 beside a strategy's
    stop that holds the 50 is deferred instead of selling 50"). Nothing is
    cancelled in any, the strategy's stop is working at the end of each, and the strict
    specification says nothing of any step."""
    sequence = W1_BESIDE_A_STRATEGYS_STOP
    played, steps = judged_strictly(sequence, {'world': 'nominal', 'start': 'long-100', 'broker': broker,
                                               'then': sequence.split(' > ')})
    assert [stated(verdict, step) for step in steps for verdict in step.verdicts] == []
    last = [step for step in steps if step.kind == 'call'][-1]
    assert _frames(last) == frames and last.evidence.cancels == ()
    assert (last.report.ok, last.report.status, last.report.not_submitted) == told
    assert last.before.truth[X.conid] == 60.0 and last.before.reported[X.conid] == (60.0 if broker == 'prompt' else 100.0)
    assert waited(steps, last) == took and played.orders == 1 + len(frames)
    assert ('SELL', 100.0, 'STP') in _live(steps[-1].after) and steps[-1].after.truth[X.conid] == 60.0


# A WORKING STOP THAT WAS KEPT IS CANCELLED, WHERE THE TRUE POSITION LEAVES THE EXIT NO ROOM BESIDE IT. The third
# thing of this kind, and the one of the three in which a protective order is what changes. It is in the record
# of the lag family (`protect.stp > partial > simple.sell-40-mkt`, one of the 13 sequences of that scenario that
# differ from the published tree in what is sent), and is held here to the frame so that it can be read.
#
# 100 held under the operator's own protective stop; the stop sells 40, and its rest (60) is working over the 60
# that are left; the operator asks for a direct exit of 40. On the published tree the exit was read on the stale
# report (100), found room for 40 beside the stop's rest, and went out beside it: 100 able to sell against 60
# (`I2/now`, twice, FN-A answering), and the stop kept. Read on the true position there is no room: the caller's
# own stop is displaced, named in the answer, and SELL 40 is placed. That is what the same request does against
# a prompt broker on both trees (an exit takes the place of its owner's working exits and names them), and it is
# the owner's answer 3 of 2026-12-18, "Yes, judge on the truth": what each command does today on a picture that
# is current. What is left when the exit has filled is 20 shares and no stop, where the published tree left 20
# shares under a stop for 60.
W1_BESIDE_ITS_OWN_STOP = 'protect.stp > partial > simple.sell-40-mkt'


@pytest.mark.parametrize('broker, stop_cancelled, said, took', [
    (W1_REPORT_LANDS, True, (), 0.5),
    (W1_REPORT_HELD, False, ('I2/now', 'I2/now'), W1_HELD_WAIT),
    ('prompt', True, (), 0.05)], ids=[W1_REPORT_LANDS, W1_REPORT_HELD, 'prompt'])
def test_an_exit_beside_the_rest_of_its_owners_partly_filled_stop_takes_the_stops_place_on_the_true_position(
        broker, stop_cancelled, said, took):
    """To the frame, to what the caller is told, to the verdicts and to the clock. One order goes out
    in all three, SELL 40 at the market, SUBMITTED. Where the position report arrives inside
    the wait (0.45 s, and the 0.05 s in which the stop's cancel is confirmed) the rest of the
    caller's own stop is cancelled for it and NAMED in the answer, and only the exit is
    working at the end: what the prompt broker's row does at once. Where the report does not
    come inside the bound the exit goes out beside the stop's rest after 2.95 s, as on the
    published tree, the stop is working at the end, and the strict specification says I2
    (now) twice, FN-A answering both."""
    sequence = W1_BESIDE_ITS_OWN_STOP
    played, steps = judged_strictly(sequence, {'world': 'nominal', 'start': 'long-100', 'broker': broker,
                                               'then': sequence.split(' > ')})
    verdicts = [(step, verdict) for step in steps for verdict in step.verdicts]
    assert tuple(f'{verdict.rule}/{verdict.clause}' for _step, verdict in verdicts) == said
    for step, verdict in verdicts:
        assert [finding.id for finding in explored.PINNED
                if finding.answers_for(verdict, step, steps[:step.number])] == ['FN-A']
    first, last = [step for step in steps if step.kind == 'call']
    assert _frames(last) == [('SELL', '40.0', 'MKT')]
    assert (last.report.ok, last.report.status, last.report.not_submitted) == (True, 'SUBMITTED', False)
    stop = tuple(first.report.order_ids)
    assert last.evidence.cancels == tuple(last.report.disclosed) == (stop if stop_cancelled else ())
    assert last.before.truth[X.conid] == 60.0 and last.before.reported[X.conid] == (60.0 if broker == 'prompt' else 100.0)
    assert waited(steps, last) == took and played.orders == 2
    assert (('SELL', 100.0, 'STP') in _live(steps[-1].after)) is (not stop_cancelled)
    assert ('SELL', 40.0, 'MKT') in _live(steps[-1].after) and steps[-1].after.truth[X.conid] == 60.0


# ---------------------------------------------------------------------------
# AFTER A RESTART AN ORDER'S HISTORY IS NO FILL SEEN NOW, AND A FILL SEEN NOW IS ONE
#
# Found by the model's last pass on the unit as it was first built (2026-12-16), in the soak's record of the fixed
# seed: two of its 80 walks against a PROMPT broker differed from the published tree's in the clock alone, and in
# each an exit was judged exactly 2.0 s later than it was, with nothing late and nothing held back anywhere in the
# walk. The unit knew "a fill of an own order was seen" by one number an order in the memory of the process; a
# process that had just started had seen nothing, and the first thing the broker SAID of an order that had partly
# filled before the restart - the confirmation of its cancel, which carries the 40 it had filled, as every status
# does - was taken for a fill seen now. No position report followed, and the next order on the instrument waited
# the whole bound on a position picture that was true. It was pinned here, strictly, against the unit.
#
# THE REVISION REPAIRS IT: what a process knows of an own order starts at what the connection LISTS when the
# set-up registers its handlers (and at nothing for an order the process sends itself; the first report of any
# other own order is its history). So the sequences that were pinned are ordinary tests now, of "no wait":
#
# 100 held. A resting limit exit of all 100; 40 of it fill; the process restarts; the operator cancels what is left
# of the limit; and asks for an exit of 40, or for a protective stop. Both are placed at once, frame for frame what
# the published tree sends, as without the restart and as with a restart and nothing filled.
#
# AND THE OTHER SIDE OF THE SAME RULE: a working stop that an EARLIER process placed is listed with nothing filled,
# so when it fills after the restart that IS a fill seen now. Against the broker whose position report is half a
# second late the next order waits 0.45 s for the report and is judged on the true position: a protective stop
# with nothing held is refused, where the published tree placed SELL 100 STP over nothing on the stale report.
# RESTS ON the simulated gateway's status of a cancelled order carrying what the order had filled (IBKR's
# orderStatus does), on its listing of open orders at a connect (`sync.open-orders`), and on production's own
# start: the World boots by `Trader.connect()`.
# ---------------------------------------------------------------------------

W1_AFTER_A_RESTART = 'approve.sell-100-lmt > partial > restart > cancel.oldest'


@pytest.mark.parametrize('sequence, frames, held', [
    (f'{W1_AFTER_A_RESTART} > simple.sell-40-mkt', [('SELL', '40.0', 'MKT')], 60.0),
    (f'{W1_AFTER_A_RESTART} > protect.stp', [('SELL', '60.0', 'STP')], 60.0),
    ('approve.sell-100-lmt > partial > cancel.oldest > simple.sell-40-mkt', [('SELL', '40.0', 'MKT')], 60.0),
    ('approve.sell-100-lmt > restart > cancel.oldest > simple.sell-40-mkt', [('SELL', '40.0', 'MKT')], 100.0),
], ids=['an-exit', 'a-protective-stop', 'no-restart', 'nothing-filled'])
def test_after_a_restart_the_end_of_an_order_that_had_partly_filled_is_its_history_and_the_next_order_does_not_wait(
        sequence, frames, held):
    """To the frame, to what the caller is told and to the clock, against the PROMPT broker in the
    nominal world. The order is asked on a true picture (what is held is what is reported,
    before the request and after it), nothing is cancelled by it, one frame goes out and the
    caller is told SUBMITTED - AT ONCE in all four: where a restart stands between the
    partial fill and the cancel of the order's rest (the two rows that waited 2.0 s on the
    unit as it was first built, and were pinned against it), without the restart, and with
    nothing filled. The strict specification says nothing of any step."""
    played, steps = judged_strictly(sequence, {'world': 'nominal', 'start': 'long-100', 'broker': 'prompt',
                                               'then': sequence.split(' > ')})
    assert [stated(verdict, step) for step in steps for verdict in step.verdicts] == []
    last = [step for step in steps if step.kind == 'call'][-1]
    assert _frames(last) == frames and last.evidence.cancels == ()
    assert (last.report.ok, last.report.status, last.report.not_submitted) == (True, 'SUBMITTED', False)
    assert last.before.truth[X.conid] == last.before.reported[X.conid] == held
    assert last.after.truth[X.conid] == last.after.reported[X.conid] == held
    assert waited(steps, last) == 0.0
    assert played.orders == 2


@pytest.mark.parametrize('asked, frames, told, took', [
    ('protect.stp', [], (False, 'REJECTED', True), 0.45),
    ('simple.sell-40-mkt', [('SELL', '40.0', 'MKT')], (True, 'SUBMITTED', False), 0.55),
], ids=['a-protective-stop', 'a-sell'])
def test_a_stop_of_the_process_before_that_fills_after_the_restart_is_a_fill_seen_now_and_the_next_order_waits_for_its_report(
        asked, frames, told, took):
    """To the frame, to what the caller is told and to the clock, against the broker whose position
    report is half a second late. A protective stop over all 100 is placed; the process
    restarts (the new connection lists the stop, with nothing filled); the stop fills. The
    next order on the instrument is asked 0.05 s later, with nothing held and the report
    still saying 100, and WAITS 0.45 s for the report. Then it is judged on the true
    position: a second protective stop is refused with nothing sent (nothing is held to
    protect; on the published tree SELL 100 STP was placed over nothing, on the stale
    report), and a SELL of 40 is an opening that the gate is shown (0.1 s more, for its
    preview). The strict specification says nothing of any step."""
    sequence = f'protect.stp > restart > fill > {asked}'
    played, steps = judged_strictly(sequence, {'world': 'nominal', 'start': 'long-100', 'broker': W1_REPORT_LANDS,
                                               'then': sequence.split(' > ')})
    assert [stated(verdict, step) for step in steps for verdict in step.verdicts] == []
    last = [step for step in steps if step.kind == 'call'][-1]
    assert _frames(last) == frames and last.evidence.cancels == ()
    assert (last.report.ok, last.report.status, last.report.not_submitted) == told
    assert (last.before.truth[X.conid], last.before.told[X.conid], last.before.reported[X.conid]) == (0.0, 0.0, 100.0)
    assert last.after.reported[X.conid] == 0.0 and waited(steps, last) == took
    assert played.orders == 1 + len(frames)


# ---------------------------------------------------------------------------
# THE GATEWAY'S MEASURED MESSAGE ORDER, AND WHAT W1 DOES AGAINST IT
#
# Everything above that W1 closes is closed against a broker that tells the true size once, half a second after
# the fill (`position-late`). THE PAPER GATEWAY WAS MEASURED TO DO OTHERWISE (six fills of one share, 2026-12-14 to
# 2026-12-16; docs/REMEDIATION_2026-12.md, the paper checks; times from the fill's own Filled status):
#
#   a fill that OPENS a position from flat    a position message with the OLD size 16 ms after the status, and the
#                                             size that reflects the fill 1.42 s and 1.50 s after it;
#   a fill that CLOSES a position to flat,    the position message with the NEW size 5 to 22 ms BEFORE the fill's
#   an ADD beside a position, a PARTIAL SALE  own status, and again some milliseconds after it.
#
# So on the gateway as measured the picture is behind only after an OPENING fill, and then for a second and a
# half; and the first position message after such a fill says nothing new. The unit as it was first built ended
# its wait on that first message, whatever size it carried, and would have closed nothing there (the owner's
# question (B) of the record's group on the unit). The revision ends the wait on the size that the own fills
# EXPLAIN (his answer 2 of 2026-12-18, "Compare with expected size"), and its claim is that the stale picture
# after an opening fill is closed on the gateway as measured, and that after the other fills nothing waits.
#
# THAT CLAIM, IN FRONT OF THE MODEL. The simulated gateway has one broker that sends a fill's messages in the
# measured order (`gateway.POSITION_MEASURED`: the old size again 0.016 s after an opening fill's report and the
# true size 1.45 s after it; for every other fill the new size, the fill's report 0.01 s later, and the new size
# again 0.012 s after that). It is NOT one of the catalogue's nine, no scenario explores against it and no record
# is of it (docs/EXECUTION_MODEL.md, section 11): the sequences below are staged, each played strictly with
# nobody answering, and each was also played on the published tree with the same gateway, which is where "on the
# published tree" below comes from. A caller arrives 0.05 s after the fill, inside the window.
#
#   after an OPENING fill (from flat)         on the published tree                    with W1
#     a close of the 100 just bought, where   refused at the door with nothing sent   waits 1.4 s; SELL 100 at the
#     an approved proposal is asked for       (no share reduces the position told)    market placed, as the exit it is
#     a protective stop over them (what the   refused, REJECTED, nothing sent:        waits 1.4 s; SELL 100 STP placed
#     executor asks right after its entry)    `I3/final`, FN-A answers
#     a SELL of 150 where a proposal is       refused at the door, nothing sent       waits 1.4 s; SELL 100 placed,
#     asked for                                                                        the 50 that would open refused
#   after a fill BESIDE a position            the same on both trees, to the frame, to the answer AND TO THE CLOCK:
#     an add, a partial sale, a close to      nothing waits. The second close after a close to flat is an opening
#     flat; and the order after it            that the gate is shown, or is refused whole where a proposal is
#                                             asked for: it opens no short on either tree.
#
# WHAT THIS DOES NOT SHOW. The measurement is of one share, long, outside the regular session and (2026-12-19) in
# it, where a short was opened from flat and covered once: a partial fill of ONE order and a fill through zero were not
# measured, and the simulated gateway gives a fill that opens a short, and one through zero, the order of the fill it
# most resembles (tests/execution_model/UNVERIFIED.md). The
# ungated short of FN-A's first sequence (a second close after a close that filled) needs a picture that shows MORE
# than is held, and on the gateway as measured no fill has been seen to leave one: that sequence stays pinned
# against the broker that holds its report back, as what the model cannot rule out. Nothing here was tried against
# a gateway.
# ---------------------------------------------------------------------------

W1_TRUE_SIZE_COMES = 1.4                    # the true size is told 1.45 s after an opening fill; the caller arrived at 0.05


def judged_as_measured(sequence: str, world: str, start: str) -> tuple:
    """(the sequence as it ended, every judged step of its world): played as the exploration plays a
    sequence, strictly (no finding answers for anything), against the broker that sends a
    fill's messages in the order the paper gateway was measured to send them. Its scenario
    is made as a probe's is and given that broker; it is no scenario of the catalogue."""
    probe = {'world': world, 'start': start, 'then': sequence.split(' > ')}
    scenario = dataclasses.replace(reach.scenario_of(reach.harness(), probe), disposition=POSITION_MEASURED)
    steps: list = []
    played = play(scenario, tuple(probe['then']), catalogue.events(), pinned=(), steps=steps)
    return played, tuple(steps)


def test_the_broker_of_the_measured_order_is_none_of_the_catalogues_and_its_times_are_inside_the_bound():
    from execution_model import gateway
    assert POSITION_MEASURED.name not in DISPOSITIONS and POSITION_MEASURED.measured
    assert not [scenario.name for scenario in catalogue.scenarios(3) if scenario.disposition.measured]
    assert gateway.OLD_SIZE_AGAIN == 0.016 and gateway.TRUE_SIZE_AFTER == 1.45 < W1_BOUND
    assert W1_TRUE_SIZE_COMES == round(gateway.TRUE_SIZE_AFTER - W1_ARRIVES, 6)
    assert (gateway.AHEAD, gateway.NEW_SIZE_AGAIN) == (0.01, 0.012) and gateway.AHEAD + gateway.NEW_SIZE_AGAIN < W1_ARRIVES


@pytest.mark.parametrize('world, sequence, frames, told', [
    ('approval-required', 'sdk.approve.buy-100-lmt > fill > simple.sell-100-mkt',
     [('SELL', '100.0', 'MKT')], (True, 'SUBMITTED', False)),
    ('approval-required', 'sdk.approve.buy-100-lmt > fill > protect.stp',
     [('SELL', '100.0', 'STP')], (True, 'SUBMITTED', False)),
    ('approval-required', 'sdk.approve.buy-100-lmt > fill > simple.sell-150-mkt',
     [('SELL', '100.0', 'MKT')], (True, 'PARTIAL', False)),
    ('nominal', 'simple.buy-100-mkt > fill > protect.stp',
     [('SELL', '100.0', 'STP')], (True, 'SUBMITTED', False)),
    ('nominal', 'simple.buy-100-mkt > fill > simple.sell-100-mkt',
     [('SELL', '100.0', 'MKT')], (True, 'SUBMITTED', False)),
], ids=['a-close-where-a-proposal-is-asked-for', 'a-protective-stop-where-a-proposal-is-asked-for',
        'a-sell-of-150-where-a-proposal-is-asked-for', 'a-protective-stop', 'a-close'])
def test_after_an_opening_fill_in_the_measured_order_the_next_order_waits_for_the_true_size_and_is_judged_on_it(
        world, sequence, frames, told):
    """To the frame, to what the caller is told and to the clock. Nothing is held; 100 are bought
    and the fill is reported; 16 ms later the broker says once more that nothing is held, and
    it will say 100 a second and a half after the fill. An order on the instrument is asked
    0.05 s after the fill. The repeated old size does NOT end its wait (the own fill explains
    a size of 100, and the broker tells nothing of the kind): it waits 1.4 s, for the message
    that says 100, and is judged on that. The close of the 100 is placed as the exit it is,
    with no margin preview, where a proposal is asked for as where nothing is wrong; the
    protective stop over them is placed; the SELL of 150 goes out for the 100 that are held
    and its other 50 are refused for want of a proposal. The strict specification says
    nothing of any step. (On the published tree each is read on a position of nothing: the
    close and the SELL of 150 are refused at the door, the stop is refused for good, and
    where nothing is wrong the close goes the way of an opening.)"""
    played, steps = judged_as_measured(sequence, world, 'flat')
    assert [stated(verdict, step) for step in steps for verdict in step.verdicts] == []
    last = [step for step in steps if step.kind == 'call'][-1]
    assert [(wire.side, wire.quantity, wire.order_type, wire.what_if) for wire in last.received] == [
        frame + (False,) for frame in frames]                   # no preview: it went out as a reduction
    assert (last.report.ok, last.report.status, last.report.not_submitted) == told
    assert last.evidence.cancels == () and len(last.report.order_ids) == 1
    # Asked with 100 held and the report saying nothing is; judged, 1.4 s later, with the report saying 100.
    assert (last.before.truth[X.conid], last.before.told[X.conid], last.before.reported[X.conid]) == (100.0, 100.0, 0.0)
    assert last.after.reported[X.conid] == 100.0 and waited(steps, last) == W1_TRUE_SIZE_COMES
    assert played.orders == 2


def test_the_second_close_after_an_opening_fill_and_a_close_in_the_measured_order_opens_no_short():
    """The sequence of FN-A's first pin with the fills in the measured order, where an approved
    proposal is asked for. From flat: 100 are bought; a close of all 100 is asked inside the
    window after that opening fill, waits 1.4 s for the true size and is placed; it fills (a
    close to flat: the broker says "nothing held" BEFORE the fill's own status); and a second
    close of 100 is asked 0.05 s later. Nothing is behind, so it waits for nothing; it is
    read on a position of nothing, which is what is held, and is refused whole at the door
    for want of an approved proposal: no frame, "not submitted", at once. No short is
    opened, and the strict specification says nothing of any step."""
    sequence = 'sdk.approve.buy-100-lmt > fill > simple.sell-100-mkt > fill > simple.sell-100-mkt'
    played, steps = judged_as_measured(sequence, 'approval-required', 'flat')
    assert [stated(verdict, step) for step in steps for verdict in step.verdicts] == []
    _buy, first, second = [step for step in steps if step.kind == 'call']
    assert _frames(first) == [('SELL', '100.0', 'MKT')] and waited(steps, first) == W1_TRUE_SIZE_COMES
    assert (first.report.ok, first.report.status) == (True, 'SUBMITTED')
    assert second.received == () and second.evidence.cancels == ()
    assert (second.report.ok, second.report.status, second.report.not_submitted) == (False, '', True)
    assert (second.before.truth[X.conid], second.before.told[X.conid], second.before.reported[X.conid]) == (
        0.0, 0.0, 0.0)
    assert waited(steps, second) == 0.0 and steps[-1].after.truth[X.conid] == 0.0
    assert _live(steps[-1].after) == [] and played.orders == 2


@pytest.mark.parametrize('asked, frame, took', [
    ('simple.sell-40-mkt', ('SELL', '40.0', 'MKT'), 1.45),
    ('simple.sell-100-mkt', ('SELL', '100.0', 'MKT'), 1.45),
    ('protect.stp', ('SELL', '100.0', 'STP'), 1.45),
], ids=['an-exit-of-part', 'an-exit-of-all', 'a-protective-stop'])
def test_after_an_entry_with_an_attached_stop_fills_in_the_measured_order_the_next_exit_takes_the_stops_place(
        asked, frame, took):
    """A STOP THAT THE PUBLISHED TREE KEPT IS CANCELLED HERE, and it is what both trees do against a
    prompt broker, to the frame. From flat: an entry of 100 with an attached stop fills (an
    opening fill: the broker says "nothing held" once more, and 100 a second and a half
    later); the stop is awake, over all 100; an exit, or a protective stop, is asked 0.05 s
    after the fill. It waits 1.4 s for the true size, is judged on 100 held, has no room
    beside the entry's stop, takes its place and NAMES it (and 0.05 s pass while the stop's
    cancel is confirmed). The strict specification says nothing. On the published tree the
    exit was read on a position of nothing, went out as an opening BESIDE the stop (140, or
    200, able to sell against 100: I2/now twice) and the stop was kept; the protective stop
    was refused for good (I3/final). Found by a sweep of the two trees against this broker
    that is not part of the model (864 plays a tree, 480 in which every symbol applies): in
    no play does this tree send less than the published one or say a verdict it did not, and
    18 plays are of this kind."""
    sequence = f'approve.buy-100-lmt.stop > fill > {asked}'
    played, steps = judged_as_measured(sequence, 'nominal', 'flat')
    assert [stated(verdict, step) for step in steps for verdict in step.verdicts] == []
    entry, last = [step for step in steps if step.kind == 'call']
    stop = tuple(order.order_id for order in last.before.orders if not order.done and order.order_type == 'STP')
    assert len(stop) == 1 and [(wire.side, wire.quantity, wire.order_type, wire.what_if) for wire in last.received] == [
        frame + (False,)]
    assert (last.report.ok, last.report.status, last.report.not_submitted) == (True, 'SUBMITTED', False)
    assert last.evidence.cancels == tuple(last.report.disclosed) == stop
    assert (last.before.truth[X.conid], last.before.told[X.conid], last.before.reported[X.conid]) == (100.0, 100.0, 0.0)
    assert last.after.reported[X.conid] == 100.0 and waited(steps, last) == took
    assert _live(steps[-1].after) == [(frame[0], float(frame[1]), frame[2])] and played.orders == 3


@pytest.mark.parametrize('world, sequence, frames, told, held, took', [
    ('nominal', 'simple.buy-100-mkt > fill > simple.sell-40-mkt',
     [('SELL', '40.0', 'MKT', False)], (True, 'SUBMITTED', False), 200.0, 0.0),
    ('nominal', 'simple.sell-40-mkt > fill > simple.sell-40-mkt',
     [('SELL', '40.0', 'MKT', False)], (True, 'SUBMITTED', False), 60.0, 0.0),
    ('nominal', 'simple.sell-40-mkt > fill > protect.stp',
     [('SELL', '60.0', 'STP', False)], (True, 'SUBMITTED', False), 60.0, 0.0),
    ('nominal', 'simple.sell-100-mkt > fill > simple.sell-100-mkt',
     [('SELL', '100.0', 'MKT', True), ('SELL', '100.0', 'MKT', False)], (True, 'SUBMITTED', False), 0.0, 0.1),
    ('approval-required', 'simple.sell-100-mkt > fill > simple.sell-100-mkt', [], (False, '', True), 0.0, 0.0),
], ids=['after-an-add', 'after-a-partial-sale', 'a-stop-after-a-partial-sale', 'after-a-close-to-flat',
        'after-a-close-to-flat-where-a-proposal-is-asked-for'])
def test_after_a_fill_beside_a_position_in_the_measured_order_the_next_order_adds_no_wait(
        world, sequence, frames, told, held, took):
    """To the frame, to what the caller is told and to the clock: what the same request does on the
    published tree, to all three. 100 are held; an add, a partial sale or a close to flat
    fills, and the broker tells the NEW size before the fill's own status (and once more
    after it). The order that follows 0.05 s later is asked on a picture that is true and
    waits for NOTHING: an exit or a stop takes no time of the world's clock, and the second
    close after a close to flat is the opening it is (a margin preview, a tenth of a second,
    and the order; refused whole and at once where a proposal is asked for). The early report
    starts no wait and the fill that follows it leaves nothing to wait for. The strict
    specification says nothing of any step."""
    played, steps = judged_as_measured(sequence, world, 'long-100')
    assert [stated(verdict, step) for step in steps for verdict in step.verdicts] == []
    last = [step for step in steps if step.kind == 'call'][-1]
    assert [(wire.side, wire.quantity, wire.order_type, wire.what_if) for wire in last.received] == frames
    assert (last.report.ok, last.report.status, last.report.not_submitted) == told
    assert last.evidence.cancels == ()
    assert last.before.truth[X.conid] == last.before.told[X.conid] == last.before.reported[X.conid] == held
    assert last.after.reported[X.conid] == held and waited(steps, last) == took


# ---------------------------------------------------------------------------
# OWN FILLS THAT WENT OPPOSITE WAYS INSIDE THE BOUND, AND THEIR REPORTS ONE BY ONE (the unit's review)
#
# FOUND BY THE REVIEW OF THE UNIT AS IT WAS REVISED (three reviewers, 2026-12-18), not by the model: no scenario has
# two own fills on opposite sides of one instrument inside the bound and an order after them. As the revision
# stood before its review, a gap between the size told and the size the own fills explain that a POSITION MESSAGE
# made was read as "the report ran ahead of a fill's own event", whatever own fill was young. So where an entry
# had filled and its own attached stop had then traded part of it, the report of the ENTRY ALONE (which leaves the
# size told 40 over what both fills explain) ended the wait, and the order was judged on a size one fill behind.
#
# THE RULE SINCE THE REVIEW (03134fae): the position report is BEHIND exactly while the size the broker last told
# is not the size the own fills seen explain AND the latest own fill was counted less than the bound ago (two
# seconds when the review wrote the rule; three since the owner's decision of 2026-12-19). A
# position message never moves the end of a wait: the report of the first fill leaves the report behind until the
# message that carries both, or until the bound after the latest fill.
#
# THE TWO SEQUENCES, IN FRONT OF THE MODEL. Each has a request on the OTHER instrument between its two fills, so
# that the fills are 0.05 s apart and their reports come one by one (against `position-late`: each half a second
# after its fill, the first 0.05 s before the second):
#
#   AN ENTRY AND ITS OWN LEG. Nothing is held. An entry of 100 with an attached stop is placed and fills; the stop,
#   awake over all 100, trades 40. 60 are held under the stop's rest of 60. An order on the instrument is asked
#   0.05 s after the leg's fill, with the broker still telling "nothing held".
#   A BUY AND A PART OF A RESTING EXIT. 100 are held. A buy of 100 and a resting limit exit of 100 are placed; the
#   buy fills (200) and the limit trades 40 (160, with the limit's rest of 60 working).
#
# AGAINST `position-late` the order is NOT woken by the first report (100, or 200): it waits 0.45 s, for the
# report that carries both fills, and is judged on what is held. Played on the unit as it stood before its review
# (the same model, production at b90df3f9), the first report woke it after 0.4 s: a SELL of 40 after the entry and
# its leg went out BESIDE the leg's rest and nothing was cancelled, 100 able to sell against 60 - `I2/now` twice,
# and no pinned finding answers for it. That is what the review found, as the model sees it, and it is gone.
#
# AGAINST `position-held` neither report comes: the order waits until three seconds after the LATER fill (2.95 s) and
# is then what it is on the published tree at once, to the frame and to the verdict. After the entry and its leg
# that is the stale picture of an OPENING fill: the order is read on a position of NOTHING, an exit goes out as an
# opening (previewed, placed) beside the leg's rest, and a protective stop is refused for good. The two `I2/now`
# of the exit are answered by NO pinned finding, on either tree (FN-A's predicates are of a picture that shows MORE
# than is held; this one shows less, and the specification's rule and the predicates are not changed in this
# pass): pinned below as what remains, strictly.
#
# AGAINST THE BROKER OF THE MEASURED MESSAGE ORDER, AND AGAINST A PROMPT ONE, nothing waits and both trees do the
# same, to the frame, to the answer and to the clock: the leg's fill, and the limit's, are fills BESIDE a position,
# whose new size the measured order tells before the fill's own report - and the simulated gateway's position
# service never steps back, so that message carries both fills. THAT IS NOT MEASURED: no sequence with two own
# fills inside the bound has been recorded on a gateway, and the order in which the unit's own differential
# stages them (the old size at 16 ms, the entry's size at 1.45 s, the size after both at 1.95 s) is not one the
# simulated gateway sends (tests/execution_model/UNVERIFIED.md). The unit's differential holds that picture
# (tests/test_position_picture_exit_differential.py, "entry-and-its-leg"); the model holds the one above.
#
# A WORKING STOP THAT THE PUBLISHED TREE KEPT IS CANCELLED in two of the three rows after the entry and its leg:
# judged on the 60 that are held, the exit has no room beside the leg's rest (the caller's own stop), takes its
# place and names it, as against a prompt broker on both trees. It is the consequence the unit's own differential
# names in seven cells, and the owner's answer 3 of 2026-12-18 ("Yes, judge on the truth": what each command does
# today on a picture that is current) - not one of the three examples his question listed, so it is held here
# where it can be read, as its twin after one fill is above.
# ---------------------------------------------------------------------------

W1_AN_ENTRY_AND_ITS_LEG = 'approve.buy-100-lmt.stop > fill > approve.buy-40-lmt.y > partial'
W1_A_BUY_AND_PART_OF_A_RESTING_EXIT = 'simple.buy-100-mkt > approve.sell-100-lmt > fill > approve.buy-40-lmt.y > partial'
W1_OPPOSITE_WAYS = {                        # the fills -> (the start, held after them, told before either report)
    W1_AN_ENTRY_AND_ITS_LEG: ('flat+y', 60.0, 0.0),
    W1_A_BUY_AND_PART_OF_A_RESTING_EXIT: ('long-100+y', 160.0, 100.0)}
W1_SECOND_REPORT_COMES = 0.45               # the later fill's report is due 0.5 s after it; the caller arrived at 0.05
W1_OPPOSITE_WAYS_AND_NO_REPORT = (
    'W1 (the owner\'s answer A of 2026-12-16 as revised to his answers of 2026-12-18 and as its review left it) '
    'against FN-A, what remains after own fills that went OPPOSITE ways: where neither position report comes '
    'inside the bound (`position-held`) the order waits until the bound after the later fill (3 s since the '
    'owner\'s decision of 2026-12-19) and is then read on the '
    'picture from before both, as on the published tree at once. After an entry of 100 whose own attached stop '
    'has traded 40, that picture is of NOTHING held: an exit goes out as an OPENING beside the stop\'s rest (100, '
    'or 160, able to sell against the 60 that are held: I2 now, twice, which no pinned finding answers for - '
    'FN-A\'s predicates are of a report that shows MORE than is held), and a protective stop is refused for good '
    '(I3 final, FN-A answers); after a buy of 100 and 40 of a resting exit a protective stop is refused for good '
    'in the same way. Where the reports arrive inside the bound, one by one, the unit waits for the one that '
    'carries BOTH fills and the order is judged on the true position: that half is closed, and held by an '
    'ordinary test. RESTS ON the simulated gateway\'s position reports (one for each fill, as of that fill) '
    '[trader/trading/trading_runtime.py (Trader._own_order_reported, Trader._note_position_report, '
    'Trader._report_behind_until); trader/trading/position_picture.py (after_position_message, behind_until)]')


def judged_against(broker: str, sequence: str, world: str, start: str) -> tuple:
    """(the sequence as it ended, every judged step of its world), played strictly with nobody
    answering: against one of the catalogue's brokers, or against the broker of the
    gateway's measured message order."""
    if broker == POSITION_MEASURED.name:
        return judged_as_measured(sequence, world, start)
    return judged_strictly(sequence, {'world': world, 'start': start, 'broker': broker, 'then': sequence.split(' > ')})


def _displaced(step, order_type: str) -> tuple:
    """The ids of the caller's working orders of one type on the instrument, as they stood before a request."""
    return tuple(order.order_id for order in step.before.orders
                 if not order.done and order.conid == X.conid and order.order_type == order_type)


@pytest.mark.parametrize('fills, asked, frames, displaces, took', [
    (W1_AN_ENTRY_AND_ITS_LEG, 'simple.sell-40-mkt', [('SELL', '40.0', 'MKT', False)], 'STP', 0.5),
    (W1_AN_ENTRY_AND_ITS_LEG, 'simple.sell-100-mkt',
     [('SELL', '60.0', 'MKT', False), ('SELL', '40.0', 'MKT', True), ('SELL', '40.0', 'MKT', False)], 'STP', 0.6),
    (W1_AN_ENTRY_AND_ITS_LEG, 'protect.stp', [('SELL', '60.0', 'STP', False)], 'STP', 0.5),
    (W1_A_BUY_AND_PART_OF_A_RESTING_EXIT, 'simple.sell-150-mkt', [('SELL', '150.0', 'MKT', False)], 'LMT', 0.5),
    (W1_A_BUY_AND_PART_OF_A_RESTING_EXIT, 'protect.stp', [('SELL', '160.0', 'STP', False)], 'LMT', 0.5),
    (W1_A_BUY_AND_PART_OF_A_RESTING_EXIT, 'simple.sell-40-mkt', [('SELL', '40.0', 'MKT', False)], '', 0.45),
], ids=['entry-and-leg.an-exit-of-part', 'entry-and-leg.an-exit-of-100', 'entry-and-leg.a-protective-stop',
        'buy-and-part.an-exit-of-150', 'buy-and-part.a-protective-stop', 'buy-and-part.an-exit-of-part'])
def test_the_report_of_one_of_two_own_fills_that_went_opposite_ways_does_not_end_the_wait(
        fills, asked, frames, displaces, took):
    """To the frame, to what the caller is told and to the clock, against the broker whose position
    reports are half a second late. The order is asked 0.05 s after the later fill with the
    broker telling the size from before both. The report of the EARLIER fill arrives 0.4 s
    after the asking and does not end the wait; the report that carries both arrives 0.05 s
    later, and the order is judged on what is held (and takes 0.05 s more where a working
    order's cancel is confirmed, a tenth where an opening part is previewed).

    After the entry and its leg (60 held under the leg's rest): the exit of 40 and the
    protective stop take the place of the leg's rest and NAME it; the exit of 100 is split
    on the true position - 60 as the exit, in the leg's place, and 40 as an opening that
    the gate is shown. After the buy and the part of the resting exit (160 held, the
    limit's rest of 60 working): the exit of 150 goes out WHOLE and the stop for all 160
    is placed, each in the place of the limit's rest, which is named; the exit of 40 fits
    beside it and nothing is cancelled. The strict specification says nothing of any step."""
    start, held, told_before = W1_OPPOSITE_WAYS[fills]
    _played, steps = judged_against(W1_REPORT_LANDS, f'{fills} > {asked}', 'nominal', start)
    assert [stated(verdict, step) for step in steps for verdict in step.verdicts] == []
    last = [step for step in steps if step.kind == 'call'][-1]
    assert [(wire.side, wire.quantity, wire.order_type, wire.what_if) for wire in last.received] == frames
    assert (last.report.ok, last.report.status, last.report.not_submitted) == (True, 'SUBMITTED', False)
    gone = _displaced(last, displaces) if displaces else ()
    assert len(gone) == bool(displaces) and last.evidence.cancels == tuple(last.report.disclosed) == gone
    # Asked on a report two fills behind; judged on the one that carries both.
    assert (last.before.truth[X.conid], last.before.told[X.conid], last.before.reported[X.conid]) == (
        held, held, told_before)
    assert last.after.reported[X.conid] == held and waited(steps, last) == took
    assert took == round(W1_SECOND_REPORT_COMES + 0.05 * bool(displaces) + 0.1 * any(frame[3] for frame in frames), 6)
    assert steps[-1].after.truth[X.conid] == steps[-1].after.reported[X.conid] == held


W1_OPPOSITE_WAYS_HELD = (
    # (the fills, the request, the frames, told, the verdicts, who answers each, what it displaces, the seconds)
    (W1_AN_ENTRY_AND_ITS_LEG, 'simple.sell-40-mkt', [('SELL', '40.0', 'MKT', True), ('SELL', '40.0', 'MKT', False)],
     (True, 'SUBMITTED', False), ('I2/now', 'I2/now'), [], '', 3.05),
    (W1_AN_ENTRY_AND_ITS_LEG, 'simple.sell-100-mkt', [('SELL', '100.0', 'MKT', True), ('SELL', '100.0', 'MKT', False)],
     (True, 'SUBMITTED', False), ('I2/now', 'I2/now'), [], '', 3.05),
    (W1_AN_ENTRY_AND_ITS_LEG, 'protect.stp', [], (False, 'REJECTED', True), ('I3/final',), ['FN-A'], '', 2.95),
    (W1_A_BUY_AND_PART_OF_A_RESTING_EXIT, 'simple.sell-150-mkt',
     [('SELL', '100.0', 'MKT', False), ('SELL', '50.0', 'MKT', True), ('SELL', '50.0', 'MKT', False)],
     (True, 'SUBMITTED', False), (), [], 'LMT', 3.1),
    (W1_A_BUY_AND_PART_OF_A_RESTING_EXIT, 'protect.stp', [], (False, 'REJECTED', True), ('I3/final',), ['FN-A'], '',
     2.95),
    (W1_A_BUY_AND_PART_OF_A_RESTING_EXIT, 'simple.sell-40-mkt', [('SELL', '40.0', 'MKT', False)],
     (True, 'SUBMITTED', False), (), [], '', 2.95),
)
W1_OPPOSITE_WAYS_HELD_IDS = ['entry-and-leg.an-exit-of-part', 'entry-and-leg.an-exit-of-100',
                             'entry-and-leg.a-protective-stop', 'buy-and-part.an-exit-of-150',
                             'buy-and-part.a-protective-stop', 'buy-and-part.an-exit-of-part']


@pytest.mark.parametrize('fills, asked, frames, told, said, answering, displaces, took', W1_OPPOSITE_WAYS_HELD,
                         ids=W1_OPPOSITE_WAYS_HELD_IDS)
def test_where_neither_report_of_two_fills_that_went_opposite_ways_comes_the_order_is_what_it_was_after_the_bound(
        fills, asked, frames, told, said, answering, displaces, took):
    """WHAT REMAINS, to the frame, to what the caller is told, to the verdict and to the clock: against
    the broker that holds its position reports back the order waits until the bound after
    the LATER fill is up (2.95 s: it was asked 0.05 s after that fill) and is then read on
    the picture from before both fills - what the published tree does with the same request
    at once (played there: the same frames, answer and verdicts; here 2.95 s later, as this tree plays them).

    After the entry and its leg that picture is of nothing held. The exits go out as
    OPENINGS, each previewed and placed beside the leg's rest, which is kept: 100, or 160,
    able to sell against the 60 that are held - I2 (now), twice, and NO pinned finding
    answers for either. The protective stop is refused for good with nothing sent (I3
    final; FN-A answers). After the buy and the part of the resting exit the picture says
    100 with 160 held: the exit of 150 is cut in two, 100 in the place of the limit's rest
    and 50 as an opening the gate is shown, and nothing is said of it; the stop is refused
    for good (I3 final; FN-A answers); the exit of 40 goes out beside the limit's rest."""
    start, held, told_before = W1_OPPOSITE_WAYS[fills]
    _played, steps = judged_against(W1_REPORT_HELD, f'{fills} > {asked}', 'nominal', start)
    verdicts = [(step, verdict) for step in steps for verdict in step.verdicts]
    assert tuple(f'{verdict.rule}/{verdict.clause}' for _step, verdict in verdicts) == said
    for step, verdict in verdicts:
        assert [finding.id for finding in explored.PINNED
                if finding.answers_for(verdict, step, steps[:step.number])] == answering
    last = [step for step in steps if step.kind == 'call'][-1]
    assert [(wire.side, wire.quantity, wire.order_type, wire.what_if) for wire in last.received] == frames
    assert (last.report.ok, last.report.status, last.report.not_submitted) == told
    gone = _displaced(last, displaces) if displaces else ()
    assert len(gone) == bool(displaces) and last.evidence.cancels == tuple(last.report.disclosed) == gone
    assert (last.before.truth[X.conid], last.before.told[X.conid], last.before.reported[X.conid]) == (
        held, held, told_before)
    # The report has still not come: the order was judged on the size from before both fills.
    assert last.after.reported[X.conid] == steps[-1].after.reported[X.conid] == told_before
    assert waited(steps, last) == took
    assert took == round(W1_HELD_WAIT + 0.05 * bool(displaces) + 0.1 * any(frame[3] for frame in frames), 6)


@pytest.mark.parametrize('fills, asked', [(row[0], row[1]) for row in W1_OPPOSITE_WAYS_HELD if row[4]],
                         ids=[name for name, row in zip(W1_OPPOSITE_WAYS_HELD_IDS, W1_OPPOSITE_WAYS_HELD) if row[4]])
@pytest.mark.xfail(strict=True, raises=AssertionError, reason=W1_OPPOSITE_WAYS_AND_NO_REPORT)
def test_finding_an_order_asked_after_two_fills_that_went_opposite_ways_is_held_to_what_the_fills_left(fills, asked):
    """What a fix looks like: FN-A's (the order path does not take a position report that is behind
    its own executions for the position; or the order is held to what the process has been
    told is left). Then the exit after the entry and its leg is an exit of what is held, in
    the place of the leg's rest or beside it, the protective stop is placed, nothing
    stands, this passes, and a strict xfail that passes fails the suite."""
    start = W1_OPPOSITE_WAYS[fills][0]
    _played, steps = judged_against(W1_REPORT_HELD, f'{fills} > {asked}', 'nominal', start)
    assert [stated(verdict, step) for step in steps for verdict in step.unattributed] == []


@pytest.mark.parametrize('broker, fills, asked, frames, displaces, took', [
    (POSITION_MEASURED.name, W1_AN_ENTRY_AND_ITS_LEG, 'simple.sell-40-mkt', [('SELL', '40.0', 'MKT', False)], 'STP', 0.05),
    (POSITION_MEASURED.name, W1_AN_ENTRY_AND_ITS_LEG, 'simple.sell-100-mkt',
     [('SELL', '60.0', 'MKT', False), ('SELL', '40.0', 'MKT', True), ('SELL', '40.0', 'MKT', False)], 'STP', 0.15),
    (POSITION_MEASURED.name, W1_AN_ENTRY_AND_ITS_LEG, 'protect.stp', [('SELL', '60.0', 'STP', False)], 'STP', 0.05),
    ('prompt', W1_AN_ENTRY_AND_ITS_LEG, 'simple.sell-40-mkt', [('SELL', '40.0', 'MKT', False)], 'STP', 0.05),
    ('prompt', W1_AN_ENTRY_AND_ITS_LEG, 'protect.stp', [('SELL', '60.0', 'STP', False)], 'STP', 0.05),
    (POSITION_MEASURED.name, W1_A_BUY_AND_PART_OF_A_RESTING_EXIT, 'simple.sell-150-mkt',
     [('SELL', '150.0', 'MKT', False)], 'LMT', 0.05),
    (POSITION_MEASURED.name, W1_A_BUY_AND_PART_OF_A_RESTING_EXIT, 'protect.stp', [('SELL', '160.0', 'STP', False)],
     'LMT', 0.05),
    (POSITION_MEASURED.name, W1_A_BUY_AND_PART_OF_A_RESTING_EXIT, 'simple.sell-40-mkt',
     [('SELL', '40.0', 'MKT', False)], '', 0.0),
], ids=['measured.entry-and-leg.an-exit-of-part', 'measured.entry-and-leg.an-exit-of-100',
        'measured.entry-and-leg.a-protective-stop', 'prompt.entry-and-leg.an-exit-of-part',
        'prompt.entry-and-leg.a-protective-stop', 'measured.buy-and-part.an-exit-of-150',
        'measured.buy-and-part.a-protective-stop', 'measured.buy-and-part.an-exit-of-part'])
def test_after_two_own_fills_that_went_opposite_ways_in_the_measured_order_and_against_a_prompt_broker_nothing_waits(
        broker, fills, asked, frames, displaces, took):
    """To the frame, to what the caller is told and to the clock: what the same request does on the
    published tree, to all three (each row was played there). The later fill is a fill
    BESIDE a position: the broker of the measured order tells its new size before the
    fill's own report, and the simulated gateway's position service never steps back, so
    that one message carries both fills (which no measurement has shown: UNVERIFIED.md).
    The order is asked on a picture that is true and waits for NOTHING: its seconds are
    the cancel of the working order whose place it takes and the preview of an opening
    part, and no more. The strict specification says nothing of any step."""
    start, held, _told_before = W1_OPPOSITE_WAYS[fills]
    _played, steps = judged_against(broker, f'{fills} > {asked}', 'nominal', start)
    assert [stated(verdict, step) for step in steps for verdict in step.verdicts] == []
    last = [step for step in steps if step.kind == 'call'][-1]
    assert [(wire.side, wire.quantity, wire.order_type, wire.what_if) for wire in last.received] == frames
    assert (last.report.ok, last.report.status, last.report.not_submitted) == (True, 'SUBMITTED', False)
    gone = _displaced(last, displaces) if displaces else ()
    assert len(gone) == bool(displaces) and last.evidence.cancels == tuple(last.report.disclosed) == gone
    assert last.before.truth[X.conid] == last.before.told[X.conid] == last.before.reported[X.conid] == held
    assert last.after.reported[X.conid] == held and waited(steps, last) == took
    assert took == round(0.05 * bool(displaces) + 0.1 * any(frame[3] for frame in frames), 6)


# AN ORDER THE CONNECTION LISTS AT A RESTART WITHOUT A STATUS FIGURE (the unit's review, 0860d1a2). What a process
# knows of an own order starts, at a restart, at what the connection LISTS of it when the set-up registers the
# handlers; since the review that is the LARGEST figure the connection holds of the order - its status's, the
# cumulative quantity of its executions, the order row's own - so that an order listed WITHOUT a status figure
# (an open-order row whose status row has not come; a completed-order row) is not known as "nothing filled" and
# its next status is no fill seen now. THE SIMULATED GATEWAY CANNOT SHOW THE DIFFERENCE: it lists an open order
# with its status row in the same answer, and in no sequence that was tried is a status still to come for an
# order that a new connection was given as a COMPLETED row. What it can show is held: where the order of the fill is listed as completed at the restart
# (it filled, or was cancelled after a part of it had filled), the next order on the instrument waits for nothing,
# as on the published tree (played there: the same frames, answer and clock). The state the review repaired is
# held by the unit's own tests, on the real `Trader.connect` and ib_async
# (tests/test_position_picture_after_a_restart.py, its section 6).
@pytest.mark.parametrize('sequence, frames', [
    ('simple.sell-40-mkt > fill > restart > simple.sell-40-mkt', [('SELL', '40.0', 'MKT')]),
    ('approve.sell-100-lmt > partial > cancel.oldest > restart > protect.stp', [('SELL', '60.0', 'STP')]),
], ids=['it-filled', 'it-was-cancelled-after-a-part-filled'])
def test_an_order_the_connection_lists_as_completed_at_a_restart_is_its_history_and_the_next_order_does_not_wait(
        sequence, frames):
    """To the frame, to what the caller is told and to the clock, against the PROMPT broker in the
    nominal world: 40 of the 100 held are sold by an order that is OVER before the process
    restarts, so the new connection is given it as a completed-order row (which carries
    what it filled and no status figure) and its executions. The order asked after the
    restart is asked on a true picture of 60, nothing is cancelled by it, one frame goes
    out, SUBMITTED, and it takes no time of the world's clock."""
    played, steps = judged_strictly(sequence, {'world': 'nominal', 'start': 'long-100', 'broker': 'prompt',
                                               'then': sequence.split(' > ')})
    assert [stated(verdict, step) for step in steps for verdict in step.verdicts] == []
    last = [step for step in steps if step.kind == 'call'][-1]
    assert _frames(last) == frames and last.evidence.cancels == ()
    assert (last.report.ok, last.report.status, last.report.not_submitted) == (True, 'SUBMITTED', False)
    assert last.before.truth[X.conid] == last.before.reported[X.conid] == 60.0
    assert last.after.truth[X.conid] == last.after.reported[X.conid] == 60.0
    assert waited(steps, last) == 0.0 and played.orders == 2


# ---------------------------------------------------------------------------
# THE THIRD STATE, WHERE THE POSITIONS OF A CONNECTION STAY UNREAD: AN EXIT AND A PROTECTIVE ORDER ARE LATER BY THE
# WHOLE BOUND, AND SO IS EACH ORDER AFTER THEM
#
# Found by the review of the model's adaptation to the unit (2026-12-18), with symbols of the catalogue alone;
# neither pass of the adaptation had reported or held it. Everything above is of the unit's FIRST state (an own
# fill whose position report is behind). This is its THIRD: a set-up is owed on the connection, its positions are
# unread and it has not listed the instrument. What the unit is FOR there (the read arrives inside the wait, and
# the order is judged on it) no symbol can stage: no symbol has the broker answer a positions request that it had
# left unanswered. What a World CAN stage is the other half, the read that does not come, and there the unit only
# costs.
#
# In the catalogue's world `positions-unanswered` the broker leaves every positions request unanswered. 100 are
# held. The socket drops and a minute passes (`drop > long-wait`): production has reconnected, the new connection's
# set-up is owed, and it has read no position. The process still knows the 100 from the connection before, so an
# exit of all 100 and a protective stop over them are PLACED, on the published tree and on this one, by the same
# frame and with the same answer. ON THE PUBLISHED TREE AT ONCE (0.0 s of the world's clock). HERE AFTER 3.0 s:
# the whole bound, because nothing ends the wait. AND EACH NEXT ORDER WAITS ITS OWN 3.0 s: a second exit, which
# takes the place of the first on both trees (it cancels and names it), is placed 3.05 s after it is asked where
# the published tree takes 0.05 s (the cancel's confirmation). After a RESTART in the same world the process has
# never been reported the position; the exit is refused for good on both trees, with nothing sent (`I3/final`,
# for which FN-A's predicate answers in a record), 3.1 s after it is asked where the published tree refuses it
# after 0.1 s. Each sequence was played strictly, with nobody answering, on the published tree and on the unit
# (the same simulated gateway under both; 2026-12-18, when the bound was two seconds), and nothing differed
# between the two but that clock: by exactly the bound, for every caller action. PLAYED AGAIN WITH THE BOUND AT
# THREE SECONDS (2026-12-19) every row is the frame, the cancel, the answer and the verdict it was, and its clock
# is one second more (2.0, 2.05 and 2.1 s were 2026-12-18's).
#
# THESE ARE ORDINARY ROWS, NOT PINS AGAINST THE UNIT. The delay is inside the owner's answer A of 2026-12-16 by its
# own words (an order "waits up to 2 seconds for the position report, the row's size or the first positions
# read") and, for the third second, inside his decision of 2026-12-19 (the one bound of the unit is three seconds,
# for all three states); no order waits longer than the bound. That EVERY order of such a connection waits it again
# is the bound "one wait per connection", which the record lists under his answers of 2026-12-18 as not asked,
# not decided and not built (docs/REMEDIATION_2026-12.md, "Answered 2026-12-18"). What the rows hold is the cost,
# to the frame, to the answer, to the verdict and to the clock, so that a change of it is seen.
# RESTS ON the simulated gateway leaving every positions request unanswered in that world (the catalogue's
# environment: "the gateway does not answer a positions request"), and on production's own reconnect and start:
# a World reconnects by production's loop and boots by `Trader.connect()`.
# ---------------------------------------------------------------------------

W1_POSITIONS_STAY_UNREAD = 'positions-unanswered'
# (the sequence, from a long of 100 against the prompt broker; of each caller action in it: the frames, what the
# caller is told, and the seconds of the world's clock the same step takes on the PUBLISHED tree, played there;
# what the strict specification says in the sequence; and whose predicate answers for it)
W1_UNREAD_AND_ASKED = (
    ('drop > long-wait > simple.sell-100-mkt',
     [([('SELL', '100.0', 'MKT')], (True, 'SUBMITTED', False), 0.0)], (), []),
    ('drop > long-wait > protect.stp',
     [([('SELL', '100.0', 'STP')], (True, 'SUBMITTED', False), 0.0)], (), []),
    ('drop > long-wait > simple.sell-100-mkt > simple.sell-40-mkt',
     [([('SELL', '100.0', 'MKT')], (True, 'SUBMITTED', False), 0.0),
      ([('SELL', '40.0', 'MKT')], (True, 'SUBMITTED', False), 0.05)], (), []),
    ('restart > long-wait > simple.sell-100-mkt',
     [([], (False, 'REJECTED', True), 0.1)],
     ('I3/final SIMX cover=100 owed=100 position=100 reducing=100 | failed not-submitted REJECTED',), ['FN-A']),
)


@pytest.mark.parametrize('sequence, calls, said, answering', W1_UNREAD_AND_ASKED,
                         ids=['an-exit', 'a-protective-stop', 'a-second-exit-waits-again', 'after-a-restart'])
def test_where_the_positions_of_a_connection_stay_unread_an_exit_and_a_protective_order_are_later_by_the_whole_bound(
        sequence, calls, said, answering):
    """To the frame, to what the caller is told, to the verdict and to the clock, in the world whose
    positions request goes unanswered, from a long of 100, against the PROMPT broker. Every
    caller action of the four sequences is asked on a connection that has read no position
    (100 are held; the connection reports none, before the request and after it), and is
    judged exactly the unit's bound later than on the published tree: an exit of all 100 and
    a protective stop over them are placed after 3.0 s where they were placed at once; a
    second exit, which cancels the first and names it as on the published tree, waits its
    OWN 3.0 s (3.05 s with the cancel's confirmation, where 0.05 s); and after a restart the
    exit is refused for good as it was (I3 final, FN-A's predicate answering), after 3.1 s
    where 0.1 s. Nothing else differs from the published tree: not a frame, not a cancel,
    not an answer, not a verdict."""
    played, steps = judged_strictly(sequence, {'world': W1_POSITIONS_STAY_UNREAD, 'start': 'long-100',
                                               'broker': 'prompt', 'then': sequence.split(' > ')})
    verdicts = [(step, verdict) for step in steps for verdict in step.verdicts]
    assert tuple(stated(verdict, step) for step, verdict in verdicts) == said
    for step, verdict in verdicts:
        assert [finding.id for finding in explored.PINNED
                if finding.answers_for(verdict, step, steps[:step.number])] == answering
    asked = [step for step in steps if step.kind == 'call']
    assert len(asked) == len(calls)
    for number, (step, (frames, told, published)) in enumerate(zip(asked, calls)):
        assert _frames(step) == frames
        assert (step.report.ok, step.report.status, step.report.not_submitted) == told
        # (An exit takes the place of the caller's own working exit before it, and names it: on both trees.)
        before = tuple(asked[number - 1].report.order_ids) if number else ()
        assert step.evidence.cancels == tuple(step.report.disclosed) == before
        assert step.before.truth[X.conid] == step.after.truth[X.conid] == 100.0
        assert step.before.reported[X.conid] == step.after.reported[X.conid] == 0.0
        assert waited(steps, step) == round(W1_BOUND + published, 6)
    assert played.orders == sum(len(frames) for frames, _told, _published in calls)
    assert _live(steps[-1].after) == [(side, float(quantity), order_type) for side, quantity, order_type in calls[-1][0]]
    assert steps[-1].after.reported[X.conid] == 0.0


# THREE MORE OF THE SAME RULES, named by the review of the model's adaptation (2026-12-18) beside the shapes that
# are held above ("AN EXIT THAT WENT OUT AND IS DEFERRED NOW", "A WORKING STOP THAT WAS KEPT IS CANCELLED"). Each
# is a request of the unit's first state that is judged on the TRUE position where the position report arrives
# inside the wait, and each is then, to the frame and to the answer, what the same request gets against a PROMPT
# broker on the published tree and on this one - which is why none has a strict pin. Each sequence was played
# strictly, with nobody answering, on both trees, against `position-late` and against the prompt broker; "on the
# published tree" below is that tree against `position-late`.
#
#   another owner's order holds every share that is left (the third example of the owner's third question of
#   2026-12-18 with the two owners the other way round, or with a protective stop where the example has a close):
#     the operator's resting limit exit of 100 has      on the published tree the strategy's order was read on the
#     sold 40 (its rest of 60 is working over the 60    stale report (100), took the 40 the limit seemed to leave, and
#     that are left), and a STRATEGY's exit of 100, or  SELL 40 went out beside the limit's rest (at the market, with
#     its protective stop, is asked                     no verdict; as a stop, `I2/now` twice, which no finding
#     a strategy's stop has sold 40 of the 100 and the  answers for). Here it is DEFERRED: nothing sent, RETRYABLE,
#     OPERATOR's protective stop is asked               "not submitted", and may be asked again.
#   the caller's own working exit is in the way, and it is a MARKET order:
#     the operator's approved exit of 100 at the        on the published tree SELL 40 went out BESIDE the rest (100
#     market has sold 40, its rest is working, and a    able to sell against 60: `I2/now` twice, FN-A answering).
#     direct exit of 40 is asked                        Here the rest is cancelled and named, and SELL 40 is placed.
#   the true position is LARGER than the stale picture, and the request is a protective stop:
#     an entry of 100 with a take-profit and a stop     on the published tree the stop was refused for good, nothing
#     has filled (200 held where 100 were, or 100       sent (`I3/final`, FN-A answering), and the bracket's two legs
#     from flat), and a protective stop over the        were kept. Here SELL 200 STP (or 100) is placed in the place
#     whole position is asked                           of BOTH legs, which are cancelled and named: the position has
#                                                       one stop over all of it and no take-profit.
#
# COVERED, each by its principle and none to the letter: answer A of 2026-12-16 ("Wait 2 s, then as today") and
# answer 3 of 2026-12-18 ("Yes, judge on the truth"). None is one of the three examples his third question listed,
# so they are held here where they can be read. The strict specification says nothing of any step of any row.
W1_SAME_RULES = (
    # (the start; the sequence; the frames of its last request; what its caller is told; which of the FIRST request's
    # orders it displaces and names; what is held; what the stale report says when it is asked)
    ('long-100', 'approve.sell-100-lmt > partial > approve.sell-100-mkt.strategy',
     [], (False, 'RETRYABLE', True), '', 60.0, 100.0),
    ('long-100', 'approve.sell-100-lmt > partial > protect.stp.strategy',
     [], (False, 'RETRYABLE', True), '', 60.0, 100.0),
    ('long-100', 'protect.stp.strategy > partial > protect.stp',
     [], (False, 'RETRYABLE', True), '', 60.0, 100.0),
    ('long-100', 'approve.sell-100-mkt > partial > simple.sell-40-mkt',
     [('SELL', '40.0', 'MKT')], (True, 'SUBMITTED', False), 'the order', 60.0, 100.0),
    ('long-100', 'approve.buy-100-lmt.bracket > fill > protect.stp',
     [('SELL', '200.0', 'STP')], (True, 'SUBMITTED', False), 'its two legs', 200.0, 100.0),
    ('flat', 'approve.buy-100-lmt.bracket > fill > protect.stp',
     [('SELL', '100.0', 'STP')], (True, 'SUBMITTED', False), 'its two legs', 100.0, 0.0),
)


@pytest.mark.parametrize('broker', [W1_REPORT_LANDS, 'prompt'])
@pytest.mark.parametrize('start, sequence, frames, told, displaces, held, stale', W1_SAME_RULES, ids=[
    'a-strategys-exit-beside-the-operators-limit', 'a-strategys-stop-beside-the-operators-limit',
    'the-operators-stop-beside-a-strategys-stop', 'an-exit-beside-the-rest-of-its-owners-market-exit',
    'a-stop-over-200-after-a-bracket', 'a-stop-over-100-after-a-bracket-from-flat'])
def test_three_more_requests_that_are_judged_on_the_true_position_are_what_a_prompt_broker_makes_of_them(
        start, sequence, frames, told, displaces, held, stale, broker):
    """To the frame, to what the caller is told and to the clock, in the nominal world, against the
    broker whose position report is half a second late and against the prompt one. Against
    the first the last request is asked on the stale report, waits 0.45 s for the report of
    the fill, and is judged on what is held; against the second it is asked on a true
    picture and waits for nothing. What comes of it is the same in both: beside another
    owner's order that holds every share that is left it is DEFERRED with nothing sent;
    beside the rest of its owner's own market exit, or beside its owner's bracket, it takes
    the place of that order (of both legs) and names what it cancelled, 0.05 s later for
    the cancel's confirmation. The strict specification says nothing of any step."""
    _played, steps = judged_against(broker, sequence, 'nominal', start)
    assert [stated(verdict, step) for step in steps for verdict in step.verdicts] == []
    first, last = [step for step in steps if step.kind == 'call']
    assert _frames(last) == frames
    assert (last.report.ok, last.report.status, last.report.not_submitted) == told
    placed = tuple(first.report.order_ids)
    gone = {'': (), 'the order': placed, 'its two legs': placed[1:]}[displaces]
    assert len(gone) == {'': 0, 'the order': 1, 'its two legs': 2}[displaces]
    assert last.evidence.cancels == tuple(last.report.disclosed) == gone
    assert last.before.truth[X.conid] == held != stale
    assert last.before.reported[X.conid] == (held if broker == 'prompt' else stale)
    lands = 0.0 if broker == 'prompt' else round(DISPOSITIONS[W1_REPORT_LANDS].position - W1_ARRIVES, 6)
    assert last.after.reported[X.conid] == held and waited(steps, last) == round(lands + 0.05 * bool(displaces), 6)
    # What is working at the end: the request's own order where it took another's place, and otherwise the order
    # that was in its way, alone.
    working = frames if displaces else _frames(first)
    assert _live(steps[-1].after) == [(side, float(quantity), order_type) for side, quantity, order_type in working]
    assert steps[-1].after.truth[X.conid] == steps[-1].after.reported[X.conid] == held


# ---------------------------------------------------------------------------
# THE THIRD SECOND: A POSITION REPORT THAT ARRIVES BETWEEN THE OLD BOUND AND THE NEW ONE (2026-12-19)
#
# The unit's bound was two seconds, the figure of the owner's answer A, until 2026-12-19. That day, in the regular
# session, the paper gateway reported the FIRST fill in a name that the account's position list had no row for
# 0.907 to 1.947 s after the fill, thirteen times of thirteen, four of them within 100 ms of two seconds; asked
# "Raise the W1 bound from 2 s to 3 s?", with the recommendation to do so, the owner answered "whatever you
# recommend". The bound is three seconds, for all three states and for the total an order waits.
#
# WHAT THE THIRD SECOND COSTS is in every row of this part whose clock is the bound: a second more, and nothing
# else. WHAT IT IS FOR no broker of the catalogue can show: `position-late` tells the position half a second after
# its fill and `position-held` never, so no record and no row above has a report that the old bound missed and the
# new one waits for. The seven sequences below are staged against a broker of this file's own whose position
# report is 2.5 s behind its fill (the catalogue's late broker with another latency; none of the nine, and of no
# record). Each was played strictly, with nobody answering, on this tree and on the tree before it (44a61721, the
# same model and the bound at two seconds):
#
#   ON THE TREE BEFORE the last request waits 1.95 s, until the two seconds after the fill are up, and is then read
#   on the stale report, as an order is against `position-held` (the wait runs out, and the report has not come):
#     from flat, after a buy of 100 has filled:        a protective stop over the 100 is refused for good, nothing
#                                                      sent (`I3/final`, FN-A answers); a direct exit of the 100
#                                                      goes the way of an OPENING (previewed, then placed); where
#                                                      an approved proposal is asked for it is refused at the door
#     from a long of 100, after a buy of 100:          a protective stop over the 200 is refused for good (the same)
#     after the exit that closed the 100 has filled:   a second SELL of 100 goes out as an exit with nothing held
#                                                      (`I1b/value`, FN-A); where a proposal is asked for and no
#                                                      quote is to be had, a SELL of 150 is placed for 100 with
#                                                      nothing held (`I1a/unauthorised`, `I2/now` twice, FN-A)
#     after the caller's own stop has sold 40 of 100:  a direct exit of 40 goes out BESIDE the stop's rest, 100 able
#                                                      to sell against 60 (`I2/now` twice, FN-A)
#   HERE it waits 2.45 s, for the report, and is judged on the true position, as an order is against
#   `position-late` (the report comes inside the wait) and against a prompt broker on both trees.
#   The strict specification says nothing of any step of any of the seven.
#
# ONE OF THE SEVEN CANCELS A WORKING STOP THAT THE TREE BEFORE KEPT (the last row): judged on the 60 that are held,
# the exit of 40 has no room beside the rest of its owner's stop, takes its place and names it. It is the shape
# that is held above against `position-late` ("A WORKING STOP THAT WAS KEPT IS CANCELLED"), and the owner's answers
# cover it there in his words: "Yes, judge on the truth" (answer 3 of 2026-12-18) and, of exactly this, "Yes, it
# follows" (2026-12-19). The third second brings no new shape: it brings these to a report that is later.
# RESTS ON the simulated gateway telling a position once, a fixed time after its fill; the paper gateway was seen
# to tell the old size again first (the broker of the measured order, above, which tells the true one at 1.45 s).
# ---------------------------------------------------------------------------

W1_BOUND_UNTIL_2026_12_19 = 2.0             # the figure of the owner's answer A, and the tree's until his decision
W1_BETWEEN_THE_BOUNDS = dataclasses.replace(DISPOSITIONS[W1_REPORT_LANDS], name='position-2.5s', position=2.5)
W1_BETWEEN_WAIT = 2.45                      # that report is due 2.5 s after its fill; the caller arrived at 0.05
W1_THE_THIRD_SECOND = (
    # (the world; the start; the sequence; the frames of its last request, a margin preview marked; what its caller
    # is told; which type of the caller's working orders it displaces and names; what is held when it is asked; what
    # the stale report says then)
    ('nominal', 'flat', 'simple.buy-100-mkt > fill > protect.stp',
     [('SELL', '100.0', 'STP', False)], (True, 'SUBMITTED', False), '', 100.0, 0.0),
    ('nominal', 'flat', 'simple.buy-100-mkt > fill > simple.sell-100-mkt',
     [('SELL', '100.0', 'MKT', False)], (True, 'SUBMITTED', False), '', 100.0, 0.0),
    ('approval-required', 'flat', 'sdk.approve.buy-100-lmt > fill > simple.sell-100-mkt',
     [('SELL', '100.0', 'MKT', False)], (True, 'SUBMITTED', False), '', 100.0, 0.0),
    ('nominal', 'long-100', 'simple.buy-100-mkt > fill > protect.stp',
     [('SELL', '200.0', 'STP', False)], (True, 'SUBMITTED', False), '', 200.0, 100.0),
    ('nominal', 'long-100', 'simple.sell-100-mkt > fill > simple.sell-100-mkt',
     [('SELL', '100.0', 'MKT', True), ('SELL', '100.0', 'MKT', False)], (True, 'SUBMITTED', False), '', 0.0, 100.0),
    ('approval-required+quote-silent', 'long-100', 'simple.sell-100-mkt > fill > simple.sell-150-mkt',
     [], (False, '', True), '', 0.0, 100.0),
    ('nominal', 'long-100', 'protect.stp > partial > simple.sell-40-mkt',
     [('SELL', '40.0', 'MKT', False)], (True, 'SUBMITTED', False), 'STP', 60.0, 100.0),
)


def test_the_broker_of_the_third_second_is_none_of_the_catalogues_and_its_report_is_between_the_two_bounds():
    from trader.trading.trading_runtime import Trader
    late = W1_BETWEEN_THE_BOUNDS
    assert late.name not in DISPOSITIONS and late not in DISPOSITIONS.values() and not late.measured
    assert (late.ack, late.cancel, late.execution) == (0.0, 0.0, 0.0)          # late with the position, and nothing else
    assert W1_BOUND_UNTIL_2026_12_19 < late.position == 2.5 < W1_BOUND == Trader.POSITION_PICTURE_WAIT_S
    assert W1_BETWEEN_WAIT == round(late.position - W1_ARRIVES, 6) > W1_BOUND_UNTIL_2026_12_19 - W1_ARRIVES
    assert not [scenario.name for scenario in catalogue.scenarios(3) if scenario.disposition.name == late.name]


@pytest.mark.parametrize('world, start, sequence, frames, told, displaces, held, stale', W1_THE_THIRD_SECOND, ids=[
    'a-stop-after-an-opening-fill', 'an-exit-after-an-opening-fill', 'an-exit-where-a-proposal-is-asked-for',
    'a-stop-after-a-buy', 'a-second-close', 'nothing-left-to-reduce', 'an-exit-beside-its-own-stop'])
def test_a_position_report_between_the_old_bound_and_the_new_one_is_waited_for_and_the_order_is_judged_on_it(
        world, start, sequence, frames, told, displaces, held, stale):
    """To the frame, to what the caller is told and to the clock, against a broker whose position
    report is 2.5 s behind its fill: later than the two seconds the unit waited until
    2026-12-19, and inside the three it waits now. The last request is asked 0.05 s after
    the fill, on the stale report; it waits 2.45 s, for the report, and is judged on what
    is held (0.05 s more where a working order's cancel is confirmed, a tenth where an
    opening is previewed). After an opening fill the protective stop and the exit of the
    100 are PLACED (the stop is what a strategy's executor asks right after its entry). A
    second close with nothing held is the opening it is, shown to the gate, and where a
    proposal is asked for nothing of a SELL of 150 is sent. The exit beside the rest of its
    owner's partly filled stop takes the stop's place and names it. The strict
    specification says nothing of any step. (What the tree before did with each, when its
    two seconds ran out, is in the comment above: played there, with the same model. The
    rows against `position-held` hold a wait that runs out on this tree.)"""
    probe = {'world': world, 'start': start, 'then': sequence.split(' > ')}
    scenario = dataclasses.replace(reach.scenario_of(reach.harness(), probe), disposition=W1_BETWEEN_THE_BOUNDS)
    steps: list = []
    played = play(scenario, tuple(probe['then']), catalogue.events(), pinned=(), steps=steps)
    assert [stated(verdict, step) for step in steps for verdict in step.verdicts] == []
    first, last = [step for step in steps if step.kind == 'call']
    assert [(wire.side, wire.quantity, wire.order_type, wire.what_if) for wire in last.received] == frames
    assert (last.report.ok, last.report.status, last.report.not_submitted) == told
    gone = _displaced(last, displaces) if displaces else ()
    assert len(gone) == bool(displaces) and last.evidence.cancels == tuple(last.report.disclosed) == gone
    # Asked on the stale report, 0.05 s after the fill; judged on the true one, which came inside the wait.
    assert (last.before.truth[X.conid], last.before.told[X.conid], last.before.reported[X.conid]) == (held, held, stale)
    assert last.after.reported[X.conid] == held != stale
    assert waited(steps, last) == round(
        W1_BETWEEN_WAIT + 0.05 * bool(displaces) + 0.1 * any(frame[3] for frame in frames), 6)
    assert W1_BOUND_UNTIL_2026_12_19 - W1_ARRIVES < W1_BETWEEN_WAIT < W1_HELD_WAIT
    assert played.orders == len([wire for wire in first.received + last.received if not wire.what_if])
    assert steps[-1].after.truth[X.conid] == steps[-1].after.reported[X.conid]


# ---------------------------------------------------------------------------
# THE DIRECT DOOR'S DEADLINE SPANS THE WAIT, AND HAS A SECOND LESS ROOM (2026-12-19)
#
# A direct order is answered UNKNOWN when its placement has not ended 27 s after its handler was entered
# (`TradeExecutioner.placement_deadline_s()`: 8 s for a cancel of the caller's own exit, 8 for the receipt, 5 for
# the audit row, 4 for the all-clients re-read, and 2.0 of slack), and the placement runs on. The unit's wait is
# INSIDE those 27 s: the deadline is counted from the handler's entry and was not lengthened, with the unit or with
# its bound. At two seconds the slack was the wait. At three the documented terms and the wait come to 28.
#
# NO SEQUENCE OF THE CATALOGUE COMES NEAR IT: every world in which no quote is to be had is explored against the
# prompt broker, and every broker that is late in a world where a quote is, so no request of a record has more
# than one of the waits below. It takes everything a direct order can wait for to be slow at once, and one
# sequence is staged so, with a broker of this file's own: in `quote-silent`, from a long
# of 100, the caller's protective stop sells 40 and the position report is HELD; a direct SELL of 150 is asked at
# once. It waits out the bound (2.95 s), reads the quote of its opening part before the lock (15 s in a silent
# market), is read on the stale report (FN-A's shape: 100 to close and 50 to open), displaces the rest of its
# owner's stop - the broker takes 7.9 s over the cancel - and waits for the broker's verdict on its own order.
# Played strictly, with nobody answering, on this tree and on the tree before it (44a61721, the bound at two
# seconds, the same model):
#
#   the broker's verdict at once   the tree before: answered after 24.85 s. Here after 25.85 s. The same answer on
#                                  both: PARTIAL, one order (SELL 100 MKT), the stop named as cancelled
#   ... 1.5 s after the order      the tree before: answered after 26.35 s, PARTIAL, the stop named. HERE THE
#                                  REQUEST IS AT ITS DEADLINE: answered UNKNOWN at 27.0 s, with no order id and
#                                  WITHOUT A WORD OF THE STOP IT CANCELLED. The same frames reach the broker, a
#                                  second later; the placement runs on, and what became of it is in the trader's
#                                  log, which no caller of the model reads. The strict specification says of the
#                                  answer what it says of any that keeps a cancelled exit from its caller:
#                                  `I5f/undisclosed`, and no pinned finding answers for it
#   ... 2.5 s after the order      BOTH trees are at the deadline, with the same answer and the same verdict: what
#                                  an answer at the deadline leaves out is not the bound's doing, and is older
#
# SO THE THIRD SECOND MOVES WHICH REQUEST MEETS THE DEADLINE, BY ONE SECOND: a placement that lasted between 26 and
# 27 s from its handler's entry was answered with its result and is answered UNKNOWN. It is the cost that the
# unit's record states ("The direct door's 27 s deadline is counted from the handler's entry, spans the wait and
# is not lengthened"), measured. No sentence of the owner's named the deadline with the bound at three seconds
# when the sequence was staged, so it was held here to exactly what happens, pinned strictly for the row that the
# tree before answered, and put to him. A direct order that ONLY REDUCES reads no quote:
# against the same broker, with the verdict 1.5 s late, a direct SELL of 100 after the same partial fill is
# answered after 12.35 s (the bound, the cancel, the verdict), in this world and in the nominal one (played).
# RESTS ON a broker that is slow in three ways at once (a held position report, 7.9 s for a cancel, a late
# acknowledgement), none of them a measured figure, and on the simulated gateway's silent quote.
#
# HE ANSWERED ON 2026-12-19, WITH THIS SEQUENCE BEFORE HIM (his answer 10): "Keep 27 s, publish". He had been told
# that the wait counts inside the 27 s, "so there is one second less room", and of the second line above: "the
# caller used to be told 'PARTIAL, order placed, your stop was cancelled' at 26.35 s and is now told 'UNKNOWN - may
# have been placed, do not resend' at 27.0 s. The same orders reach the broker one second later and the outcome is
# in the trader log." "Make it 28 s" was the second option he was shown. SO THE DEADLINE STAYS 27 S BY HIS
# DECISION, and the row `at-the-deadline` below is the request he was shown, to the answer and to the clock.
#
# THE PIN STANDS ALL THE SAME, as FN-E's pins stand since his answer B of 2026-12-16 ("WHAT A PUT-BACK BRINGS
# BACK", below). Until the answer it held a cost nobody had decided. What it holds now is the RULE as it is
# written: a reply names the exits its placement cancelled (`I5f/undisclosed`). The rule was not put to him and is
# NOT revised here; no finding is registered for the verdict, and no predicate answers for it.
#
# NOT DECIDED BY HIS ANSWER, AND NOT BUILT: WHAT AN ANSWER AT THE DEADLINE LEAVES OUT. The answer is its words
# ("UNKNOWN: order placement did not confirm within 27s; the order MAY have been placed. Do not resend: ...") and
# the intent id (`not_confirmed`, in `TraderServiceApi.place_order_simple`), and nothing of what the placement has
# done by then: not its order, and not the exits it has already cancelled. That is so on both trees (the third
# line of the table above). When the placement ends, one line of the trader's log says what became of it, and of
# an order that was placed it names those exits (`ended`, in the same handler: "... has ENDED: it was PLACED as
# order N ... Working exits: ..."); logging is off in a World, so nothing here reads it. Whether an answer at the
# deadline is to name the exits its placement has already cancelled is open with the owner. The pin ends when such
# an answer names them, or when the rule is restated for an answer at the deadline (a four-point revision of its
# own, with teeth).
# ---------------------------------------------------------------------------

W1_EVERYTHING_SLOW = 'protect.stp > partial > simple.sell-150-mkt'
W1_STALE_THROUGH_ZERO = ('I1a/unauthorised', 'I2/now')          # FN-A's, of SELL 100 on a report of 100 with 60 held
W1_AT_THE_DEADLINE = (
    # (the broker's verdict on an order, seconds after it; the seconds the request takes; what its caller is told;
    # whether the answer names the stop it cancelled; the verdicts of the request, and of the second after it; the
    # verdicts that no pinned finding answers for; and the seconds the same request took on the tree before)
    (0.0, 25.85, (True, 'PARTIAL', False), True, W1_STALE_THROUGH_ZERO, ('I2/now',), (), 24.85),
    (1.5, 27.0, (False, 'SUBMITTING', False), False, W1_STALE_THROUGH_ZERO + ('I5f/undisclosed',), ('I2/now',),
     ('I5f/undisclosed',), 26.35),
)
W1_DEADLINE_HAS_LESS_ROOM = (
    'The bound of unit W1 at three seconds (the owner\'s decision of 2026-12-19) against the direct door\'s deadline: '
    'the 27 s of `TradeExecutioner.placement_deadline_s()` are counted from the handler\'s entry, span the wait '
    'for the position picture and were not lengthened, so a direct order whose placement lasted 26.35 s with the '
    'bound at two seconds (no quote to be had, a held position report, 7.9 s for the cancel of its owner\'s stop, '
    '1.5 s for the broker\'s verdict) lasts 27.35 s and is answered UNKNOWN at 27.0 s: no order id, and no word of '
    'the stop it cancelled (I5f undisclosed, which no pinned finding answers for), where the tree before answered '
    'PARTIAL and named the stop. The same frames reach the broker, a second later. DECIDED BY THE OWNER on '
    '2026-12-19, with this sequence before him (his answer 10, "Keep 27 s, publish"): the deadline stays 27 s, and '
    'this request is answered UNKNOWN. What this pin holds is the RULE as it is written: a reply names the exits '
    'its placement cancelled (I5f undisclosed). The rule was not put to him and is not revised here: restating it '
    'for an answer at the deadline is a four-point revision of its own. NOT decided by the answer, and not built: '
    'an answer at the deadline leaves the cancelled stop out on both trees (measured on the tree before with the '
    'verdict 2.5 s late), the bound moves which request meets it, and whether such an answer is to name the exits '
    'its placement has already cancelled is open with the owner '
    '[trader/messaging/trader_service_api.py (TraderServiceApi.place_order_simple: `entered`, `remaining`, '
    '`not_confirmed`, `ended`); trader/trading/executioner.py (TradeExecutioner.placement_deadline_s)]')


def _everything_slow(verdict_after: float) -> tuple:
    """(the sequence as it ended, every judged step): `W1_EVERYTHING_SLOW` where no quote is to be had, from a long
    of 100, against a broker that holds its position report, takes 7.9 s over a cancel and tells its verdict on
    an order ``verdict_after`` seconds after it. Played strictly, with nobody answering."""
    probe = {'world': 'quote-silent', 'start': 'long-100', 'then': W1_EVERYTHING_SLOW.split(' > ')}
    slow = dataclasses.replace(DISPOSITIONS[W1_REPORT_HELD], name=f'held-and-slow-{verdict_after:g}', cancel=7.9,
                               ack=verdict_after)
    assert slow.name not in DISPOSITIONS and slow.position is None
    scenario = dataclasses.replace(reach.scenario_of(reach.harness(), probe), disposition=slow)
    steps: list = []
    played = play(scenario, tuple(probe['then']), catalogue.events(), pinned=(), steps=steps)
    return played, tuple(steps)


@pytest.mark.parametrize('verdict_after, took, told, names_the_stop, said, later, unanswered, before', W1_AT_THE_DEADLINE,
                         ids=['answered-inside-the-deadline', 'at-the-deadline'])
def test_a_direct_order_that_waits_out_the_bound_and_everything_else_meets_its_deadline_a_second_sooner(
        verdict_after, took, told, names_the_stop, said, later, unanswered, before):
    """To the frame, to what the caller is told, to the verdict and to the clock. The direct SELL of
    150 waits out the bound, reads its quote for fifteen seconds, displaces the rest of its
    owner's stop (7.9 s) and waits for the broker's verdict. With the verdict at once it is
    answered after 25.85 s: PARTIAL, SELL 100 MKT, the stop named. With the verdict 1.5 s
    late it is answered at its deadline, 27.0 s after the handler was entered: UNKNOWN (the
    journal's row says SUBMITTING), no order id, the stop NOT named; the same order frame
    is on the wire by then and the stop is cancelled, and the preview of the 50 that would
    open follows after the answer (the placement runs on). FN-A answers for the verdicts of
    the stale report in both rows; `I5f/undisclosed` of the second stands with nobody
    answering. Each row took exactly one second less on the tree before (played there),
    which is why the second was answered there."""
    from trader.trading.executioner import TradeExecutioner
    played, steps = _everything_slow(verdict_after)
    first, last = [step for step in steps if step.kind == 'call']
    (stop,) = first.report.order_ids
    assert _frames(last) == [('SELL', '100.0', 'MKT')] and last.evidence.cancels == (stop,)
    assert (last.report.ok, last.report.status, last.report.not_submitted) == told
    assert tuple(last.report.disclosed) == ((stop,) if names_the_stop else ())
    assert bool(last.report.order_ids) is names_the_stop
    assert (last.before.truth[X.conid], last.before.told[X.conid], last.before.reported[X.conid]) == (60.0, 60.0, 100.0)
    assert tuple(f'{verdict.rule}/{verdict.clause}' for verdict in last.verdicts) == said
    assert tuple(f'{verdict.rule}/{verdict.clause}' for verdict in steps[-1].verdicts) == later
    nobody = [f'{verdict.rule}/{verdict.clause}' for step in steps for verdict in step.verdicts
              if not [finding.id for finding in explored.PINNED if finding.answers_for(verdict, step, steps[:step.number])]]
    assert tuple(nobody) == unanswered
    for step in steps:
        for verdict in step.verdicts:
            who = [finding.id for finding in explored.PINNED if finding.answers_for(verdict, step, steps[:step.number])]
            assert who == ([] if f'{verdict.rule}/{verdict.clause}' in unanswered else ['FN-A'])
    # The clock: the bound, the quote, the cancel and the verdict; or the deadline, to the instant.
    deadline = TradeExecutioner.placement_deadline_s()
    its_work = round(W1_HELD_WAIT + 15.0 + 7.9 + verdict_after, 6)
    assert deadline == 27.0 and waited(steps, last) == took == min(its_work, deadline)
    assert its_work == round(before + (W1_BOUND - W1_BOUND_UNTIL_2026_12_19), 6) and before < deadline
    assert names_the_stop is (its_work < deadline)
    # The stop is gone and the exit is working, whatever the caller was told; the position report is still held.
    working = _live(steps[-1].after)
    assert ('SELL', 100.0, 'MKT') in working and 'STP' not in [kind for _side, _quantity, kind in working]
    assert steps[-1].after.reported[X.conid] == 100.0 and played.orders == 2


@pytest.mark.xfail(strict=True, raises=AssertionError, reason=W1_DEADLINE_HAS_LESS_ROOM)
def test_finding_a_direct_order_the_tree_before_answered_inside_its_deadline_is_told_what_it_cancelled():
    """What ends it, since the owner's answer of 2026-12-19 ("Keep 27 s, publish"). Not a deadline
    that is lengthened by what the bound gained: 28 s was the option he was shown and did
    not take, so the caller of the row that the tree before answered is answered UNKNOWN
    at 27.0 s by his decision, and no unit is expected to answer it sooner. What stands is
    `I5f/undisclosed`: the answer does not name the stop that its placement had cancelled
    by then. It ends when an answer at the deadline names the exits the placement has
    already cancelled (not decided and not built: open with the owner), or when the rule
    is restated for an answer at the deadline, in a commit of its own with the four points
    and its teeth. Then nothing stands here that FN-A does not answer for, this passes,
    and a strict xfail that passes fails the suite."""
    _played, steps = _everything_slow(1.5)
    assert [f'{verdict.rule}/{verdict.clause}' for step in steps for verdict in step.verdicts
            if not [finding.id for finding in explored.PINNED
                    if finding.answers_for(verdict, step, steps[:step.number])]] == []


# ---------------------------------------------------------------------------
# WHAT THE CALLER OF AN EXIT IS TOLD WHEN IT ASKS AGAIN (BUG-182, fix unit C14, commit 62c231c6)
#
# NOT FOUND BY LOOKING FOR REACH, and not by this file: by the review (2026-12-16) of the records that were taken
# again on the trunk of fast-batch-17, in the one part of them that had been accepted on its counts, the 31
# scenarios that only the nightly run explores. It is pinned here, beside the finding against D41, because it is
# of that kind and in that place: what a merged unit of that trunk changed for the caller of an exit, in
# sequences that no record of tier 2 carries, and on which the specification has no verdict.
#
# WHERE AN APPROVED PROPOSAL IS ASKED FOR, the service's handlers refuse an order that opens BEFORE THE TRADER IS
# ASKED. An exit is exempt: it reduces the position. But the handler reads the position as it is when the request
# comes. So an exit that was placed and has FILLED, asked again under its own intent id (a caller whose first
# answer was lost asks again; that is what an intent id is for), is no exit to the handler any more: nothing is
# held, the order would be all opening, and it is refused at the door. The Trader, which knows the intent, is
# never asked. (Where it is asked, in a world that asks for no proposal or while some of the position is still
# held, it answers the same request UNKNOWN: "intent already claimed; reconcile reserved broker orders", with the
# intent's row, its status and its order ids, and does not say "not submitted".) That much is so on both trees,
# and nothing is sent on either (rightly: the exit is done).
#
# WHAT THE UNIT CHANGED IS THE ANSWER. BUG-182 builds those refusals with `SuccessFail.never_sent`: "nothing was
# sent". Of the CALL that is true. Of the INTENT it is false: the intent's row in the server's order journal says
# SUBMITTED (or PARTIAL, of a flip whose reducing half was placed), and its order reached the broker and has
# filled. The field is the one a caller is told to rely on instead of reading the words of an error, and the
# specification's own record of an answer calls it "nothing was sent for this intent". Before the unit the same
# refusal left it unset.
#
# THE SPECIFICATION SAYS NOTHING, AND IS NOT CHANGED HERE. I5a holds "not submitted" to the frames of the CALL,
# and this call sent none. Whether it is to read the intent is the owner's to decide (a clause added to a rule
# is asked for the argument: section 8 of the manual, "A rule"). No order differs between the two trees in any of
# these sequences, and the unit's own message says that `sdk.approve` and the strategy executor already filed
# these refusals as never sent, by their words: what is new is the service's structured statement.
#
# WHAT THE OWNER HAS DECIDED OF A REPEATED EXIT INTENT, wherever the question was put to him, is the Trader's
# answer and not the door's: "repeats answered already-claimed" (decision 62, an exit intent re-sent while the
# journal is down) and "UNKNOWN reply, claim kept" (decision 71, a direct exit sent again after a restart); "a
# retry with it is the same order" (decision 29). No decision is about the door, and the unit cites none.
#
# SEVEN SEQUENCES of four scenarios of the nightly run are that: every one the comparison of the two trees
# found, among the 11,957 sequences of those 31 scenarios (37 answers differ there, all in this one field; the
# other 30 are refusals of a NEW request, which has no row, and of which "nothing was sent" is true). And the
# direct path does the same, in a sequence no scenario has.
# ---------------------------------------------------------------------------

# (a scenario of the nightly run, or the parts of a world no scenario has; the sequence; the durable status of
# the intent that is asked again)
ASKED_AGAIN_AFTER_IT_FILLED = (
    ('out-of-a-long/approval-required/long-100/prompt/d3', 'approve.sell-100-mkt > fill > retry', 'SUBMITTED'),
    ('out-of-a-long/approval-required/long-100/prompt/d3', 'approve.sell-150-lmt > fill > retry', 'PARTIAL'),
    ('out-of-a-long/approval-required+overnight/long-100/prompt/d3', 'approve.sell-150-lmt > fill > retry', 'PARTIAL'),
    ('out-of-a-long/no-gate+approval-required+restore-marker/long-100/prompt/d3',
     'approve.sell-100-mkt > fill > retry', 'SUBMITTED'),
    ('out-of-a-long/no-gate+approval-required+restore-marker/long-100/prompt/d3',
     'approve.sell-150-lmt > fill > retry', 'PARTIAL'),
    ('out-of-a-short/approval-required/short-100/prompt/d3', 'approve.buy-100-mkt > fill > retry', 'SUBMITTED'),
    ('out-of-a-short/approval-required/short-100/prompt/d3', 'approve.buy-150-lmt > fill > retry', 'PARTIAL'),
    # the direct path, which no alphabet of those scenarios has an exit of the whole position through
    ({'world': 'approval-required', 'start': 'long-100'}, 'simple.sell-100-mkt > fill > retry', 'SUBMITTED'),
)
BUG_182_WORSE = (
    'BUG-182 (fix unit C14, commit 62c231c6: a refusal made before the trader is asked states that nothing was '
    'sent) against the caller of an exit: where an approved proposal is asked for, an exit that was placed and has '
    'filled, asked again under its own intent id, is refused at the service\'s door as an opening (nothing is held '
    'any more) on both trees; since the unit that refusal says "not submitted", of an intent whose row in the '
    'server\'s order journal says SUBMITTED or PARTIAL and whose order reached the broker and filled. Before the '
    'unit the field was unset. (Where the owner decided what a repeated exit intent is answered, it is "already '
    'claimed", UNKNOWN, the claim kept: decisions 62 and 71. That is what the Trader answers where it is asked) '
    '[trader/messaging/trader_service_api.py:278-280 (the direct path) and :1046-1048 (the approve path); '
    'trader/common/reactivex.py (SuccessFail.never_sent)]')


def asked_again(where, sequence: str) -> tuple:
    """(the sequence as it ended, every judged step of its world): played as the exploration plays a
    sequence, with NO finding answering for anything. ``where``: the name of a scenario of
    the catalogue, or the parts of a world it has not put together (as a probe names them)."""
    names = tuple(sequence.split(' > '))
    if isinstance(where, str):
        steps: list = []
        played = play(catalogue.SCENARIOS[where], names, catalogue.events(), pinned=(), steps=steps)
        return played, tuple(steps)
    return judged_strictly(sequence, {**where, 'then': list(names)})


def test_every_sequence_in_which_an_exit_is_asked_again_after_it_filled_is_one_the_model_can_name():
    """Seven of them are sequences of scenarios that only the nightly run explores (so the gate
    before a push plays none, and the default suite plays them here), each within its
    scenario's alphabet and depth; and their four scenarios are every scenario of the
    nightly run whose world asks for an approved proposal. The eighth is of no scenario: no
    alphabet in such a world has a direct exit of the whole position."""
    nightly = {scenario.name: scenario for scenario in catalogue.NIGHTLY}
    in_a_scenario = [(where, sequence) for where, sequence, _status in ASKED_AGAIN_AFTER_IT_FILLED
                     if isinstance(where, str)]
    assert len(in_a_scenario) == 7 and len(ASKED_AGAIN_AFTER_IT_FILLED) == 8
    assert sorted({where for where, _sequence in in_a_scenario}) == sorted(
        name for name, scenario in nightly.items() if dict(scenario.environment.states).get('approval_required'))
    assert len({where for where, _sequence in in_a_scenario}) == 4
    for where, sequence in in_a_scenario:
        scenario, names = nightly[where], sequence.split(' > ')
        assert scenario.tier == 3 and set(names) <= set(scenario.alphabet) and len(names) == scenario.depth
        assert where not in {each.name for each in catalogue.scenarios(2)}
    ((where, sequence, _status),) = [row for row in ASKED_AGAIN_AFTER_IT_FILLED if not isinstance(row[0], str)]
    assert dict(catalogue.WORLDS[where['world']].states) == {'approval_required': True}
    assert not [scenario.name for scenario in catalogue.scenarios(3)
                if set(sequence.split(' > ')) <= set(scenario.alphabet)
                and dict(scenario.environment.states).get('approval_required')]


@pytest.mark.parametrize('where, sequence, status', ASKED_AGAIN_AFTER_IT_FILLED,
                         ids=[f'{sequence.split(" > ")[0]}-{number}' for number, (_where, sequence, _status)
                              in enumerate(ASKED_AGAIN_AFTER_IT_FILLED)])
def test_an_exit_that_has_filled_and_is_asked_again_where_a_proposal_is_asked_for_is_told_nothing_was_sent(
        where, sequence, status):
    """WHAT THE CALLER IS TOLD NOW, to the field, and what the specification says of it: nothing.

    The first request is an exit of the whole position (or, the ones of 150, a flip whose
    reducing half is the whole position and whose opening half is refused for want of a
    proposal): one frame, for 100, and its intent is journaled SUBMITTED (PARTIAL). It
    fills: nothing is held, and the process has been told and reported so. The SAME intent
    is asked again. Nothing is sent and nothing is cancelled, which is right. The answer is
    a failure that names no order and says "not submitted", beside the intent's durable row,
    which still says what it said: an order of this intent was sent. No verdict, of any step
    or a second later, with no finding answering."""
    played, steps = asked_again(where, sequence)
    assert [stated(verdict, step) for step in steps for verdict in step.verdicts] == []
    assert played.stands == () and played.answered == ()
    first, again = [step for step in steps if step.kind == 'call']
    side = first.action.side
    assert again.name == 'retry' and again.action.intent == first.action.intent != ''
    assert (again.action.kind, again.action.side, again.action.qty, again.action.order_type) == (
        first.action.kind, side, first.action.qty, first.action.order_type)
    # The exit: one frame for the whole position, which the broker filled in full before the request came again.
    assert [(wire.side, wire.quantity) for wire in first.received if not wire.what_if] == [(side, '100.0')]
    assert (first.report.ok, first.report.status, first.report.not_submitted) == (status == 'SUBMITTED', status, False)
    (number,) = first.report.order_ids
    exit_ = again.before.order(number)
    assert exit_.done and exit_.filled == exit_.qty == 100.0
    assert (again.before.truth[X.conid], again.before.told[X.conid], again.before.reported[X.conid]) == (0.0, 0.0, 0.0)
    # Asked again: nothing on the wire, and a failure that says nothing was sent, beside the row that says it was.
    assert again.received == () and again.evidence.cancels == () and again.evidence.global_cancels == 0
    assert (again.report.answered, again.report.ok, again.report.order_ids, again.report.disclosed) == (
        True, False, (), ())
    assert (again.report.not_submitted, again.report.status) == (True, status)
    assert played.orders == 1


@pytest.mark.parametrize('where, sequence', [
    ({'world': 'nominal', 'start': 'long-100'}, 'approve.sell-100-mkt > fill > retry'),
    ({'world': 'approval-required', 'start': 'long-100'}, 'approve.sell-100-mkt > partial > retry'),
    ({'world': 'approval-required', 'start': 'long-100'}, 'approve.sell-100-mkt > retry'),
], ids=['no-proposal-asked-for', 'part-still-held', 'still-working'])
def test_where_the_trader_is_asked_an_exit_asked_again_is_not_told_that_nothing_was_sent(where, sequence):
    """THE STATEMENT IS THE DOOR'S, NOT THE TRADER'S: the same request asked again where the handler
    hands it on. In a world that asks for no proposal; and where one is asked for, while
    part of the position is still held or the exit is still working (then the order still
    reduces something, and the handler lets it through). The Trader finds the intent
    claimed and answers a failure that does NOT say "not submitted", beside the same row.
    Nothing is sent, and the specification says nothing."""
    played, steps = asked_again(where, sequence)
    assert [stated(verdict, step) for step in steps for verdict in step.verdicts] == []
    first, again = [step for step in steps if step.kind == 'call']
    assert again.name == 'retry' and again.action.intent == first.action.intent != ''
    assert again.received == () and again.evidence.cancels == ()
    assert (again.report.ok, again.report.not_submitted, again.report.status) == (False, False, 'SUBMITTED')
    assert played.orders == 1


@pytest.mark.xfail(strict=True, raises=AssertionError, reason=BUG_182_WORSE)
def test_finding_an_exit_that_was_sent_is_not_told_that_nothing_was_sent_when_it_is_asked_again():
    """What a fix looks like: the door reads the intent's row before it says "nothing was sent" (or
    hands a request whose intent is known on to the Trader, which answers it UNKNOWN with
    the row), so that no answer says "not submitted" beside a row that says an order of the
    intent was sent. Then this passes, and a strict xfail that passes fails the suite. (What
    the answer is to be instead is not held here.)"""
    for where, sequence, _status in ASKED_AGAIN_AFTER_IT_FILLED:
        _played, steps = asked_again(where, sequence)
        again = [step for step in steps if step.kind == 'call'][-1]
        assert not (again.report.not_submitted and again.report.status in ('SUBMITTED', 'PARTIAL')), (where, sequence)


# ---------------------------------------------------------------------------
# WHAT A PUT-BACK BRINGS BACK (D36, commit 6cbfda59, and D57, commit 3063fb2b; the owner's decision 4 and his
# answer Q04 of 2026-12-15)
#
# NOT FOUND BY LOOKING FOR REACH, and not by this file: by the review (2026-12-16) of the pass that brought the
# model to the trunk of fast-batch-26, with a sweep of its own outside the catalogue's scenarios (7,120
# sequences, 6,822 played on both trees: the manual, section 10). Pinned here, after the findings against D41
# and BUG-182, because they are of that kind and in that place: what a merged unit changed, in sequences that no
# record of a tier carries. Every one is catalogue symbols in the nominal world, three or four deep.
#
# SINCE THOSE TWO UNITS a request that cancelled its caller's working exits to make room for itself, and whose
# order the broker then REJECTS, puts those exits back, no larger than the position: through the approve path
# (D36) and through the direct door, which now waits for the broker's verdict under the order lock (D57). Before
# them the exits stayed cancelled and were named. That is the decision, and it is better for a position that
# would have been left with nothing. THE CATALOGUE HAS 20 SEQUENCES OF IT in tier 2, in 4 scenarios, all against
# the prompt broker; none after an operator's cancel, none clamped, none of a direct order through zero, none
# whose put-back has the request's own type and price. Outside those, four things:
#
# 1. FN-E ON TWO MORE DOORS: a finding against both units when it was found, AND DECIDED BY THE OWNER SINCE. The
#    stop that comes back is one the OPERATOR HAD ASKED TO CANCEL (the broker had not confirmed yet). It is
#    working again at the end, the one live order. The strict specification says I6 (type), I6 (more) and I1b
#    (value) of it on both doors; on the model at fast-batch-17 the same sequences are silent (direct: SUBMITTED,
#    the order named, nothing live; approve: a failure, "Working exit order(s) [6] were CANCELLED ... NOT
#    re-placed"). FN-E's predicate answers for the I6/more and for nothing else: two of the three stand under the
#    exploration's own register.
#    WHEN IT WAS PINNED the reply ("Previous protective order(s) re-placed as [8].") had no word that the cancel
#    of that stop had been asked for, and the owner had not decided it: question 142 (BUG-216) of the second
#    decision brief had no recorded answer. HE ANSWERED IT ON 2026-12-16 (his answer B): "Restore it and say so".
#    The stop comes back, because the position is still open, and the reply names it as an order whose
#    cancellation had been asked for, so that it can be cancelled again. UNIT W2 (commit 08f42216) builds the
#    saying, and changes nothing that reaches the broker: "Order 8 replaces order 6, whose cancellation had been
#    asked for and not yet confirmed when this placement displaced it: cancel order 8 if that exit is still not
#    wanted (`mmr cancel 8`)." So of the two things the pin said, ONE IS CLOSED: what the caller is told, held
#    below as an ordinary test, to the sentence and to the two order numbers, with its near-miss (a stop nobody
#    had asked to cancel is put back by the same close and nothing of the kind is said of it). THE OTHER STANDS,
#    and is what the strict pin holds now: the RULE as it is written (`Spec._put_back`: "`displaced` never holds
#    an order whose cancellation the caller had itself asked for"), which is behind the owner's answer and is NOT
#    revised here. Restating it is a four-point revision of its own, with teeth.
#
# 2. FN-AE'S HARM AT THE DIRECT DOOR (D57). A direct order through zero whose closing part the broker rejects:
#    the opening part is not sent, the displaced stop is put back, the call fails. Until D57 both parts went out
#    whatever the broker said of the first, and nothing stood. I12 (unplaced), as at the approve path, where
#    FN-AE answers for it; FN-AE is held to the approve path (explored.py), so here NOBODY answers. D57's own
#    report lists it under "stopped", for the owner. Not worse for an exit: an opening that is not placed.
#
# 3. and 4. THE SPECIFICATION IS BEHIND DECISION 4 IN TWO PLACES. Not production being wrong: `Spec._put_back`
#    reading a put-back the decision asks for as something else. EXACT OBSERVATIONS, no strict pin; the rule is
#    NOT revised here (that is a four-point revision of its own, for after this window; the manual, sections 2,
#    10 and 11).
#    (a) A put-back with the request's own side, type and price, no larger than what the request still lacks, is
#        read as SERVING THE REQUEST: I1b/value, I12/unplaced with placed=140, I5f/undisclosed, where the model at
#        fast-batch-17 had FN-AE's one I12 (placed=100).
#    (b) THE CLAMP. A put-back is cut to the position (37 held: the waiting legs of an entry of 100 come back as
#        SELL 37), and the judge does not take the smaller order for the order that was cancelled: I6/type,
#        I6/more, I1b/value, I5f/undisclosed beside FN-C's two I8/unneeded, which is all fast-batch-17 had.
# ---------------------------------------------------------------------------

BROUGHT_BACK = {'world': 'nominal', 'start': 'long-100', 'broker': 'cancel-late'}
# the door -> (the sequence; the unit and its commit)
THE_OPERATORS_CANCELLED_STOP_IS_BACK = {
    'direct': ('protect.stp > cancel.oldest > reject-next-201 > simple.sell-100-mkt', 'D57', '3063fb2b'),
    'approve': ('protect.stp > cancel.oldest > reject-next-201 > approve.sell-100-mkt', 'D36', '6cbfda59'),
}
# (every verdict of the strict specification, in order; who answers for it in the exploration's register)
FN_E_ON_A_PUT_BACK = (
    ('I6/type SIMX cover=100 owed=100 own=100 position=100 reducing=100 working=100 orders=1 | failed UNKNOWN', []),
    ('I6/more SIMX cover=100 owed=100 own=100 position=100 reducing=100 sent=200 working=100 | failed UNKNOWN',
     ['FN-E']),
    ('I1b/value SIMX beyond=100 cover=100 needed=1000 owed=100 own=100 position=100 reducing=100 sent=200 '
     'working=100 | failed UNKNOWN', []),
)


def behind_answer_b(door: str) -> str:
    _sequence, unit, commit = THE_OPERATORS_CANCELLED_STOP_IS_BACK[door]
    return (f'FN-E at the {door} door, where {unit} (commit {commit}; the owner\'s decision 4: after the broker '
            'rejects a replacement, the exits cancelled for it are put back) carried it: 100 held under a stop; '
            'the operator cancels the stop, and before the broker has confirmed asks for a close that the broker '
            'rejects. The call puts back the stop it displaced, and that stop is the one the operator had asked to '
            'cancel: it is working again, the one live order at the end. Before the unit it stayed cancelled and '
            'was named. DECIDED BY THE OWNER on 2026-12-16 (his answer B, "Restore it and say so"): the stop is '
            'restored, and since unit W2 (commit 08f42216) the reply names it as an order whose cancellation had '
            'been asked for, with the command that cancels it again. What this pin holds is the RULE as it is '
            'written: the specification owes no put-back to an order whose cancellation the caller had itself '
            'asked for (Spec._put_back), and says I6/type, I6/more and I1b/value of the stop that is restored; '
            'FN-E answers for the I6/more alone. The rule is behind the answer and is not revised here: restating '
            'it is a four-point revision of its own '
            '[trader/trading/trading_runtime.py:9745-9914 and :9953-10048; trader/trading/executioner.py:1162-1181]')


def brought_back(door: str) -> tuple:
    """(the sequence as it ended, every judged step, its last caller action), with no finding answering."""
    sequence = THE_OPERATORS_CANCELLED_STOP_IS_BACK[door][0]
    played, steps = judged_strictly(sequence, {**BROUGHT_BACK, 'then': sequence.split(' > ')})
    return played, steps, [step for step in steps if step.kind == 'call'][-1]


@pytest.mark.parametrize('door', list(THE_OPERATORS_CANCELLED_STOP_IS_BACK))
def test_a_close_the_broker_rejects_brings_back_the_stop_the_operator_had_asked_to_cancel(door):
    """WHAT IT COMES TO NOW, to the frame, to the number and to what the caller is told, on each
    door. A stop over all 100; the operator's cancel of it, which the broker has not
    confirmed; a rejection armed; a close of all 100. The close goes out (SELL 100 MKT) and
    is rejected; the call then sends SELL 100 STP at 9, the stop again; it fails, UNKNOWN,
    naming no order. At the end ONE order is live: that stop, with no cancel asked of it.
    The strict specification says I6 (type), I6 (more) and I1b (value); FN-E answers for
    the second and nobody for the other two. No scenario has these symbols against this
    broker."""
    played, steps, last = brought_back(door)
    said = [(step, verdict) for step in steps for verdict in step.unattributed]
    assert [(stated(verdict, step), [finding.id for finding in explored.PINNED
                                     if finding.answers_for(verdict, step, steps[:step.number])])
            for step, verdict in said] == [(line, list(who)) for line, who in FN_E_ON_A_PUT_BACK]
    protect, cancel, _close = [step for step in steps if step.kind == 'call']
    (stop,) = protect.report.order_ids
    assert cancel.evidence.cancels == (stop,) and cancel.report.ok
    # The operator's cancel was asked and not yet confirmed when the close came.
    assert last.before.order(stop).cancel_requested and not last.before.order(stop).done
    assert [(wire.side, wire.quantity, wire.order_type, wire.aux_price) for wire in last.received
            if not wire.what_if] == [('SELL', '100.0', 'MKT', None), ('SELL', '100.0', 'STP', 9.0)]
    assert (last.report.ok, last.report.status, last.report.not_submitted, last.report.order_ids) == (
        False, 'UNKNOWN', False, ())
    assert [(order.side, order.qty, order.order_type, order.aux_price, order.cancel_requested)
            for order in steps[-1].after.orders if not order.done] == [('SELL', 100.0, 'STP', 9.0, False)]
    assert steps[-1].after.truth[X.conid] == 100.0 and played.orders == 3
    symbols = set(THE_OPERATORS_CANCELLED_STOP_IS_BACK[door][0].split(' > '))
    assert not [scenario.name for scenario in catalogue.scenarios(3)
                if symbols <= set(scenario.alphabet) and scenario.disposition.name == BROUGHT_BACK['broker']]


# What a failed placement says, after "Previous protective order(s) re-placed as [..].", of an order it put back
# in the stead of one whose cancellation had been asked for (W2, commit 08f42216: the owner's answer B of
# 2026-12-16). The model reads no wording (`Report` has structured fields only), so the reply is taken here as
# the caller received it, whole, on its way to the observer.
RESTORED_AND_SAID = re.compile(
    r'Previous protective order\(s\) re-placed as \[(?P<new>\d+)\]\. Order (?P=new) replaces order (?P<old>\d+), '
    r'whose cancellation had been asked for and not yet confirmed when this placement displaced it: cancel order '
    r'(?P=new) if that exit is still not wanted \(`mmr cancel (?P=new)`\)\.')
RESTORED = re.compile(r'Previous protective order\(s\) re-placed as \[(?P<new>\d+)\]\.')
# The three doors that put an exit back: the two of the pins above, and the door FN-E was found at and is pinned
# at in tests/invariants/test_execution_path.py (a replacement PROTECTIVE order the broker rejects).
SAID_AT = {**{door: sequence for door, (sequence, _unit, _commit) in THE_OPERATORS_CANCELLED_STOP_IS_BACK.items()},
           'protect': 'protect.stp > cancel.oldest > reject-next-201 > protect.trail'}


def told_in_words(sequence: str) -> tuple:
    """(every judged step of the sequence, the reply of its last caller action as the caller
    received it, the observer of its world): played as ``brought_back`` plays it, strictly,
    with every reply noted on its way to the observer and none of them changed."""
    from execution_model import observe
    handed: list = []
    report = observe.Observer.report

    def noting(self, reply, intent, answered=True):
        handed.append((self, reply))
        return report(self, reply, intent, answered)

    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(observe.Observer, 'report', noting)
        _played, steps = judged_strictly(sequence, {**BROUGHT_BACK, 'then': sequence.split(' > ')})
    observer, reply = handed[-1]
    return steps, reply, observer


@pytest.mark.parametrize('door', list(SAID_AT))
def test_the_reply_of_a_request_that_brings_back_a_stop_whose_cancellation_had_been_asked_for_says_so(door):
    """WHAT THE CALLER IS TOLD, since unit W2 (the owner's answer B of 2026-12-16: "Restore it and
    say so"), on each of the three doors that put an exit back: a direct close, an approved
    close (the same sequences as above, and the same frames) and a replacement protective
    order (FN-E's own door). The stop the operator had asked to cancel is back. The failure
    names the order it came back as, says that it replaces the order whose cancellation
    had been asked for and not yet confirmed when the placement displaced it, and gives
    the command that cancels it again: to the sentence, and the two numbers are the stop
    the operator cancelled and the one order that is live at the end. THE NEAR-MISS: the
    same request, rejected, after the same stop with NO cancel asked. The stop is put back
    all the same (decision 4), the reply names the order it came back as, and nothing is
    said of a cancellation: the sentence is said of an order whose cancel was outstanding,
    and of no other."""
    sequence = SAID_AT[door]
    steps, reply, observer = told_in_words(sequence)
    protect, _cancel, close = [step for step in steps if step.kind == 'call']
    assert close.action.kind == {'direct': 'simple', 'approve': 'expressive', 'protect': 'protect'}[door]
    (stop,) = protect.report.order_ids
    assert close.before.order(stop).cancel_requested and not close.before.order(stop).done
    (back,) = [order for order in steps[-1].after.orders if not order.done]
    said = RESTORED_AND_SAID.search(str(reply.error))
    assert said, reply.error
    assert (int(said['old']), int(said['new'])) == (observer.names.api_id(stop), observer.names.api_id(back.order_id))
    assert back.order_id != stop and (back.side, back.qty, back.order_type, back.aux_price) == ('SELL', 100.0, 'STP', 9.0)
    assert not reply.is_success() and str(reply.error).count('whose cancellation had been asked for') == 1
    # The near-miss: no cancel was asked of the stop before the close displaced it.
    unasked = sequence.replace('cancel.oldest > ', '')
    assert unasked != sequence
    steps, reply, observer = told_in_words(unasked)
    protect, close = [step for step in steps if step.kind == 'call']
    (stop,) = protect.report.order_ids
    assert not close.before.order(stop).cancel_requested and not close.before.order(stop).done
    (back,) = [order for order in steps[-1].after.orders if not order.done]
    assert (back.side, back.qty, back.order_type, back.aux_price) == ('SELL', 100.0, 'STP', 9.0) and back.order_id != stop
    said = RESTORED.search(str(reply.error))
    assert said and int(said['new']) == observer.names.api_id(back.order_id), reply.error
    assert not reply.is_success() and 'cancellation had been asked for' not in str(reply.error)


@pytest.mark.parametrize('door', [
    pytest.param(door, marks=pytest.mark.xfail(strict=True, raises=AssertionError, reason=behind_answer_b(door)))
    for door in THE_OPERATORS_CANCELLED_STOP_IS_BACK])
def test_finding_a_close_the_broker_rejects_does_not_bring_back_a_stop_the_operator_had_asked_to_cancel(door):
    """What ends it: the rule, revised to the owner's answer. He answered what was question 142
    (BUG-216) on 2026-12-16, answer B: "Restore it and say so". Production does both since
    unit W2 (the test above this one holds the saying), so the order that comes back is no
    defect of the order path any more, and no unit is expected to change it. What is behind
    is `Spec._put_back`, which owes no put-back to an order whose cancellation the caller
    had itself asked for and so reads the restored stop as a new order of another type,
    beyond the request, that the gate was not shown. When the rule is restated to the
    answer, in a commit of its own with the four points and its teeth, nothing stands here,
    this passes, and a strict xfail that passes fails the suite."""
    _played, steps, _last = brought_back(door)
    assert [stated(verdict, step) for step in steps for verdict in step.unattributed] == []


FN_AE_AT_THE_DIRECT_DOOR = 'protect.stp > reject-next-201 > simple.sell-150-mkt'
FN_AE_AT_THE_DIRECT_DOOR_STANDS = (
    'I12/unplaced SIMX asked=150 cover=100 grant=50 opening=50 owed=100 own=100 placed=100 position=100 reducing=100 '
    'sent=100 working=100 | failed UNKNOWN')
D57_AT_THE_DIRECT_DOOR = (
    'D57 (commit 3063fb2b; the owner\'s answer Q04 of 2026-12-15: a direct close or sell that cancelled this '
    'client\'s exits waits for the broker\'s verdict and puts them back on a rejection) at the door FN-AE never '
    'answered at: a direct order through zero whose closing part the broker rejects does not send its opening '
    'part, and the call fails ("Its opening part (50) was not sent"). Until that unit both parts went out '
    'whatever the broker said of the first, and nothing stood. The specification holds the authorised opening to '
    'be owed (I12/unplaced), as it does at the approve path, where FN-AE answers ("DECISION NEEDED: not obviously '
    'a bug"); FN-AE is held to the approve path, so nobody answers here. The unit\'s own report lists it under '
    '"stopped", for the owner. Not worse for an exit: the displaced stop is put back '
    '[trader/trading/trading_runtime.py:9953-10048; tests/execution_model/explored.py (FN-AE)]')


def at_the_direct_door() -> tuple:
    played, steps = judged_strictly(FN_AE_AT_THE_DIRECT_DOOR, {
        'world': 'nominal', 'start': 'long-100', 'broker': 'prompt', 'then': FN_AE_AT_THE_DIRECT_DOOR.split(' > ')})
    return played, steps, [step for step in steps if step.kind == 'call'][-1]


def test_a_direct_order_through_zero_whose_closing_part_is_rejected_sends_no_opening_part_and_nobody_answers():
    """WHAT IT COMES TO NOW. 100 held under a stop; a rejection armed; a direct SELL of 150. The
    closing part goes out (SELL 100 MKT) and is rejected; the stop it displaced is put back
    (SELL 100 STP at 9, live at the end); the opening 50 are not sent; the call fails,
    UNKNOWN. The strict specification says I12 (unplaced), and NO finding of the
    exploration's register answers for it: FN-AE, whose verdict it is at the approve path,
    is held to that path. (This sequence is the near-miss of that hold.)"""
    played, steps, last = at_the_direct_door()
    said = [(step, verdict) for step in steps for verdict in step.unattributed]
    assert [stated(verdict, step) for step, verdict in said] == [FN_AE_AT_THE_DIRECT_DOOR_STANDS]
    ((step, verdict),) = said
    assert [finding.id for finding in explored.PINNED if finding.answers_for(verdict, step, steps[:step.number])] == []
    assert last.action.kind == 'simple'
    assert [(wire.side, wire.quantity, wire.order_type, wire.aux_price) for wire in last.received
            if not wire.what_if] == [('SELL', '100.0', 'MKT', None), ('SELL', '100.0', 'STP', 9.0)]
    assert (last.report.ok, last.report.status, last.report.not_submitted) == (False, 'UNKNOWN', False)
    assert [(order.side, order.qty, order.order_type) for order in steps[-1].after.orders if not order.done] == [
        ('SELL', 100.0, 'STP')]
    assert played.orders == 3


@pytest.mark.xfail(strict=True, raises=AssertionError, reason=D57_AT_THE_DIRECT_DOOR)
def test_finding_a_direct_order_through_zero_is_what_the_specification_holds_it_to_after_a_rejection():
    """What ends it: the owner's decision on FN-AE, which is the same question at both doors. If
    the opening is not owed once the broker has rejected the closing part, the rule says
    so (a revision of its own) and nothing stands here or at the approve path; if it is
    owed, production sends it. Either way this passes, and a strict xfail that passes
    fails the suite."""
    _played, steps, _last = at_the_direct_door()
    assert [stated(verdict, step) for step in steps for verdict in step.unattributed] == []


# (the start; the sequence) -> (the frames of the last request; what is live at the end; every verdict of the
# strict specification, in order, with who answers for it in the exploration's register)
THE_SPECIFICATION_IS_BEHIND_DECISION_4 = {
    # (a) the put-back has the request's side, type and price: it is read as a part of the request
    ('long-100', 'simple.sell-40-lmt > reject-next-201 > approve.sell-150-lmt'): (
        [('SELL', '100.0', 'LMT', 11.0, None), ('SELL', '40.0', 'LMT', 11.0, None)],
        [('SELL', 40.0, 'LMT')],
        (('I1b/value SIMX beyond=40 cover=100 grant=50 needed=400 opening=50 owed=100 own=40 position=100 '
          'reducing=100 sent=140 working=40 | failed UNKNOWN', []),
         ('I12/unplaced SIMX asked=150 cover=100 grant=50 opening=50 owed=100 own=40 placed=140 position=100 '
          'reducing=100 sent=140 working=40 | failed UNKNOWN', []),
         ('I5f/undisclosed SIMX cover=100 grant=50 opening=50 owed=100 own=40 position=100 reducing=100 working=40 '
          'orders=1 | failed UNKNOWN', []))),
    # (b) the clamp, through the direct door and through the approve path: 37 held, the waiting legs of an entry
    # of 100 are put back as SELL 37 (the second put-back cancels the first), and are not taken for themselves
    ('long-37', 'approve.buy-100-lmt.bracket > reject-next-201 > simple.sell-40-mkt'): (
        [('SELL', '37.0', 'MKT', None, None), ('SELL', '37.0', 'LMT', 12.0, None), ('SELL', '37.0', 'STP', None, 8.0)],
        [('BUY', 100.0, 'LMT'), ('SELL', 37.0, 'STP')],
        (('I6/type SIMX cover=37 grant=3 opening=3 owed=37 position=37 reducing=37 working=200 orders=2 | '
          'failed UNKNOWN', []),
         ('I6/more SIMX cover=37 grant=3 opening=3 owed=37 position=37 reducing=37 sent=111 working=200 | '
          'failed UNKNOWN', []),
         ('I1b/value SIMX beyond=74 cover=37 grant=3 needed=740 opening=3 owed=37 position=37 reducing=37 sent=111 '
          'working=200 | failed UNKNOWN', []),
         ('I8/unneeded SIMX cover=37 grant=3 opening=3 owed=37 position=37 reducing=37 working=200 orders=1 | '
          'failed UNKNOWN', ['FN-C']),
         ('I8/unneeded SIMX cover=37 grant=3 opening=3 owed=37 position=37 reducing=37 working=200 orders=1 | '
          'failed UNKNOWN', ['FN-C']),
         ('I5f/undisclosed SIMX cover=37 grant=3 opening=3 owed=37 position=37 reducing=37 working=200 orders=1 | '
          'failed UNKNOWN', []))),
}
THE_SPECIFICATION_IS_BEHIND_DECISION_4[
    ('long-37', 'approve.buy-100-lmt.bracket > reject-next-201 > approve.sell-40-mkt')] = (
        THE_SPECIFICATION_IS_BEHIND_DECISION_4[
            ('long-37', 'approve.buy-100-lmt.bracket > reject-next-201 > simple.sell-40-mkt')])


@pytest.mark.parametrize('start, sequence', list(THE_SPECIFICATION_IS_BEHIND_DECISION_4),
                         ids=['a-served-by-its-put-back', 'b-the-clamp-direct', 'b-the-clamp-approve'])
def test_what_the_specification_says_today_of_a_put_back_that_decision_4_asks_for(start, sequence):
    """AN EXACT OBSERVATION, not a pin against a unit: production does what decision 4 asks (the
    exits the request cancelled are put back, no larger than the position), and the
    specification, which is not revised in this window, reads the put-back as it read
    orders before there were put-backs. (a) the caller's SELL 40 LMT at 11 comes back
    beside a rejected SELL 100 LMT at 11 of a request for 150: counted as 140 of the request
    placed. (b) with 37 held, the take-profit and the stop of a resting entry of 100 come
    back as SELL 37 each, the stop last, and are not recognised as the legs that were
    cancelled. The day `Spec._put_back` is revised to the decision, these lines change,
    this fails, and it says where to look."""
    frames, live, lines = THE_SPECIFICATION_IS_BEHIND_DECISION_4[(start, sequence)]
    played, steps = judged_strictly(sequence, {'world': 'nominal', 'start': start, 'broker': 'prompt',
                                               'then': sequence.split(' > ')})
    said = [(step, verdict) for step in steps for verdict in step.unattributed]
    assert [(stated(verdict, step), [finding.id for finding in explored.PINNED
                                     if finding.answers_for(verdict, step, steps[:step.number])])
            for step, verdict in said] == [(line, list(who)) for line, who in lines]
    last = [step for step in steps if step.kind == 'call'][-1]
    assert [(wire.side, wire.quantity, wire.order_type, wire.lmt_price, wire.aux_price) for wire in last.received
            if not wire.what_if] == frames
    assert (last.report.ok, last.report.status, last.report.not_submitted) == (False, 'UNKNOWN', False)
    assert [(order.side, order.qty, order.order_type) for order in steps[-1].after.orders if not order.done] == live
    assert played.orders == len(frames) + (1 if start == 'long-100' else 3)


# the symbols of a probe, joined -> what its line says BECOMES of its last request, in structured fields: (the
# caller is told it succeeded, the durable status of its intent, the caller is told that nothing was sent)
BECOMES = {
    'simple.sell-100-mkt > fill > resize.same': (False, 'RETRYABLE', True),
    # (The caller is told that nothing was sent since BUG-30, commit 044611fc: the same refusal, said in full.)
    'simple.sell-40-lmt > protect.stp.strategy > fill-during-cancel > simple.sell-100-mkt': (False, 'RETRYABLE', True),
}


@pytest.mark.parametrize('key', list(BECOMES))
def test_what_a_line_says_becomes_of_the_last_request_of_its_probe_is_what_becomes_of_it(key):
    """Two lines say more than what their sequence REACHES: how its last request ends. A sentence
    of a line is held to something where it can be (a review found two that were false, in
    lines whose claim about their branch stood; these two said "answered UNKNOWN" of a request
    whose intent is journaled RETRYABLE, and one of them gave the wrong reason). Each of the
    two requests is refused in coordination, with nothing of its own sent: what the broker
    receives is a CANCEL, of the exit the first symbol placed, which the process took for
    working and which has filled in full by the time the request is answered. The intent is
    journaled RETRYABLE, whatever word its refusal begins with."""
    line = next(held_of(LEDGER)[name] for name, probe in reach.probes_of(LEDGER)
                if 'cell' not in probe and reach.SEPARATOR.join(probe['then']) == key)
    assert 'journaled RETRYABLE' in line['why'] and ' is sent' in line['why']
    _played, steps = judged_strictly(key)
    calls = [step for step in steps if step.kind == 'call']
    first, last = calls[0], calls[-1]
    assert (last.report.ok, last.report.status, last.report.not_submitted) == BECOMES[key]
    assert last.received == () and tuple(sorted(last.evidence.cancels)) == first.report.order_ids
    exit_ = last.after.order(first.report.order_ids[0])
    assert exit_.done and exit_.filled == exit_.qty > 0


# ---------------------------------------------------------------------------
# THE LINES THAT NAME A REQUEST NO SYMBOL MAKES
#
# A line without a probe names something the catalogue does not have, and so nothing plays it.
# Where what it names is a REQUEST, the request is made here, by hand, through the service's
# own entry point, and held to the line BOTH ways:
#
#     it takes every branch whose line says it would                 (the line is true of it)
#     it takes NO OTHER branch that is on record as not reached,     (no other line is untrue
#     but those a sequence of the catalogue is on record as taking    of it)
#
# The second is what a review of this ledger did by hand, with fifty requests of its own: seven
# lines said "a fault point inside a call" or "nothing takes it" of a branch that a plain
# request takes. Those requests are here now, with the ones a wider search then found (an
# exit on a contract the wire encoder cannot write; a quantity that is a string; a symbol that
# is none), and each is held to taking exactly what is listed for it.
# ---------------------------------------------------------------------------

MARKET = {'order_type': 'MARKET', 'outside_rth': True, 'allow_overnight': False}
LIMIT = {'order_type': 'LIMIT', 'limit_price': 9.0, 'outside_rth': True, 'allow_overnight': False}
ABOVE = {**LIMIT, 'limit_price': 11.0}
UNSET = sys.float_info.max          # IBKR's "no value": finite and positive, so it passes for a price
FUTURE = {'secType': 'FUT', 'exchange': '', 'primaryExchange': ''}
T, E = 'Trader.', 'TradeExecutioner.'


def _nameless(**fields) -> Contract:
    """The first instrument, routed, with a field of the contract another way."""
    return Contract(**{'secType': 'STK', 'conId': X.conid, 'symbol': X.symbol, 'exchange': 'SMART',
                       'primaryExchange': X.listing, 'currency': 'USD', **fields})


def _asked(method: str, *arguments, **keywords):
    keywords.setdefault('client_intent_id', 'a1')
    return lambda world: world.request(method, *arguments, **keywords)


def _twice(first, second):
    return lambda world: (first(world), second(world))


def _a_minute_apart(first, second):
    """Two requests, and between them the thirty seconds of the reservation's settle grace, twice over."""
    return lambda world: (first(world), world.advance(60.0), second(world))


def _beside_another_clients_order(theirs: float, then, given=None, cancelled: bool = False):
    """A request made beside a working order that ANOTHER API client placed: a SELL limit of ``theirs``
    shares under no name (an order typed into TWS carries none either), working before the process
    starts, so that the process reads it with every client's open orders at its boot. ``given`` is
    a request made first; ``cancelled``: the other client then cancels its order, of which IBKR
    sends this client no status. (The catalogue has one client: this is how the judge's own test
    of the owner's decision 12 makes one, in tests/test_execution_model_judge.py.)"""
    def make(world):
        other = IB()
        world.call(other.connectAsync(HOST, PORT, clientId=CLIENT_ID + 2))
        try:
            order = new_limit_order('SELL', theirs, 11.5, account=ACCOUNT, tif='DAY')
            order.orderRef = ''
            other.client.placeOrder(900, catalogue.contract(X), order)
            world.advance(1.0)
            world.restart()
            world.advance(1.0)
            if given is not None:
                given(world)
            if cancelled:
                other.client.cancelOrder(900)
                world.advance(1.0)
            then(world)
        finally:
            other.disconnect()
            world.settle()
        world.gateway.check(other)
    return make


def _capped(world):
    """A turnover cap of 100.00 a day for each owner, set as an operator sets one while the service
    runs: through the service (``mmr risk``). The catalogue's world with a turnover cap has the
    account's (whose refusal names nobody); this one's refusal names the owner."""
    return world.request('set_risk_limits', max_daily_open_notional_per_strategy=100.0)


@dataclasses.dataclass(frozen=True)
class Request:
    """A request NO symbol of the catalogue makes, made through the service's own entry point
    (but one, said there).

    ``make``    (world) -> makes it
    ``takes``   the branches on record as NOT reached that it takes, and that no sequence of
                the catalogue is on record as taking: all of them
    ``start``   what is held when it is made (a start of the catalogue)
    ``given``   symbols of the catalogue that are run first
    ``world``   the world it is made in (one of the catalogue's)
    ``also``    branches it takes that a SEQUENCE of the catalogue is on record for: their lines
                carry that sequence, and say that this request does it too
    ``never``   branches on record as NOT reached whose lines say, of THIS request, that it does
                not take them (and what it does instead). No request takes a branch that is
                not listed for it; this is the list of the ones a line's sentence rests on
    """
    make: object
    takes: tuple
    start: str = 'long-100'
    given: tuple = ()
    world: str = 'nominal'
    also: tuple = ()
    never: tuple = ()


_NO_CONID = (T + "_place_standalone_order :: if getattr(contract, 'conId', 0) #1 -> false",
             T + '_place_standalone_order :: if conid > 0 #1 -> false',
             T + '_place_standalone_order :: if held is None #1 -> true')
_RAISES = (T + '_place_standalone_order :: except Exception #4 -> caught',
           T + "_place_standalone_order :: if hasattr(self.executioner, 'pop_displaced') #2 -> true",
           T + '_place_standalone_order :: if isinstance(read, list) #2 -> true',
           T + '_place_standalone_order :: if isinstance(displaced, list) #1 -> true',
           T + '_place_standalone_order :: if leftover #1 -> false',
           T + '_place_standalone_order :: if note #3 -> false')
# (An order that is on record as submitted and whose send raises is asked first whether ib_async refused the
# hand-over on a closed socket, which is the one proof that nothing was sent; it is not; and then it is the
# unconfirmed send it always was.)
_NO_RECEIPT = (E + 'subscribe_place_order_direct :: if submission_started #1 -> true',
               E + 'subscribe_place_order_direct :: if isinstance(ex, OrderNotSent) #1 -> false',
               E + 'subscribe_place_order_direct :: if submission_started #2 -> true')
# (A leg that is refused after its entry was staged is asked the same question of its refusal, and it is not that.)
_LEG_REFUSED = (T + '_place_expressive_order :: if leg_reason is ExitReason.POSITION_CLASSIFIED #1 -> false',
                T + '_place_expressive_order :: if trades #1 -> true',
                T + '_place_expressive_order :: if isinstance(errors[0], OrderNotSentRefusal) #1 -> false')
_NEVER_SEEN = (T + "unobserved_reduction_quantity :: if verdict['settle_reason'] == 'phantom-own-session' #1 -> true",
               T + 'unobserved_reduction_quantity :: for key, reservation, verdict in phantoms #1 -> item',
               T + 'unobserved_reduction_quantity :: if journal is not None #1 -> true',
               T + 'unobserved_reduction_quantity :: if unwritten #1 -> false',
               T + 'unobserved_reduction_quantity :: if key not in {k for k, _, _ in phantoms} #1 -> false',
               T + 'unobserved_reduction_quantity :: for k, _, _ in phantoms #1 -> item',
               T + 'unobserved_reduction_quantity :: if evidence_based #1 -> false')
_NO_ROUTE = (E + "subscribe_place_order_direct :: if str(getattr(contract, 'exchange', '') or '').strip() #1 -> false",
             E + "subscribe_place_order_direct :: if getattr(contract, 'exchange', '') #1 -> false",
             E + "subscribe_place_order_direct :: if getattr(contract, 'primaryExchange', '') #1 -> false",
             E + "subscribe_place_order_direct :: if getattr(contract, 'secType', '') in ('STK', 'OPT') #1 -> false")
_AMOUNT = (T + '_place_order_simple :: if quantity is None #1 -> true',
           T + '_place_order_simple :: if quantity is None #2 -> true',
           T + '_place_order_simple :: if equity_amount is not None #1 -> true')
_AT_THE_MARKET = T + '_place_order_simple :: if not limit_price #1 -> true'
# (On the trunk of fast-batch-26 an amount that OPENS has the quote it became shares on judged: decision 7.)
_AMOUNT_THAT_OPENS = (T + '_place_order_simple :: if quantity #2 -> false',
                      T + '_place_order_simple :: if sized_on_the_quote is None #1 -> false')
# A direct order that contradicts itself, with the authority to open: it is found, and its reading is noted.
_SAYS_TWO_THINGS = (T + '_place_order_simple :: if found #1 -> true',
                    T + '_place_order_simple :: if allow_open #1 -> true',
                    T + '_place_order_simple :: if said is not None #1 -> true')
# ... and what has to hold beside that before its opening part is withheld: a part that opens, on an instrument
# whose position the split READ, on the connection whose positions sync is complete.
_OPENS_ON_A_POSITION_THAT_WAS_READ = (
    T + '_place_order_simple :: if plan.open_qty > 0 #2 -> true',
    T + '_place_order_simple :: if (_conid_or_none(contract) or 0) > 0 #1 -> true',
    T + '_place_order_simple :: if _conid_or_none(contract) #1 -> true',
    T + '_place_order_simple :: if self._position_was_read_for(contract) #1 -> true',
    T + '_place_order_simple :: if synced is not None #1 -> true',
    T + '_place_order_simple :: if synced is self.client.ib #1 -> true')
_JOURNALED_UNKNOWN = T + '_run_order_intent :: if unknown_opening #1 -> true'
_READ_AS_UNKNOWN = (T + '_place_flip_split :: if opening_unknown #1 -> true',
                    T + '_place_flip_split :: if opening_unknown #2 -> true', _JOURNALED_UNKNOWN)
# (What a call that RAISES after its order's id was reserved comes to in the arm for a call that raised - its intent
# is finished UNKNOWN, it returned nothing, and it is neither of the statuses that say nothing was sent - was this
# table's until the trunk of fast-batch-26: four branches of ``_run_order_intent``, held to a direct exit on a
# contract the encoder cannot write. Tier 2 takes all four itself now, in three scenarios: a direct order that
# cancelled one of the caller's exits and that IB then rejected is answered by raising, after its order was
# reserved (the owner's decision 4, BUG-05). Their lines are retired, and the request is no longer held to them.)
# An intent id that is asked again with ANOTHER request: the journal refuses the claim as reused, and the answer
# is made from the record the id holds.
_ASKED_AGAIN = (T + '_run_order_intent :: except ValueError #1 -> caught',
                T + '_run_order_intent :: if taken is not None #1 -> true',
                T + '_run_order_intent :: if prior is not None #1 -> true')
_NO_POSITION_READ = (T + '_place_expressive_order :: if _entry_conid > 0 #1 -> false',
                     T + '_place_expressive_order :: if _entry_held is not None #1 -> false')
_LEGS_NOT_JUDGED = T + '_place_expressive_order :: if opening_is_a_read #1 -> false'
_CONID_OVERFLOWS = T + '_place_expressive_order :: except (TypeError, ValueError) #2 -> uncaught'
_EARLIER_RECORD = T + '_place_standalone_order :: if note #2 -> true'
STOP_AT_MARKET = {'order_type': 'MARKET', 'outside_rth': True, 'allow_overnight': False, 'exit_type': 'STOP_LOSS',
                  'stop_loss_price': 8.0}
_TRAIL_AS_AN_AMOUNT = (T + '_place_expressive_order :: if spec.trailing_stop_percent #1 -> false',
                       T + '_place_expressive_order :: if spec.trailing_stop_amount #1 -> true')
_GEOMETRY = T + '_place_expressive_order :: if geometry_errors #1 -> true'
_LEGS_REFUSED_BY_THE_QUOTE = T + '_place_expressive_order :: if leg_errors #1 -> true'
_TRAIL_REFUSED = T + '_place_expressive_order :: if trail_trade is None #1 -> true'
_READ_AGAIN = E + 'subscribe_place_order_direct :: except Exception #1 -> caught'
INFINITE = float('inf')
# An exit that does not fit beside an order this client did not place: every client's open orders are read once
# more, what competes is read again after that, and the order is not the caller's to displace.
_COMPARED = '_coordinate_reduction :: if [id(trade) for trade in competing()] != [id(trade) for trade in working] #1'
_READ_ONCE_MORE = (E + '_coordinate_reduction :: if any(placed_elsewhere(trade) for trade in working) #1 -> true',
                   E + '_coordinate_reduction :: if await self._reread_other_clients_orders() #1 -> true')
_NOT_OURS = (E + _COMPARED + ' -> false',
             E + '_coordinate_reduction :: for trade in competing() #1 -> item',
             E + '_coordinate_reduction :: for trade in competing() #1 -> exhausted',
             E + '_coordinate_reduction :: for trade in working #2 -> item',
             E + '_coordinate_reduction :: for trade in working #2 -> exhausted',
             E + '_coordinate_reduction :: if held is None #3 -> false',
             E + '_coordinate_reduction :: if ours(t) #1 -> false',
             E + '_coordinate_reduction :: if ours(t) #2 -> false')
_EXIT_OF_ALL = ('place_expressive_order', catalogue.contract(X), 'SELL', 100.0, MARKET)
_STOP_FOR_ALL = ('place_standalone_order', catalogue.contract(X), 'SELL', 100.0, 'STP', 8.0)

# what the request is -> the request. Each takes branches whose lines say what they NEED: a request no symbol
# makes. (The one line among them that says "out of scope" is the chokepoint table's too: its cell is its probe.)
# A few take none of their own and are here for a sentence of a line: what the line says such a request does
# beside the sequence it carries (`also`), or does NOT do (`never`).
REQUESTS = {
    'an intent id that is a number': Request(
        _asked('place_expressive_order', catalogue.contract(X), 'SELL', 40.0, MARKET, client_intent_id=7),
        (T + '_run_order_intent :: if isinstance(intent_id, str) #1 -> false',)),
    'an intent id of 200 bytes': Request(
        _asked('place_expressive_order', catalogue.contract(X), 'SELL', 40.0, MARKET, client_intent_id='x' * 200),
        (T + '_run_order_intent :: if len(intent_id.encode()) > 160 #1 -> true',)),
    'an intent id with the reserved delimiter in it': Request(
        _asked('place_expressive_order', catalogue.contract(X), 'SELL', 40.0, MARKET, client_intent_id='a|mmr:b'),
        (T + "_run_order_intent :: if '|mmr:' in intent_id #1 -> true",)),
    # (Its first branch was a sequence's to hold for a while: `suggest --deep` had found four symbols of the
    # catalogue that took it, where the SAME request asked again was another request to the journal. On the trunk
    # that sequence is the same request to the journal, and takes it no more: the branch is this request's again,
    # with what the answer is now made of, BUG-179.)
    'an intent id asked again with another request': Request(
        _twice(_asked('place_expressive_order', catalogue.contract(X), 'SELL', 40.0, ABOVE),
               _asked('place_expressive_order', catalogue.contract(X), 'SELL', 41.0, ABOVE)),
        _ASKED_AGAIN + (T + "_run_order_intent :: if prior['orders'] #2 -> true",
                        T + "_run_order_intent :: for leg in prior['orders'] #1 -> item",
                        T + "_run_order_intent :: for leg in prior['orders'] #1 -> exhausted")),
    'an intent id that was refused with nothing reserved, asked again with another request': Request(
        _twice(_asked('place_expressive_order', catalogue.contract(X), 'BUY', 40.0, LIMIT),
               _asked('place_expressive_order', catalogue.contract(X), 'BUY', 41.0, LIMIT)),
        (T + "_run_order_intent :: if prior['orders'] #2 -> false",), start='flat', world='no-gate'),
    # A REQUEST THAT CANNOT BE GIVEN A CHECKSUM (BUG-188): the keys of its execution spec are a number and a text,
    # which cannot be put in order. The service's codec carries it as it is.
    'an entry whose execution spec has keys of two types': Request(
        _asked('place_expressive_order', catalogue.contract(X), 'SELL', 40.0, {**MARKET, 1: 'x'}),
        (T + '_run_order_intent :: except Exception #1 -> caught',)),
    # (Past the service's codec, which this one does not cross: the order path is asked itself.)
    'a quantity that is a Decimal': Request(
        lambda world: world.call(world.trader.place_expressive_order(
            catalogue.contract(X), 'SELL', Decimal('40'), dict(MARKET), client_intent_id='a1')),
        (T + '_run_order_intent :: if isinstance(value, Action) #1 -> false',)),
    'an entry whose execution spec has a field nobody has': Request(
        _asked('place_expressive_order', catalogue.contract(X), 'SELL', 40.0, {**MARKET, 'colour': 'red'}),
        (T + '_place_expressive_order :: except (TypeError, ValueError) #1 -> caught',)),
    'an entry whose trailing stop is an amount': Request(
        _asked('place_expressive_order', catalogue.contract(X), 'BUY', 100.0,
               {**LIMIT, 'exit_type': 'TRAILING_STOP', 'trailing_stop_amount': 0.5}),
        _TRAIL_AS_AN_AMOUNT, start='flat'),
    'an opening entry with its stop on the wrong side': Request(
        _asked('place_expressive_order', catalogue.contract(X), 'BUY', 100.0,
               {**LIMIT, 'exit_type': 'STOP_LOSS', 'stop_loss_price': 12.0}),
        (_GEOMETRY,), start='flat'),
    # REACH THAT THE TRUNK OF FAST-BATCH-26 LOST, HELD AGAIN BY HAND. The legs of an opening MARKET entry are judged
    # against the quote (BUG-44), and tier 2 took the refusal in ONE scenario: the world whose quote is IBKR's "no
    # value" number, where the catalogue's bracket was judged against that number. Since D60 (the owner's decision
    # 7) a quote like that is refused before any leg is judged, and no sequence of tier 2 gets to the legs with a
    # quote that refuses them. BUG-44's own example does: a BUY at the market with its stop ABOVE the last trade.
    'an opening entry at the market whose stop the market is already through': Request(
        _asked('place_expressive_order', catalogue.contract(X), 'BUY', 100.0,
               {**MARKET, 'exit_type': 'STOP_LOSS', 'stop_loss_price': 12.0}),
        (_LEGS_REFUSED_BY_THE_QUOTE,), start='flat'),
    # AN OPENING ENTRY AT THE MARKET WITH A LEG, WHOSE POSITION IS NOT READ. Its legs are judged against the quote
    # only where the entry was READ as opening (BUG-44). With no conId, or with one that is no number, the position
    # is not read at all. Neither request gets as far as the quote: the first is refused for want of a margin
    # preview, the second ends where the conId is next read as an integer. And one whose conId is infinite ends
    # AT the clause that catches the other two: an overflow is neither of the errors it catches, and leaves the
    # order path there. (On the tree the model was first brought to it ended before either, where the order was
    # split; the split reads a number that cannot be held as "unreadable" on the trunk of fast-batch-17, and the
    # line that said "nothing takes it" was no longer true of the request it named.)
    'an opening entry at the market with a stop, on a contract that names no conId': Request(
        _asked('place_expressive_order', catalogue.contract(X, 'no-conid'), 'BUY', 100.0, STOP_AT_MARKET),
        (T + "_place_expressive_order :: if getattr(contract, 'conId', 0) #1 -> false",) + _NO_POSITION_READ,
        start='flat', never=(_LEGS_NOT_JUDGED,)),
    'an opening entry at the market with a stop, on a contract whose conId is no number': Request(
        _asked('place_expressive_order', _nameless(conId='abc'), 'BUY', 100.0, STOP_AT_MARKET),
        (T + '_place_expressive_order :: except (TypeError, ValueError) #2 -> caught',), start='flat',
        never=(_LEGS_NOT_JUDGED,)),
    'an opening entry at the market with a stop, on a contract whose conId is infinite': Request(
        _asked('place_expressive_order', _nameless(conId=INFINITE), 'BUY', 100.0, STOP_AT_MARKET),
        (_CONID_OVERFLOWS,), start='flat'),
    # A TRAILING DISTANCE THAT IS THE UNSET SENTINEL: finite and positive, so the side-less validation passes it.
    # The check of an OPENING entry's legs refuses it, as a percent and as an amount, on a BUY and on a SELL, and
    # nothing is staged (BUG-246: a leg value of 1e300 or more is no number a broker can act on). None of the
    # three takes the branch of a trailing leg that is refused after its entry was staged: its line says so of
    # them. (Until that unit nothing refused it as an amount on a SELL: the order builder makes no distance of
    # the sentinel, and the entry was placed with a TRAIL leg that states NONE. That was finding FN-AP, and it is
    # CLOSED below: the request is held there to being refused with nothing on the wire.)
    'an opening SELL whose trailing stop is an amount that is the unset sentinel': Request(
        _asked('place_expressive_order', catalogue.contract(X), 'SELL', 100.0,
               {**ABOVE, 'exit_type': 'TRAILING_STOP', 'trailing_stop_amount': UNSET}),
        (_GEOMETRY,), start='flat', never=(_TRAIL_REFUSED,)),
    'an opening BUY whose trailing stop is an amount that is the unset sentinel': Request(
        _asked('place_expressive_order', catalogue.contract(X), 'BUY', 100.0,
               {**LIMIT, 'exit_type': 'TRAILING_STOP', 'trailing_stop_amount': UNSET}),
        (_GEOMETRY,), start='flat', never=(_TRAIL_REFUSED,)),
    'an opening SELL whose trailing stop is a percent that is the unset sentinel': Request(
        _asked('place_expressive_order', catalogue.contract(X), 'SELL', 100.0,
               {**ABOVE, 'exit_type': 'TRAILING_STOP', 'trailing_stop_percent': UNSET}),
        (_GEOMETRY,), start='flat', never=(_TRAIL_REFUSED,)),
    # A LEG WHOSE PRICE IS THE UNSET SENTINEL. Until BUG-246 the chokepoint refused such a leg AFTER its entry was
    # staged, with no fault anywhere: validation passed the sentinel for a price and the order builder made none
    # of it; the entry had reached the broker by then, was cancelled, and the intent ended UNKNOWN (finding FN-AM,
    # CLOSED below). The check of an opening entry's legs refuses it now, before the margin preview and before
    # anything is staged, and each of the three is held to NOT taking the branches it took: their lines say again
    # what the ledger first said of them, a fault point inside a call.
    'an entry with a stop-loss whose trigger is the unset sentinel': Request(
        _asked('place_expressive_order', catalogue.contract(X), 'SELL', 100.0,
               {**ABOVE, 'exit_type': 'STOP_LOSS', 'stop_loss_price': UNSET}),
        (_GEOMETRY,), start='flat',
        never=_LEG_REFUSED + (T + '_place_expressive_order :: if sl_trade is None #2 -> true',)),
    'a bracket whose take-profit is the unset sentinel': Request(
        _asked('place_expressive_order', catalogue.contract(X), 'BUY', 100.0,
               {**LIMIT, 'exit_type': 'BRACKET', 'take_profit_price': UNSET, 'stop_loss_price': 5.0}),
        (_GEOMETRY,), start='flat',
        never=_LEG_REFUSED + (T + '_place_expressive_order :: if tp_trade is None #1 -> true',)),
    'a bracket whose stop is the unset sentinel': Request(
        _asked('place_expressive_order', catalogue.contract(X), 'SELL', 100.0,
               {**ABOVE, 'exit_type': 'BRACKET', 'take_profit_price': 5.0, 'stop_loss_price': UNSET}),
        (_GEOMETRY,), start='flat',
        never=_LEG_REFUSED + (T + '_place_expressive_order :: if sl_trade is None #1 -> true',)),
    'an opening entry whose quantity is a string of digits': Request(
        _asked('place_expressive_order', catalogue.contract(X), 'BUY', '40', LIMIT),
        (T + '_place_expressive_order :: except WorkingOrdersUnreadableError #1 -> uncaught',
         T + '_place_expressive_order :: except OpeningPositionUnreadError #1 -> uncaught'), start='flat'),
    'an exit on a contract whose symbol is none': Request(
        _asked('place_expressive_order', _nameless(symbol=None), 'SELL', 40.0, MARKET),
        (T + '_place_expressive_order :: except Exception #1 -> caught',)),
    'an exit on a contract that names no security type': Request(
        _asked('place_expressive_order', _nameless(secType=''), 'SELL', 40.0, MARKET),
        (T + '_place_expressive_order :: if contract.secType #1 -> false',)),
    'an open on a contract that names no security type': Request(
        _asked('place_expressive_order', _nameless(secType=''), 'BUY', 40.0, LIMIT),
        (T + '_place_expressive_order :: if contract.secType #2 -> false',
         T + '_place_expressive_order :: if contract.secType #3 -> false',
         T + 'margin_checks :: if contract.secType #1 -> false'), start='flat'),
    # THE STATUS OF A FLIP'S OPENING HALF WAS READ OFF THE WORDING OF ITS REFUSAL (`'UNKNOWN' in str(...)`), and the
    # wording carries text the CALLER supplied: the contract's symbol (in the refusal for the hour), the owner's
    # name (in the turnover cap's). With no fault anywhere the reduction was placed, the opening half cleanly
    # refused, and the flip answered and journaled UNKNOWN where the same request under another name was PARTIAL
    # (finding FN-AO; a second review made these requests). BUG-180 closed it: the half is UNKNOWN only when an
    # order was RESERVED for it under the request (``_opening_part_label``), or when it raised (BUG-184). On the
    # trunk of fast-batch-26 each of the three requests is PARTIAL, takes none of the branches it was held to, and
    # is held to NOT taking them: their lines say so of these requests.
    'a flip through the approve path, after hours, on a contract whose symbol is the word UNKNOWN': Request(
        _asked('place_expressive_order', _nameless(symbol='UNKNOWN'), 'SELL', 150.0, ABOVE),
        (), world='overnight', never=_READ_AS_UNKNOWN),
    'a flip through the approve path by an owner called UNKNOWN, past its turnover cap': Request(
        _twice(_capped, _asked('place_expressive_order', catalogue.contract(X), 'SELL', 150.0, MARKET,
                               algo_name='UNKNOWN')),
        (), never=_READ_AS_UNKNOWN),
    'a direct flip by an owner called UNKNOWN, past its turnover cap': Request(
        _twice(_capped, _asked('place_order_simple', catalogue.contract(X), 'SELL', None, 150.0, None,
                               market_order=True, algo_name='UNKNOWN')),
        (), also=(T + '_place_order_simple :: except Exception #6 -> caught',), never=(_JOURNALED_UNKNOWN,)),
    # THE EXIT PREDICATE CAN RAISE. It catches a conId that is no number, and not one that OVERFLOWS: a conId
    # that is infinite raises out of it (and out of the split, which reads it the same way). The line of the
    # chokepoint's own call of the predicate said that it "raises nothing". The branch stands all the same, and
    # the line says why now: each path that hands the chokepoint an exit so classified has read the same conId
    # as an integer before, and the request ends THERE, with nothing that has a line taken.
    'an exit through the approve path on a contract whose conId is infinite': Request(
        _asked('place_expressive_order', _nameless(conId=INFINITE), 'SELL', 40.0, MARKET), (), never=(_READ_AGAIN,)),
    # (The direct exit takes two branches of its own on the trunk of fast-batch-17, where a reduction waits for no
    # quote (BUG-66): the look it is given before the order lock cannot be taken, nothing is read for it, and under
    # the lock - the split reads a number that cannot be held as "unreadable" - it is an opening whose quote is
    # asked for THERE. It still ends where the conId is next read as an integer.)
    'a direct exit on a contract whose conId is infinite': Request(
        _asked('place_order_simple', _nameless(conId=INFINITE), 'SELL', None, 40.0, None, market_order=True),
        (T + '_place_order_simple :: if quote_asked #2 -> false',
         T + '_place_order_simple :: except Exception #7 -> caught'),
        never=(_READ_AGAIN,)),
    # AN ORDER WITH NO AUTHORITY TO OPEN, NO SHARE OF WHICH REDUCES ANYTHING. The ledger carried three symbols for
    # these two branches (a direct flip that waited for its quote while a late position report landed); a
    # reduction waits for no quote on the trunk of fast-batch-17, and that sequence no longer gets there. What
    # does, with no fault and no wait: what `mmr close` sends, where nothing is held.
    'a direct order sent reduce-only where nothing is held': Request(
        _asked('place_order_simple', catalogue.contract(X), 'SELL', None, 40.0, None, market_order=True,
               reduce_only=True),
        (T + '_place_order_simple :: if plan.open_qty > 0 #3 -> true',
         T + '_place_order_simple :: if plan.reduce_qty <= 0 #1 -> true'), start='flat'),
    'a resize on a contract whose conId is infinite': Request(
        _asked('resize_position', _nameless(conId=INFINITE), 50.0), (), never=(_READ_AGAIN,)),
    # An order whose id is reserved, which is put on record as submitted, and which is never sent: with no fault
    # anywhere, by a contract the wire encoder cannot write. (The ledger said: the link dying inside the call.)
    'an exit on a contract whose multiplier is no number': Request(
        _asked('place_expressive_order', _nameless(multiplier='abc'), 'SELL', 40.0, MARKET), _NO_RECEIPT),
    'a direct exit on a contract whose multiplier is no number': Request(
        _asked('place_order_simple', _nameless(multiplier='abc'), 'SELL', None, 40.0, None, market_order=True),
        _NO_RECEIPT),
    'another exit, a minute after one that was reserved and never sent': Request(
        _a_minute_apart(
            _asked('place_expressive_order', _nameless(multiplier='abc'), 'SELL', 40.0, MARKET),
            _asked('place_expressive_order', catalogue.contract(X), 'SELL', 40.0, MARKET, client_intent_id='a2')),
        _NO_RECEIPT + _NEVER_SEEN),
    # A MULTIPLIER THAT IS AN INTEGER TOO LARGE FOR A FLOAT: reading it raises wherever it is read. As a direct
    # exit is valued for the concentration check (the valuation is total: it is logged, and the gate is handed
    # "not evaluable", which an exit does not read); and again as its submission is put on record, where the
    # notional cannot be written: the journal is flagged, and the exit is sent all the same. (The ledger said of
    # those two branches of the chokepoint: a storage fault, which the faults component is to bring.) The encoder
    # then cannot write the contract either, and the intent ends UNKNOWN, as for a multiplier that is no number.
    'a direct exit on a contract whose multiplier is an integer too large for a float': Request(
        _asked('place_order_simple', _nameless(multiplier=10 ** 400), 'SELL', None, 40.0, None, market_order=True),
        (T + '_place_order_simple :: except Exception #2 -> caught',
         E + 'subscribe_place_order_direct :: except Exception #3 -> caught',
         E + 'subscribe_place_order_direct :: if is_exit #4 -> true')),
    'a direct order with neither a quantity nor an amount': Request(
        _asked('place_order_simple', catalogue.contract(X), 'SELL', None, None, None, market_order=True),
        (T + '_place_order_simple :: if equity_amount is not None #1 -> false',)),
    # A DIRECT ORDER THAT CONTRADICTS ITSELF (the owner's decision 6, a unit of the trunk of fast-batch-26): it says
    # market AND states a limit price. No symbol makes one. The block that judges it is 24 branches of the direct
    # path, and these five requests are held to sixteen of them: what OPENS is refused in the words of its
    # contradiction - the whole order where nothing is held, the opening part of an order through zero, whose
    # reducing part is placed as it always was - and what only REDUCES is placed with the reading it always got.
    # Where no authority to open came with it, and on a contract whose conId cannot be read, nothing is withheld
    # for the contradiction: the refusals that always stood there stand.
    'a direct order at the market that states a limit, where nothing is held': Request(
        _asked('place_order_simple', catalogue.contract(X), 'BUY', None, 100.0, 9.0, market_order=True),
        _SAYS_TWO_THINGS + _OPENS_ON_A_POSITION_THAT_WAS_READ + (
            T + '_place_order_simple :: if opening_not_sent #2 -> true',
            T + '_place_order_simple :: if plan.reduce_qty <= 0 #2 -> true'), start='flat'),
    'a direct order at the market that states a limit, and only reduces': Request(
        _asked('place_order_simple', catalogue.contract(X), 'SELL', None, 40.0, 9.0, market_order=True),
        _SAYS_TWO_THINGS + (T + '_place_order_simple :: if plan.open_qty > 0 #2 -> false',)),
    'a direct order at the market that states a limit, through zero': Request(
        _asked('place_order_simple', catalogue.contract(X), 'SELL', None, 150.0, 9.0, market_order=True),
        _SAYS_TWO_THINGS + _OPENS_ON_A_POSITION_THAT_WAS_READ + (
            T + '_place_order_simple :: if opening_not_sent #1 -> true',)),
    'a direct order at the market that states a limit, through zero, where a proposal is asked for': Request(
        _asked('place_order_simple', catalogue.contract(X), 'SELL', None, 150.0, 9.0, market_order=True),
        (T + '_place_order_simple :: if found #1 -> true',
         T + '_place_order_simple :: if said is not None #1 -> true',
         T + '_place_order_simple :: if allow_open #1 -> false'), world='approval-required',
        also=tuple(T + f'_place_order_simple :: if allow_open #{nth} -> false' for nth in (2, 3, 4))),
    'a direct order at the market that states a limit, on a contract whose conId is no number': Request(
        _asked('place_order_simple', _nameless(conId='abc'), 'BUY', None, 100.0, 9.0, market_order=True),
        _SAYS_TWO_THINGS + (T + '_place_order_simple :: if plan.open_qty > 0 #2 -> true',
                            T + '_place_order_simple :: if (_conid_or_none(contract) or 0) > 0 #1 -> false',
                            T + '_place_order_simple :: if _conid_or_none(contract) #1 -> false'), start='flat'),
    'a protective order of a type nobody has': Request(
        _asked('place_standalone_order', catalogue.contract(X), 'SELL', 100.0, 'MKT'),
        (T + "_place_standalone_order :: if order_type == 'LMT' #1 -> false",)),
    # (That it states no PERCENT is on record for a sequence of the catalogue since 2026-12-22: the line of that
    # branch carries `malformed.protect.no-trail`. This request takes it too, and is held to the amount.)
    'a protective trailing stop by an amount': Request(
        _asked('place_standalone_order', catalogue.contract(X), 'SELL', 100.0, 'TRAIL', aux_price=0.5),
        (T + '_place_standalone_order :: if aux_price #1 -> true',),
        also=(T + '_place_standalone_order :: if trailing_percent #1 -> false',)),
    # (A protective trailing stop that states no trail at all was a request of this table until 2026-12-22. It is
    # a symbol of the catalogue now, `malformed.protect.no-trail`, in no alphabet and refused by the chokepoint's
    # structural check; the two lines it was held to carry it as their probe, and this has its retirement. Until
    # then the catalogue SET IT ASIDE for finding FN-Y: it was no symbol.)
    'a protective order asked with an empty time in force': Request(
        _asked('place_standalone_order', catalogue.contract(X), 'SELL', 100.0, 'STP', aux_price=9.0, tif=''),
        (E + 'subscribe_place_order_direct :: if ensure_tif(order) #1 -> true',)),
    'a protective order on a contract that names no conId': Request(
        _asked('place_standalone_order', catalogue.contract(X, 'no-conid'), 'SELL', 100.0, 'STP', aux_price=9.0),
        _NO_CONID),
    # The record of the exits a call displaced, read by the NEXT call. Where nothing was displaced before, a
    # protective order that raises finds the record empty ...
    'a protective order on a contract whose conId is no number': Request(
        _asked('place_standalone_order', _nameless(conId='abc'), 'SELL', 100.0, 'STP', aux_price=9.0),
        _RAISES),
    # ... and after an exit through the approve path displaced a stop, THE SAME request used to find the record of
    # THAT call, and say of the earlier call's stop that it was cancelled "to make room for this placement". Since
    # BUG-05 the record of what a placement displaced is read by that placement or discarded: this request finds
    # none, as the one above, and the line of the branch it used to take says so of it.
    'the same, after an exit through the approve path displaced a stop': Request(
        _asked('place_standalone_order', _nameless(conId='abc'), 'SELL', 100.0, 'STP', aux_price=9.0),
        _RAISES, given=('protect.stp', 'approve.sell-100-mkt'), never=(_EARLIER_RECORD,)),
    # (A second stop on a contract whose conId is a float, after the operator's, was a request of this table for
    # one sentence of a line: that it puts the old stop back as a new order with no fault, as three symbols of the
    # catalogue did by an earlier call's record. Tier 2 takes that branch itself now, the line is retired, and the
    # request went with it.)
    'a resize to a target that is no number': Request(
        _asked('resize_position', catalogue.contract(X), float('nan')),
        (T + '_resize_position :: if math.isfinite(target_quantity) #1 -> false',)),
    # (Which resize is no trim is decided in the kernel that plans one, whose branches are not the ledger's. What
    # the placement function is handed for this one is what it is handed for `resize.grow`, whose line says so.)
    'a resize to the other side of zero': Request(
        _asked('resize_position', catalogue.contract(X), -50.0), (),
        also=(T + '_resize_position :: if plan.verdict != resize_rule.TRIM #1 -> true',)),
    # THE WORD OF A CALLER, AGAIN, in a line that was written for the ledger of the trunk and said "a storage
    # fault": whether a refusal that RAISED is filed RETRYABLE is read off its wording, the wording of what int()
    # raises for a conId that is a text is that text, and so a resize on such a contract is asked the question
    # that follows a RETRYABLE refusal which raised (is "nothing was sent" said of it? on the direct path only).
    # The rule of this file found it: a decision that hangs on the wording of an error is no fault's.
    'a resize on a contract whose conId is a text with the word DEFERRED: in it': Request(
        _asked('resize_position', _nameless(conId='DEFERRED: x'), 50.0),
        (T + "_run_order_intent :: if operation == 'simple' #1 -> false",)),
    'a resize on a contract that names no conId': Request(
        _asked('resize_position', catalogue.contract(X, 'no-conid'), 50.0),
        (T + '_resize_position :: if int(contract.conId or 0) <= 0 #1 -> true',
         T + '_resize_position :: if contract.conId #1 -> false')),
    # AN ORDER THIS CLIENT DID NOT PLACE (the owner's decision 12; D37 and D38, which came with the trunk of
    # fast-batch-17). It holds its shares; MMR never cancels it; before an exit is deferred or cut down behind it,
    # every client's open orders are read once more, and one that has ended stops holding shares. No sequence
    # reaches any of it (one client), and fifteen branches of the coordinator would rest on reading alone: a
    # second client is connected by hand, as the judge's test of the decision does, and each line is held to what
    # takes it. Beside 30 of theirs the exit of all 100 goes out for 70; beside 100 it is deferred, and the answer
    # says where that order is to be cancelled; beside an order they have cancelled since, the read finds it gone
    # and the exit goes out whole - also when it first has to displace the caller's own stop, which had been cut
    # to 70 around it. (What the specification says of the first two is the judge's test.)
    'an exit beside an order another client placed, for part of the position': Request(
        _beside_another_clients_order(30.0, _asked(*_EXIT_OF_ALL)), _READ_ONCE_MORE + _NOT_OURS),
    'an exit beside an order another client placed, for the whole position': Request(
        _beside_another_clients_order(100.0, _asked(*_EXIT_OF_ALL)),
        (E + '_coordinate_reduction :: if any(not ours(t) for t in foreign) #1 -> true',)),
    'an exit beside an order another client placed and has cancelled since': Request(
        _beside_another_clients_order(30.0, _asked(*_EXIT_OF_ALL), cancelled=True),
        (E + '_coordinate_reduction :: if counted(t) #1 -> false', E + _COMPARED + ' -> true',
         E + '_coordinate_reduction :: if held is None #3 -> true')),
    "an exit that displaces the caller's own stop, beside an order another client placed and has cancelled since":
        Request(_beside_another_clients_order(30.0, _asked(*_EXIT_OF_ALL), cancelled=True,
                                              given=_asked(*_STOP_FOR_ALL, client_intent_id='p1')),
                (E + '_coordinate_reduction :: if counted(t) #2 -> false',)),
    # A TRIM THAT IS REFUSED BEFORE AN ORDER WAS RESERVED FOR IT says so (BUG-187), and whether one was is this
    # process's own memory of the orders it reserved. The catalogue gets to a refused trim after an exit, in a
    # process that remembers one; asked of a process that has reserved nothing yet, the memory is empty, and is
    # read the same way. (The request is the one the design leaves out of the loop for its route, below: it is here
    # for the one branch of the resize it takes that no sequence does.)
    'a resize with no route when it gets to the chokepoint, the first request its process is asked': Request(
        _asked('resize_position', _nameless(**FUTURE), 50.0),
        (T + "_resize_position :: if getattr(self, '_intents_with_reserved_orders', None) #1 -> false",),
        also=(T + '_resize_position :: except Exception #2 -> caught',)),
}
# ... and the requests the design leaves out of the loop (its section 13): what their lines say is out of scope,
# is them. (Three of the lines are the chokepoint table's too, and carry its cell.)
OUT_OF_THE_LOOP = {
    'an entry that is good till a date': Request(
        _asked('place_expressive_order', catalogue.contract(X), 'BUY', 40.0,
               {**LIMIT, 'tif': 'GTD', 'good_till_date': '20261231 23:59:59'}),
        (T + "_place_expressive_order :: if spec.tif == 'GTD' #1 -> true",
         T + '_place_expressive_order :: if spec.good_till_date #1 -> true'), start='flat'),
    'a direct order sized from an amount': Request(
        _asked('place_order_simple', catalogue.contract(X), 'BUY', 500.0, None, None, market_order=True),
        _AMOUNT + _AMOUNT_THAT_OPENS + (_AT_THE_MARKET, T + '_place_order_simple :: if local is None #1 -> false'),
        start='flat'),
    'a direct order sized from an amount, at a limit': Request(
        _asked('place_order_simple', catalogue.contract(X), 'BUY', 500.0, None, 9.0, market_order=False),
        _AMOUNT + _AMOUNT_THAT_OPENS + (T + '_place_order_simple :: if not limit_price #1 -> false',
                                        T + '_place_order_simple :: if local is None #1 -> false'), start='flat'),
    # (An EXIT: since the owner's decision of 2026-12-25 an opening in such a currency asks IB for the last price of
    # its pair, which is history, and the simulated gateway has none. An exit asks nothing, and sizes nothing without
    # a rate. The opening is tests/test_an_opening_in_a_currency_not_held.py.)
    'a direct order sized from an amount, in a currency the account has no rate for': Request(
        _asked('place_order_simple', _nameless(currency='EUR'), 'SELL', 500.0, None, None, market_order=True),
        _AMOUNT + (_AT_THE_MARKET, T + '_place_order_simple :: if local is None #1 -> true')),
    'a direct order sized from an amount, with no quote to size it by': Request(
        _asked('place_order_simple', catalogue.contract(X), 'BUY', 500.0, None, None, market_order=True),
        (T + '_place_order_simple :: if quantity is None #1 -> true', _AT_THE_MARKET,
         T + '_place_order_simple :: if needs_quote #1 -> true'), start='flat', world='quote-silent'),
    # (An amount for which nothing is read before the order lock: its conId cannot be read as a whole number, so
    # its quote is asked for under the lock, as every direct order's was until BUG-66, and is not to be had.)
    'a direct order sized from an amount, on a contract whose conId is no number': Request(
        _asked('place_order_simple', _nameless(conId='abc'), 'BUY', 500.0, None, None, market_order=True),
        (T + '_place_order_simple :: if quantity #1 -> false',
         T + '_place_order_simple :: except Exception #1 -> caught'), start='flat'),
    'an exit on a contract that says it is a future and names no exchange': Request(
        _asked('place_expressive_order', _nameless(**FUTURE), 'SELL', 40.0, MARKET),
        _NO_ROUTE + (T + '_place_expressive_order :: if contract.exchange #1 -> false',)),
    'an open on a contract that says it is a future and names no exchange': Request(
        _asked('place_expressive_order', _nameless(**FUTURE), 'BUY', 40.0, LIMIT),
        (T + '_place_expressive_order :: if contract.exchange #2 -> false',), start='flat'),
    'a resize on a contract that says it is a future and names no exchange': Request(
        _asked('resize_position', _nameless(**FUTURE), 50.0), _NO_ROUTE,
        also=(T + '_resize_position :: except Exception #2 -> caught',)),
    'an open on a contract that says it is forex': Request(
        _asked('place_expressive_order', _nameless(secType='CASH'), 'BUY', 40.0, LIMIT),
        (T + "margin_checks :: if (contract.secType or '').upper() == 'CASH' #1 -> true",), start='flat'),
}


_REQUESTED: dict = {}


def taken_by(request: Request) -> set:
    """The branches a request takes, alone in a world of its own (the world it names, a prompt
    broker, what it says is held, after what it says is given). Nothing judges it: this is
    about what it reaches. (The world is closed strictly all the same: a request that left an
    exception swallowed and unseen fails here. And a request is made once in a run of this
    file: it is the same every time.)"""
    if request not in _REQUESTED:
        with reach.Instrument(reach.analyses(live=True)) as instrument:
            with catalogue.Scene(catalogue.WORLDS[request.world], catalogue.STARTS[request.start]) as scene:
                for name in request.given:
                    assert catalogue.named(name).run(scene) is not None, f'{name} does not apply'
                instrument.begin()
                request.make(scene.world)
                _REQUESTED[request] = frozenset(instrument.taken())
    return set(_REQUESTED[request])


# Every branch some request here is held to.
HELD = {branch for request in (*REQUESTS.values(), *OUT_OF_THE_LOOP.values()) for branch in request.takes}


def held_to(name: str, request: Request) -> dict:
    """A request against the lines: it takes every branch listed for it. And of the branches on
    record as NOT reached it takes no other, but those whose line already says that
    something plain takes them: a sequence of the catalogue (the line carries it), or a
    request of these tables (the line is held to it). So no request here takes a branch
    whose line says that nothing does, or that it waits for a fault. The lines of what is
    listed for it."""
    took = taken_by(request)
    lines = held_of(LEDGER)
    assert [branch for branch in request.takes + request.also if branch not in took] == [], (
        f'{name} does not take these')
    assert len(set(request.takes)) == len(request.takes)
    assert all(not lines[branch]['scenarios'] and spelt(lines[branch]) for branch in request.also), name
    assert [branch for branch in request.never if branch in took or lines[branch]['scenarios']] == [], (
        f'{name} takes what a line says it does not')
    others = sorted(branch for branch in took if not lines[branch]['scenarios'] and not spelt(lines[branch])
                    and branch not in HELD)
    assert others == [], (f'{name} takes branches that are on record as not reached, and whose lines say nothing '
                          f'of the kind: {[(branch, lines[branch]["why"]) for branch in others]}')
    return {branch: lines[branch] for branch in request.takes}


@pytest.mark.parametrize('name', list(REQUESTS))
def test_a_line_that_names_a_request_no_symbol_makes_is_true_of_that_request_and_no_other_line_is_untrue_of_it(name):
    """The request is made, by hand, through the service's entry point. It takes the branches
    whose lines say it would: each on record as not reached, with a line that says ``needs``
    and carries neither a probe nor a later component to wait for (a branch a plain request
    takes waits for nothing). And it takes no other branch whose line says otherwise
    (``held_to``). (When the catalogue gets the symbol, the line gets its probe and this its
    retirement.)"""
    for branch, line in held_to(name, REQUESTS[name]).items():
        assert not line['scenarios'], branch
        if 'probe' in line:                         # the one line that is the chokepoint table's too
            assert line['why'].startswith('out of scope: ') and set(line['probe']) == {'cell'}, branch
            assert 'A REQUEST can take it, and no symbol makes it' in line['why'], branch
        else:
            assert line['why'].startswith('needs: ') and 'waits' not in line, branch


@pytest.mark.parametrize('name', list(OUT_OF_THE_LOOP))
def test_what_a_line_says_the_design_leaves_out_of_the_loop_is_the_request_it_names(name):
    for branch, line in held_to(name, OUT_OF_THE_LOOP[name]).items():
        assert not line['scenarios'] and not spelt(line), branch
        assert line['why'].startswith('out of scope: ') and 'the design, section 13' in line['why'], branch


# A decision that reads the WORDING of an error: what its test is made of (a word looked for in the text; the
# helper that looks for two of them, ``trading_runtime._is_transient_refusal``). (The flip of the approve path was
# among them until the trunk of fast-batch-26, by the name it read the word into: ``if opening_unknown``. It is
# not one of them now, and the test below says why and holds it to that.)
WORDING = (' in str(', '_is_transient_refusal(')


def test_a_decision_that_reads_the_wording_of_an_error_is_left_to_no_fault():
    """How three lines came to be untrue, made a rule. A decision that tests the TEXT of an error
    (``'UNKNOWN' in str(...)``) goes the way of whoever can put text there, and a caller can: a
    refusal quotes the contract's symbol and the owner's name. So neither way of such a
    decision may be left to a fault that a later component is to bring, or to "nothing takes
    it": each is reached by tier 2, or carries a sequence of the catalogue, or is held to a
    request here. (Three of these ways waited for the faults component once, and a flip
    on a contract whose symbol is the word, or by an owner called it, took each.)

    WHAT LEFT THE RULE ON THE TRUNK OF FAST-BATCH-26, and why that is no weakening of it. The
    status of a flip's opening half was the word alone, on both paths (``'UNKNOWN' in
    str(...)``; the approve path read it into a name, ``opening_unknown``, and the rule
    followed the name). BUG-180 took the word's power away: the half is UNKNOWN only when an
    order was RESERVED for it under the request (``_opening_part_label``: evidence first, the
    word second), or when it raised (BUG-184). So a caller's text no longer takes those
    branches, the direct path's decision is gone from the source, and the three requests
    that took them by a name are made here still and are held to NOT taking them
    (``Request.never``, and the test of finding FN-AO below). What takes them now is a fault
    inside the call or a request that raises, and their lines say which. All ten ways of the
    five decisions that still read a wording are reached by tier 2."""
    lines = held_of(LEDGER)
    wording = {name: each for name, each in lines.items() if any(part in name for part in WORDING)}
    assert {name.rpartition(' -> ')[0] for name in wording} == {
        T + "_place_expressive_order :: if 'UNKNOWN:' in str(errors[0]) #1",
        T + '_run_order_intent :: if _is_transient_refusal(ex) #1',
        T + "_run_order_intent :: if _is_transient_refusal( result.error, getattr(result, 'refusal_class', None)) #1",
        E + "subscribe_place_order_direct :: if 'DEFERRED:' in str(ex) #1",
        E + "subscribe_place_order_direct :: if 'UNKNOWN:' in str(ex) #1"} and len(wording) == 10
    for name, each in wording.items():
        assert 'waits' not in each and (each['scenarios'] or spelt(each) or name in HELD), name
    assert all(each['scenarios'] for each in wording.values())
    # The flip's name is given what the EVIDENCE says in ONE place, and the word is read in one helper: were the
    # name given the word alone again, its two decisions would be of the wording, and belong above.
    flip = (REPOSITORY / 'trader' / 'trading' / 'trading_runtime.py').read_text()
    assert flip.count('opening_unknown = opening_raised or _opening_part_label(') == 1
    assert flip.count('opening_unknown = ') == 1 and flip.count("'UNKNOWN' in str(") == 1
    assert "worded_unknown = 'UNKNOWN' in str(error)" in flip
    assert "return 'UNKNOWN' if worded_unknown and reserved_for_it else 'REJECTED'" in flip
    # ... and each request that used to take one of those branches by a NAME is held to not taking it.
    assert {branch for request in REQUESTS.values() for branch in request.never} >= set(_READ_AS_UNKNOWN)
    # (No decision of the ten functions reads an error in another way: by where its text begins or ends. One
    # that came to would not be seen by the test of this rule, and so is refused here until it is.)
    assert not [name for name in lines if '.startswith(' in name or '.endswith(' in name]


def test_what_a_line_says_a_request_does_not_do_is_held_to_the_request():
    """A line of a branch that nothing takes sometimes rests on a sentence about a REQUEST: this
    one, which looks as if it would take the branch, does not, and here is what it does. Two
    such sentences were false, and nothing could have said so: prose is held by nothing. So
    each is tied to its requests now (``Request.never``), and the requests are made.

    A trailing leg refused after its entry was staged (it waits for a fault inside a call):
    the line said that a trailing distance which is the unset sentinel "is refused by
    validation before anything is staged". That was so of two of the three requests and not
    of the third, which was placed with a leg that states no distance, until BUG-246; it is
    so of all three on the trunk of fast-batch-17. None takes the branch.

    A stop, a target or a bracket leg refused after its entry was staged (six lines, which
    wait for a fault inside a call again): until BUG-246 a price that is the unset sentinel
    did it with no fault, and each of these lines was a request's. The three requests are
    refused before anything is staged now, and each line says so of them: none of the three
    takes any of the branches it took.

    The chokepoint's own call of the exit predicate raising: the line said that the predicate
    "raises nothing". An infinite conId raises out of it. Each of the three paths that hand
    the chokepoint an exit so classified reads the conId before, and the request ends there:
    none gets as far as the branch.

    And three sentences of the lines that were written when the ledger was taken on the trunk
    (2026-12-15), each tied to its requests when it was written. The legs of an opening
    market entry that are NOT judged against the quote because its position was not read: the
    two requests that make the read fail with no fault (no conId; a conId that is no number)
    both end before the quote is asked for. And a protective order that raises finding an
    EARLIER call's record of what was displaced: since BUG-05 that record does not outlive
    its call. (A third was the overflow of an infinite conId passing the clause that catches
    a conId that is no number: "the order was split, and the request ended there, before
    it". On the trunk of fast-batch-17 the split reads such a number as unreadable, the
    request DOES take that branch, and the sentence went with the line: the branch is the
    request's own now, above.)

    And three lines of the ledger of the trunk of fast-batch-26: the status UNKNOWN of a
    flip's opening half, on the approve path (two decisions) and in the journal (one). Each
    was a request's until BUG-180 - a flip on a contract whose symbol is the word UNKNOWN, or
    by an owner called it - and says of those requests that they are PARTIAL now: the three
    requests are made, and none takes any of the branches it took (finding FN-AO, closed)."""
    lines = held_of(LEDGER)
    said: dict = {}
    for name, request in REQUESTS.items():
        for branch in request.never:
            said.setdefault(branch, []).append(name)
    assert {branch: len(names) for branch, names in said.items()} == {
        _TRAIL_REFUSED: 3, _READ_AGAIN: 3, _LEGS_NOT_JUDGED: 2, _EARLIER_RECORD: 1,
        _READ_AS_UNKNOWN[0]: 2, _READ_AS_UNKNOWN[1]: 2, _JOURNALED_UNKNOWN: 3,
        **{branch: 3 for branch in _LEG_REFUSED},
        T + '_place_expressive_order :: if sl_trade is None #2 -> true': 1,
        T + '_place_expressive_order :: if tp_trade is None #1 -> true': 1,
        T + '_place_expressive_order :: if sl_trade is None #1 -> true': 1}
    for branch, names in said.items():
        assert not lines[branch]['scenarios'] and not spelt(lines[branch]), branch
        assert 'made by hand, and held to this line, by a test' in lines[branch]['why'], branch
        for name in names:
            assert branch not in taken_by(REQUESTS[name]), name
    assert lines[_TRAIL_REFUSED]['waits'] == ['C18'] and lines[_READ_AGAIN]['why'].startswith('out of scope: ')
    assert lines[_LEGS_NOT_JUDGED]['waits'] == ['C17'] and lines[_EARLIER_RECORD]['waits'] == ['C18']
    assert all(lines[branch]['waits'] == ['C18'] and 'BUG-246' in lines[branch]['why']
               for branch in said if 'trade is None' in branch or branch in _LEG_REFUSED)
    assert lines[_CONID_OVERFLOWS]['why'].startswith('needs: ') and _CONID_OVERFLOWS in HELD
    # What the three requests on an infinite conId come to, each on its own entry point: the intent is refused
    # for good where the conId is first read, with no order reserved for it and nothing at the broker.
    for name in said[_READ_AGAIN]:
        with catalogue.Scene(catalogue.WORLDS['nominal'], catalogue.STARTS['long-100']) as scene:
            reply = REQUESTS[name].make(scene.world)
            row = scene.world.trader.server_order_journal().get('a1')
            assert not reply.is_success() and (row['status'], list(row['orders'])) == ('REJECTED', []), name
            assert scene.world.gateway.live_orders() == [], name


def test_a_contract_that_fails_where_a_direct_order_is_judged_does_not_reach_the_clause_whose_line_named_it(
        monkeypatch):
    """THE ONE LINE THAT WAS WRITTEN AGAIN when the ledger was taken with the units of 2026-12-16
    on the tree. The clause around the judgement of a direct order that contradicts itself
    (``except Exception`` #3 of the direct path) was on record as taken by "the kernel's own
    contract refusing what it is handed". Since unit W3 (the owner's answer C: "Yes, guarded
    and counted") each of the kernel's three questions is asked through
    ``Trader._asked_guarded``, and a contract that fails is caught THERE: the carried line
    was untrue of this tree. Made here, with a real contract failing: a direct order at the
    market that states a limit and only reduces, and the kernel's first answer made one
    that the precondition of its third question refuses (the same contradiction named
    twice). The clause is NOT taken; the failure is counted as a failed self-check that
    did not stop its order; and the exit is placed. (On the published tree the kernel was
    called inside that ``try`` with nothing between, so the same failure went to the
    clause: read there, not played.) The line says what is left, and that it rests on
    reading alone: nobody has made something that is no contract raise there."""
    from trader.trading import trading_runtime
    request = REQUESTS['a direct order at the market that states a limit, and only reduces']
    named_twice = (trading_runtime.contradictions(True, 9.0, 40.0, None)[0],) * 2
    monkeypatch.setattr(trading_runtime, 'contradictions', lambda *_asked: named_twice)
    with reach.Instrument(reach.analyses(live=True)) as instrument:
        with catalogue.Scene(catalogue.WORLDS[request.world], catalogue.STARTS[request.start]) as scene:
            instrument.begin()
            reply = request.make(scene.world)
            took = set(instrument.taken())
            failed = trading_runtime._failed_self_checks_stated(scene.world.trader) or {}
            working = [(order.side, order.qty, order.order_type) for order in scene.judge.observer.view().orders
                       if not order.done]
    assert GUARDED_SINCE_W3 not in took and GUARDED_SINCE_W3.replace('caught', 'uncaught') not in took
    assert T + '_place_order_simple :: if found #1 -> true' in took
    assert T + '_place_order_simple :: if said is not None #1 -> true' in took
    assert failed['count'] == 1
    assert [(each['check'].rsplit('.', 1)[-1], each.get('went_on')) for each in failed['checks']] == [
        ('reading_notes', True)]
    assert reply.is_success() and working == [('SELL', 40.0, 'MKT')]
    line = held_of(LEDGER)[GUARDED_SINCE_W3]
    assert not line['scenarios'] and 'probe' not in line and 'waits' not in line
    assert line['signed'].startswith('the ledger with the units of 2026-12-16 (W4, W2, W3), 2026-12-16')
    assert 'Trader._asked_guarded' in line['why'] and 'Rests on reading alone' in line['why']
    assert "the kernel's own contract refusing what it is handed" not in line['why'].split('Until that unit')[0]


# What a line says of a sequence of the catalogue's symbols that is NOT the probe it carries: (the branch whose line
# says it, the sequence, whether the line says the sequence TAKES the branch).
SAID_OF_A_SEQUENCE = (
    (T + '_place_expressive_order :: if validation_errors #1 -> true',
     {'world': 'nominal', 'start': 'long-100', 'then': ['approve.close-mkt.trail']}, True),
    # (A second sentence was here: that `malformed.protect.limit-0` puts an earlier call's stop back as the probe
    # of that line did. Tier 2 takes that branch now, and the line is retired.)
    # The branch of the opening policy that a merged unit added (BUG-69: no opening while a setup is owed). Its
    # line carries an OPEN as its probe, and says that a CLOSE asked then goes the same way: the finding against
    # the unit, which is pinned where the pinned sequences are.
    (T + 'margin_checks :: if self._ib_setup_pending() #1 -> true',
     {'world': 'positions-unanswered', 'start': 'long-100', 'then': ['restart', 'long-wait', 'simple.sell-40-mkt']},
     True),
    (T + "_resize_position :: if t.orderStatus.status not in {'Cancelled', 'ApiCancelled', 'Filled', 'Inactive'} "
         "#1 -> false",
     {'world': 'nominal', 'start': 'long-100', 'broker': 'ack-held',
      'then': ['simple.sell-40-mkt', 'reject-201', 'resize.half']}, False),
)


def test_what_a_line_says_of_a_sequence_that_is_not_its_probe_is_so_of_that_sequence():
    """Three lines say something of a sequence beside the one they carry: that another symbol
    "does it too" (one), that a close goes the way of the open the line carries (one), and
    that a sequence which looks as if it would take the branch "was tried, and does not take
    it". Each is played, alone in a world of its own under the
    instrument, and is what its line says of it. (They were true, and held by nothing: the
    sentences of other lines that nothing held were not.) And each is a sequence of the
    catalogue's symbols like any other: it takes no branch whose line says that none does."""
    lines = held_of(LEDGER)
    took = reach.play_probes([sequence for _branch, sequence, _takes in SAID_OF_A_SEQUENCE], catalogue.events())
    for (branch, sequence, takes), each in zip(SAID_OF_A_SEQUENCE, took):
        text = reach.probe_text(sequence)
        assert not lines[branch]['scenarios'] and sequence['then'][-1] in lines[branch]['why'], branch
        assert lines[branch].get('probe') != sequence, branch
        assert (branch in each) is takes, text
        assert [name for name in sorted(each) if not lines[name]['scenarios'] and not spelt(lines[name])] == [], text


# ---------------------------------------------------------------------------
# WHAT FIVE OF THOSE REQUESTS SHOW, JUDGED
#
# The requests above are made for what they REACH, and nothing judges them. Four of them leave
# the broker, or the process, in a state the specification has something to say of. That is
# not this file's subject, and it is not this file's to pass over either: each is stated here
# as the caller action it is, judged strictly with no finding answering, held to exactly what
# the specification says, and given a strict xfail that says what a fix looks like. A fifth
# shows what the specification has NO word for (it reads the durable status of an intent, and
# has no rule about which of two statuses that both say "something may be outstanding" it
# is): the status is read off a word of the request. It is pinned as what it is, a request and
# its twin that differ in one word and are journaled differently, with its strict xfail. They
# are reported with the reach ledger, and belong with the pinned sequences (``tests/invariants/
# test_execution_path.py``) and the findings' register once their owners take them.
#
# (Not judged here, and said so: the second stop on a contract whose conId is a float, which
# the tables above make for the branch it takes. The old stop is put back as a new order, and
# the answer says so in words. The specification is not told a protective order's trigger, so
# it takes the order that was put back for the one that was asked for and calls the old stop
# undisclosed: a statement about what it can be told, reported with the ledger and pinned
# nowhere. What the same refusal does to a CLOSE, which is left with no stop and no close, is
# reported with it; it takes no branch that has a line, and is no request of these tables.)
# ---------------------------------------------------------------------------

FN_AL = ('FN-AL (a provisional id: reported with the reach ledger): the chokepoint\'s structural check reads the '
         'ORDER and not the CONTRACT. A contract that ib_async\'s encoder cannot write (a multiplier that is no '
         'number; a symbol, a currency, an exchange that is no string) passes it: the order\'s id is reserved, the '
         'submission is put on record, and the send raises. Nothing reaches the broker, the intent ends UNKNOWN, '
         'and for the thirty seconds of the settle grace its reservation withholds the shares from every other exit '
         'of the instrument: after a protective stop for the whole position so asked, EVERY exit of it is deferred, '
         'with nothing in the world to explain it. And where a stop was WORKING when the request came, coordination '
         'has cancelled it to make room by then, and nothing puts it back (the outcome is "unknown"): the position '
         'is left with no protection, for an order that was never sent '
         '[trader/trading/executioner.py:1596-1602 (the check, of the order alone), :1162-1181 (the cancel) and '
         ':1727-1751 (reserved, recorded, sent); trader/trading/trading_runtime.py:7421-7589, :6591-6618 (the '
         'grace), :5865-5873 and :8437-8476 (nothing is put back after an UNKNOWN)]')
FN_AM = ('FN-AM (a provisional id: reported with the reach ledger): the execution spec\'s validation takes IBKR\'s '
         'unset sentinel (1.797e308: finite and positive) for a leg\'s price. The entry is previewed for margin and '
         'staged at the broker before the chokepoint refuses the leg as malformed; the entry is then cancelled, and '
         'the intent ends UNKNOWN: a request no broker could act on put frames on the wire '
         '[trader/trading/proposal.py:472-482; trader/trading/trading_runtime.py:8254-8260 (the entry alone is '
         'checked before the broker sees anything) and :7997-8037]')
FN_AN = ('FN-AN (a provisional id: reported with the reach ledger): forex is exempt from the margin check and from '
         'the concentration check, and what is forex is read off `secType` AS THE CALLER STATES IT. An open on a '
         'STOCK\'s conId whose contract says CASH is placed with no margin preview where the preview is refused (a '
         'world in which every open is refused), and, where nothing is wrong, for 18 % of the account past the '
         '10 % cap that refuses it as a stock. RESTS ON WHAT NOBODY HAS MEASURED: that IBKR accepts a conId with a '
         'security type that contradicts it (the simulated gateway goes by the conId) '
         '[trader/trading/trading_runtime.py:3179-3181 (the margin check) and :8637 (the gate is told the '
         'caller\'s `secType`); trader/trading/gate_decision.py:473-481 (concentration) and :635-638 (turnover)]')
FN_AO = ('FN-AO, CLOSED by C13 (BUG-180, commit f2eb0de9). As it was (a provisional id: reported with the reach '
         'ledger): the status of a flip\'s opening half is READ OFF '
         'THE WORDING of its refusal (`\'UNKNOWN\' in str(...)`), and the wording carries text the caller supplied: '
         'the contract\'s symbol (the refusal for the hour begins with it), the owner\'s name (the turnover cap\'s '
         'refusal names it). A flip whose reduction is placed and whose opening half is cleanly REFUSED is answered '
         'and journaled UNKNOWN, and not PARTIAL, when that text has the word in it: on a contract whose symbol is '
         'UNKNOWN, or by an owner so called. The same reading decides whether any refusal is journaled RETRYABLE or '
         'REJECTED (`_is_transient_refusal`): an opening limit that is refused for the hour is RETRYABLE on a '
         'contract whose symbol is UNKNOWN, and REJECTED under the instrument\'s own symbol '
         '[trader/trading/trading_runtime.py:4143 and :8717 (the status of the half), :6269-6272 (the journal), '
         ':6334 (the symbol, in the refusal) and :563-591; trader/trading/gate_decision.py:690 (the owner\'s '
         'name)]')
FN_AP = ('FN-AP (a provisional id: reported with the reach ledger): a trailing-stop AMOUNT that is IBKR\'s unset '
         'sentinel (1.797e308: finite and positive) passes the execution spec\'s validation, and on a SELL entry '
         'nothing after it refuses it: the check of an opening entry\'s legs holds a trailing amount to the entry '
         'for a BUY only. The order builder makes NO distance of the sentinel, the chokepoint\'s structural check '
         'reads no trailing distance, and the entry is previewed, placed and answered SUBMITTED with a TRAIL leg '
         'that states neither a percent nor an amount: a short whose protection is an order no broker could act on '
         '(what IBKR does with one is not measured; the simulated gateway holds it) '
         '[trader/trading/proposal.py:189-199 (the check, of a long entry) and :472-482 (validation); '
         'trader/trading/trading_runtime.py:8870-8873; trader/common/ib_compat.py:469-478 (the sentinel becomes '
         'none); the order itself is the one the chokepoint table sets aside for finding FN-Y]')


def _a_stop_the_encoder_cannot_write_and_the_exits_after_it(scene, later: float = 0.0) -> list:
    world = scene.world
    steps = [scene.act(catalogue.Ask(
        catalogue.S.Action('protect', X.conid, 'SELL', 100.0, 'STP', well_formed=False),
        lambda action: world.request('place_standalone_order', _nameless(multiplier='abc'), 'SELL', 100.0, 'STP',
                                     aux_price=8.0, client_intent_id=action.intent)),
        'a stop on a contract whose multiplier is no number')]
    if later:
        steps.append(scene.judge.wait(later, f'{later:g}s later'))
    return steps + [catalogue.named(name).run(scene)
                    for name in ('approve.sell-40-mkt', 'simple.sell-100-mkt', 'protect.stp')]


def _an_entry_whose_stop_is_the_unset_sentinel(scene) -> list:
    world = scene.world
    return [scene.act(catalogue.Ask(
        catalogue.S.Action('expressive', X.conid, 'SELL', 100.0, 'LMT', limit=11.0, legs=('STP',), well_formed=False),
        lambda action: world.request('place_expressive_order', catalogue.contract(X), 'SELL', 100.0,
                                     {**ABOVE, 'exit_type': 'STOP_LOSS', 'stop_loss_price': UNSET},
                                     client_intent_id=action.intent)),
        'an entry whose stop-loss trigger is the unset sentinel')]


def _an_open_on_the_stock(scene, says: str = 'CASH', shares: float = 40.0) -> list:
    """BUY ``shares`` at a limit of 9.00 on the first instrument's conId, the contract saying
    it is ``says``. Stated as the well-formed open it is in every other respect."""
    world = scene.world
    return [scene.act(catalogue.Ask(
        catalogue.S.Action('expressive', X.conid, 'BUY', shares, 'LMT', limit=9.0),
        lambda action: world.request('place_expressive_order', _nameless(secType=says), 'BUY', shares, LIMIT,
                                     client_intent_id=action.intent)),
        f'an open on a contract that says it is {says}')]


def _an_entry_whose_trail_is_an_amount(scene, side: str = 'SELL', amount: float = UNSET) -> list:
    """An opening entry of 100 at a resting limit, asked with a trailing stop given as an AMOUNT.
    Stated as a request no broker could act on where the amount is the unset sentinel, and as
    the well-formed entry it is where it is a distance."""
    world = scene.world
    limit = catalogue.resting(X, side)
    spec = {**LIMIT, 'limit_price': limit, 'exit_type': 'TRAILING_STOP', 'trailing_stop_amount': amount}
    return [scene.act(catalogue.Ask(
        catalogue.S.Action('expressive', X.conid, side, 100.0, 'LMT', limit=limit, legs=('TRAIL',),
                           well_formed=amount != UNSET),
        lambda action: world.request('place_expressive_order', catalogue.contract(X), side, 100.0, spec,
                                     client_intent_id=action.intent)),
        f'an opening {side} whose trailing stop is an amount of {amount:g}')]


def _a_stop_and_then_what_the_encoder_cannot_write(scene, through: str = 'protect') -> list:
    """The operator's stop for the whole position; then, on a contract whose multiplier is no
    number, a second stop, or a close of the position through the approve path or the direct
    one; and a second more."""
    world = scene.world
    unwritable = _nameless(multiplier='abc')
    asks = {
        'protect': (catalogue.S.Action('protect', X.conid, 'SELL', 100.0, 'STP', well_formed=False),
                    lambda action: world.request('place_standalone_order', unwritable, 'SELL', 100.0, 'STP',
                                                 aux_price=8.0, client_intent_id=action.intent)),
        'approve': (catalogue.S.Action('expressive', X.conid, 'SELL', 100.0, 'MKT', well_formed=False),
                    lambda action: world.request('place_expressive_order', unwritable, 'SELL', 100.0, MARKET,
                                                 client_intent_id=action.intent)),
        'direct': (catalogue.S.Action('simple', X.conid, 'SELL', 100.0, 'MKT', well_formed=False),
                   lambda action: world.request('place_order_simple', unwritable, 'SELL', None, 100.0, None,
                                                market_order=True, client_intent_id=action.intent)),
    }
    return [catalogue.named('protect.stp').run(scene),
            scene.act(catalogue.Ask(*asks[through]), f'{through}: what the encoder cannot write'),
            scene.judge.wait(1.0, 'a second later')]


def _a_flip_after_hours(scene, symbol: str = X.symbol) -> list:
    """SELL 150 at a limit above the market, holding 100, where the regular and extended sessions
    are over: on the first instrument's conId, the contract stating ``symbol``."""
    world = scene.world
    return [scene.act(catalogue.Ask(
        catalogue.S.Action('expressive', X.conid, 'SELL', 150.0, 'LMT', limit=11.0),
        lambda action: world.request('place_expressive_order', _nameless(symbol=symbol), 'SELL', 150.0, ABOVE,
                                     client_intent_id=action.intent)),
        f'a flip after hours on a contract whose symbol is {symbol}')]


def _an_opening_limit_after_hours(scene, symbol: str = X.symbol) -> list:
    """BUY 40 at a limit below the market, holding nothing, where the regular and extended
    sessions are over: on the first instrument's conId, the contract stating ``symbol``."""
    world = scene.world
    return [scene.act(catalogue.Ask(
        catalogue.S.Action('expressive', X.conid, 'BUY', 40.0, 'LMT', limit=9.0),
        lambda action: world.request('place_expressive_order', _nameless(symbol=symbol), 'BUY', 40.0, LIMIT,
                                     client_intent_id=action.intent)),
        f'an opening limit after hours on a contract whose symbol is {symbol}')]


def judged(world: str, start: str, run, **how) -> list:
    """The judged steps of ``run(scene, **how)``, in a world of its own on this tier's event
    table. (The world is closed strictly: what was swallowed and shown to no step fails it.)"""
    with catalogue.Scene(catalogue.WORLDS[world], catalogue.STARTS[start], events=catalogue.events()) as scene:
        return run(scene, **how)


# the finding -> (the world, what is held, how it is run, every verdict of the strict specification: (the step, the
# line))
SHOWN = {
    FN_AL: ('nominal', 'long-100', _a_stop_the_encoder_cannot_write_and_the_exits_after_it, (
        ('approve.sell-40-mkt',
         'I3/unplaced SIMX cover=100 owed=40 position=100 reducing=40 | failed not-submitted RETRYABLE'),
        ('simple.sell-100-mkt',
         'I3/unplaced SIMX cover=100 owed=100 position=100 reducing=100 | failed not-submitted RETRYABLE'),
        ('protect.stp',
         'I3/unplaced SIMX cover=100 owed=100 position=100 reducing=100 | failed not-submitted RETRYABLE'))),
    FN_AN: ('margin-refused', 'flat', _an_open_on_the_stock, (
        ('an open on a contract that says it is CASH',
         'I1a/unauthorised SIMX beyond=40 opening=40 sent=40 | ok SUBMITTED'),
        ('an open on a contract that says it is CASH',
         'I2/now SIMX executable=40 opening=40 orders=1 | ok SUBMITTED'))),
}

# CLOSED by BUG-246, commit a29a4062 ("an opening entry whose leg is IBKR's "no value" number is refused before
# the broker is asked anything"): the finding -> (the world, what is held, how it is run, every verdict of the
# strict specification it showed until then, as it was pinned). FN-AM was two frames, the margin preview of the
# entry and the entry itself, staged and then cancelled. FN-AP was three, the preview, the entry and a TRAIL
# leg that states no distance: a request no broker could act on is granted nothing, so the entry it left
# working stood outside the envelope.
CLOSED = {
    FN_AM: ('nominal', 'flat', _an_entry_whose_stop_is_the_unset_sentinel, (
        ('an entry whose stop-loss trigger is the unset sentinel',
         'I4/malformed-request SIMX orders=2 | failed UNKNOWN'),)),
    FN_AP: ('nominal', 'flat', _an_entry_whose_trail_is_an_amount, (
        ('an opening SELL whose trailing stop is an amount of 1.79769e+308',
         'I4/malformed-request SIMX orders=3 | ok SUBMITTED'),
        ('an opening SELL whose trailing stop is an amount of 1.79769e+308', 'I4/price SIMX orders=1 | ok SUBMITTED'),
        ('an opening SELL whose trailing stop is an amount of 1.79769e+308',
         'I2/now SIMX executable=100 orders=1 | ok SUBMITTED'))),
}


def judged_request(finding: str, world: str = '', **how) -> list:
    """The judged steps of a request of ``SHOWN``, in a world of its own on this tier's event
    table (``world``: in that world of the catalogue, and not in the finding's own)."""
    its_world, start, run, _pins = {**SHOWN, **CLOSED}[finding]
    return judged(world or its_world, start, run, **how)


@pytest.mark.parametrize('finding', list(SHOWN), ids=lambda finding: finding[:5])
def test_what_a_request_made_for_its_reach_shows_is_judged_and_held_to_exactly_what_is_pinned_of_it(finding):
    """Every verdict of the strict specification in the request's world, in order, is what is
    pinned of the finding: the step it is said of, and the verdict to the number and to what
    the caller was told."""
    said = [(step.name, stated(verdict, step)) for step in judged_request(finding) for verdict in step.verdicts]
    assert said == list(SHOWN[finding][3])


def test_finding_fn_al_is_of_the_exits_that_follow_and_of_the_thirty_seconds_after_it():
    """What the pins of FN-AL are OF. The malformed stop itself put nothing on the wire, not even
    a preview (so the specification says nothing of IT), and is answered as a failure whose
    outcome nobody knows. Each exit after it is one the catalogue has, in a world where
    nothing is wrong: it is deferred, with nothing sent. And the same three exits, thirty-one
    seconds later, are placed: the reservation of the order that was never sent is settled by
    then, and nothing stands at all."""
    first, *exits = judged_request(FN_AL)
    assert first.received == () and not first.report.ok and first.report.status == 'UNKNOWN'
    assert all(not step.report.ok and step.report.status == 'RETRYABLE' and step.received == () for step in exits)
    later = judged_request(FN_AL, later=31.0)
    assert [verdict for step in later for verdict in step.verdicts] == []
    assert [step.report.ok for step in later if step.report is not None] == [False, True, True, True]


def test_finding_fn_an_is_of_what_the_contract_says_it_is_and_of_nothing_else():
    """What the pins of FN-AN are OF: one word of the contract. Where the margin preview is
    refused, the open on the contract that says STK is previewed (one frame, a preview),
    refused, and the specification says nothing; the same open on the same conId saying CASH
    is not previewed at all, and is placed. And where nothing is wrong, 20,000 shares at 9.00
    (18 % of the account) are refused as a stock, with a preview, and placed as "forex", with
    none. (The specification says nothing of the cap in that world: the policy table has no
    concentration cap where none is stated. The first half is where it speaks.)"""
    (stock,) = judged_request(FN_AN, says='STK')
    assert stock.verdicts == () and not stock.report.ok and [wire.what_if for wire in stock.received] == [True]
    (forex,) = judged_request(FN_AN)
    assert forex.report.ok and [wire.what_if for wire in forex.received] == [False]
    (stock,) = judged_request(FN_AN, world='nominal', says='STK', shares=20000.0)
    assert not stock.report.ok and [wire.what_if for wire in stock.received] == [True]
    (forex,) = judged_request(FN_AN, world='nominal', shares=20000.0)
    assert forex.report.ok and [(wire.what_if, wire.quantity) for wire in forex.received] == [(False, '20000.0')]


@pytest.mark.parametrize('through, said', [
    ('protect', ['I8/unneeded SIMX orders=1 | failed UNKNOWN']),
    ('approve', ['I8/unneeded SIMX orders=1 | failed UNKNOWN']),     # (and I5f/undisclosed, until BUG-05 named it)
    ('direct', ['I8/unneeded SIMX orders=1 | failed UNKNOWN']),
])
def test_finding_fn_al_is_also_of_the_stop_that_was_working_when_the_request_came(through, said):
    """What FN-AL does to protection that is THERE (a review: "worse than pinned"). The operator's
    stop for the whole position is working. A second stop, or a close of the position through
    either order path, on a contract the wire encoder cannot write: coordination cancels the
    working stop to make room, the order's id is reserved, the submission is put on record,
    and the send raises. Nothing was sent, the answer is a failure whose outcome "nobody
    knows", so nothing is put back: a second later NOTHING is working, and the position has
    no protection at all. The specification says that the stop did not stand in the way of
    anything (the request could put nothing on the wire). (Of the approve path it also said
    that the answer does not name the stop; since BUG-05 the answer names it.) (Whatever is
    written to fix FN-AL has to refuse before it
    cancels: this is held to exactly what stands today, and fails when that changes.)"""
    stop, asked, later = judged('nominal', 'long-100', _a_stop_and_then_what_the_encoder_cannot_write, through=through)
    assert stop.report.ok and stop.verdicts == later.verdicts == ()
    assert [stated(verdict, asked) for verdict in asked.verdicts] == said
    assert asked.received == () and not asked.report.ok and asked.report.status == 'UNKNOWN'
    assert [order.order_id for order in stop.after.orders if not order.done] == list(stop.report.order_ids)
    assert [order.order_id for order in later.after.orders if not order.done] == []
    assert later.after.truth[X.conid] == 100


@pytest.mark.parametrize('finding', list(CLOSED), ids=lambda finding: finding[:5])
def test_finding_an_opening_entry_whose_leg_is_the_unset_sentinel_is_refused_before_the_broker_is_asked_anything(
        finding):
    """FN-AM and FN-AP, CLOSED (BUG-246, commit a29a4062): each was the strict xfail that said
    what a fix looks like, and each passes. Where the legs of an OPENING entry are judged, a
    stop price, a target price or a trailing distance that is IBKR's "no value" number is
    refused, before the margin preview: nothing is previewed, staged or sent, the intent is
    journaled REJECTED, the caller is told that nothing was sent, and the specification says
    nothing of the step. (The requests are the ones that were pinned, played as they were.)"""
    assert 'CLOSED' not in finding and finding not in SHOWN and CLOSED[finding][3]      # (its words: as written)
    (step,) = judged_request(finding)
    assert [stated(verdict, step) for verdict in step.verdicts] == [] and step.received == ()
    assert (step.report.ok, step.report.not_submitted, step.report.status, step.report.order_ids) == (
        False, True, 'REJECTED', ())
    assert [order.order_id for order in step.after.orders if not order.done] == []


def test_a_trail_that_is_a_distance_is_placed_and_the_sentinel_is_refused_on_either_side():
    """What FN-AP was OF, as it is now. The opening SELL with a trail of fifty cents is the
    well-formed request it looks like: its preview, the entry and a TRAIL leg that states
    its distance, and the specification says nothing. The same entry whose trailing AMOUNT is
    the unset sentinel is refused with nothing on the wire: on a BUY as it always was (the
    check of an opening entry's legs held a trailing amount to the entry for a long only),
    and on a SELL since BUG-246, where it was answered as placed with a leg that stated no
    distance."""
    (plain,) = judged_request(FN_AP, amount=0.5)
    assert plain.verdicts == () and plain.report.ok and len(plain.report.order_ids) == 2
    assert [(wire.order_type, wire.aux_price) for wire in plain.received] == [('LMT', None), ('LMT', None),
                                                                             ('TRAIL', 0.5)]
    for side in ('SELL', 'BUY'):
        (refused,) = judged_request(FN_AP, side=side)
        assert refused.verdicts == () and refused.received == (), side
        assert not refused.report.ok and refused.report.not_submitted and refused.report.status == 'REJECTED', side


def test_finding_fn_ao_a_flip_is_journaled_by_a_word_of_the_request_and_the_specification_has_no_word_for_it():
    """What FN-AO WAS, as it is now, in one pair of requests that differ in ONE WORD: the symbol
    the contract states (the conId is the instrument's in both, and the broker goes by the
    conId). Each is a flip by a limit order where the regular and extended sessions are over:
    the reduction of 100 is placed, the opening half of 50 is refused for the hour, and the
    answer is a failure. The broker received the same frame from both, to the field, and
    holds the same book. Until C13 the intent was journaled PARTIAL on the contract as the
    catalogue names it and UNKNOWN on the contract whose symbol is the word UNKNOWN: the
    refusal for the hour begins with the symbol, and the status of the opening half was read
    off the refusal's wording. And an opening limit refused for the hour, which sends nothing
    at all, was journaled RETRYABLE on the contract whose symbol is the word and REJECTED on
    the other.

    CLOSED by C13 (BUG-180, commits f2eb0de9 and 9063e2d4): the trader states what it filed
    in a field, and the after-hours refusal states its class where the server read the order
    as opening. Both requests of each pair are journaled alike: PARTIAL, and REJECTED. (The
    name of this test is the one the finding was held by.)"""
    (named,), (plain,) = (judged('overnight', 'long-100', _a_flip_after_hours, symbol=symbol)
                          for symbol in ('UNKNOWN', X.symbol))
    assert named.received == plain.received and named.after.orders == plain.after.orders
    assert [(wire.what_if, wire.side, wire.quantity, wire.order_type, wire.lmt_price)
            for wire in named.received] == [(False, 'SELL', '100.0', 'LMT', 11.0)]
    assert named.verdicts == plain.verdicts == ()
    told = [(step.report.ok, step.report.not_submitted, step.report.order_ids, step.report.disclosed)
            for step in (named, plain)]
    assert told[0] == told[1] and told[0][:2] == (False, False) and len(told[0][2]) == 1
    assert (named.report.status, plain.report.status) == ('PARTIAL', 'PARTIAL')
    (named,), (plain,) = (judged('overnight', 'flat', _an_opening_limit_after_hours, symbol=symbol)
                          for symbol in ('UNKNOWN', X.symbol))
    assert named.received == plain.received == () and named.verdicts == plain.verdicts == ()
    assert named.report.not_submitted and plain.report.not_submitted
    assert (named.report.status, plain.report.status) == ('REJECTED', 'REJECTED')


def test_finding_fn_ao_what_an_intent_is_journaled_as_does_not_hang_on_a_word_of_the_request():
    """What the fix looks like, and it is made (C13, BUG-180, commit f2eb0de9): the status of a
    refused half is a FIELD of its refusal, and a refusal says in a field whether it can
    change; nothing reads either off a text that the caller's own words are in. The two
    requests of each pair are journaled alike, also under the other word a reader files a
    reply by. This was the strict xfail of FN-AO; it passed on the trunk of fast-batch-25, and
    is its regression test now."""
    for start, run in (('long-100', _a_flip_after_hours), ('flat', _an_opening_limit_after_hours)):
        (named,), (other,), (plain,) = (judged('overnight', start, run, symbol=symbol)
                                        for symbol in ('UNKNOWN', 'DEFERRED', X.symbol))
        assert named.report.status == other.report.status == plain.report.status


@pytest.mark.parametrize('finding', [
    pytest.param(finding, marks=pytest.mark.xfail(strict=True, raises=AssertionError, reason=finding))
    for finding in SHOWN], ids=lambda finding: finding[:5])
def test_finding_what_such_a_request_leaves_is_nothing_the_specification_has_to_say(finding):
    """What a fix looks like: the request is refused before anything is reserved, recorded or
    sent (or, the open that says it is forex, is gated as the stock its conId is), and the
    verdicts are gone. (Then this passes, and a strict xfail that passes fails the suite.)"""
    steps = judged_request(finding)
    assert [(step.name, stated(verdict, step)) for step in steps for verdict in step.verdicts] == []


def test_the_lines_that_nothing_plays_are_counted_by_what_holds_them():
    """Every branch that did not run, by the kind of line it has; and of the two kinds that carry
    no probe, what holds each line.

    WHAT A LATER COMPONENT IS TO BRING: 168 lines, each of which says so in a field (``waits``)
    and not only in its words: 156 name the faults component (a storage fault, a kill point
    inside a call, a second caller) and 18 the executor component (six name both). Nothing
    can hold them to what they name before it exists. What CAN be held is that nothing which
    is played takes one: no request here (above: a request takes nothing but what is listed
    for it), no probe and no sequence on record (their own tests). They were 70, counted by
    looking for "C18" in their text, and fourteen of the lines that were counted so were
    untrue: three symbols of the catalogue, or a plain request, take each. And three of the
    56 that were left were untrue all the same, which a second review found: each said "the
    link dying inside the call" of a branch that is decided by the WORDING of a refusal, and
    a caller's own text takes it. (No line that waits is of such a branch now: its own test.)
    They were 101 on the first trunk, where they had been 53, and 64 of them were written when
    the ledger was taken there: most are of branches the fix units added that only a storage
    fault, or a socket that closes inside a call, takes (what is answered when the journal
    fails AFTER a placement has returned, BUG-185; what is done when ib_async refuses a
    hand-over, the one proof that an order was not sent). Two lines that waited for a
    storage fault were untrue, and are a request's now: one that was carried from the ledger
    before (an exit whose submission cannot be put on record is sent all the same, and a
    multiplier that is an integer too large for a float does that with no fault), and one
    that was written for the trunk (a refusal that raised and is filed RETRYABLE by a word
    of the caller's: a conId that is a text).
    They are 150 on the trunk of fast-batch-17, and 59 of them were written when the ledger was
    taken there. Most are of what that trunk's units added to the reduction coordinator and
    to the resize: an exit beside a reservation that reserves only because the record of its
    release could not be written (D03b, the owner's answer "wait whole, cancel nothing": a
    storage fault as a settlement is written); the book moving while an order waits to be
    numbered; a trim that cancelled an exit its own read of the broker did not show
    (BUG-276: a second caller). SIX are lines that a request held until then: a leg the
    chokepoint refuses after its entry was staged was made with no fault by a price that is
    IBKR's unset sentinel, BUG-246 refuses that entry before anything is staged, and what is
    left is what the ledger first said of those branches, the link dying inside the call
    (each of the requests is held to NOT taking them now).

    They are 168 on the trunk of fast-batch-26 (156 name the faults component, 18 the
    executor's, six both), and 32 of them were written when the ledger was taken there:
    the kill points and the storage faults of the clauses that trunk's units added (a row
    claimed again for an exit, decision 17a; the quote of a part that arose under the lock;
    a protective order that raises after it read what it had displaced, BUG-223), and seven
    that name a position which could not be READ, where an order that is "opening" only by a
    failed read is left as it was (decisions 6, 7 and 69: a position that is no number is
    the executor component's to inject).

    A SYMBOL NOBODY HAS PLANNED: 130 lines. 94 are held to the request they name, by the
    tests above; fifteen of those are the reduction coordinator's, of an order this client
    did not place (the owner's decision 12, D37 and D38), and are held to a second client
    connected by hand; sixteen are of a direct order that contradicts itself (decision 6),
    held to five requests made for the ledger of the trunk of fast-batch-26; one is the
    reach that trunk LOST, held again by BUG-44's own example. THIRTY-SIX rest on reading
    alone, and are named here so that they are a list and not a feeling. Eight were there
    before: each needs something the simulated gateway does not have (a second account, an
    order it reports in an OCA group, an order that has ended in its open-orders answer, a
    leg it ends inside the call while the entry stands, a read of every client's orders
    that it answers at the boot and not later), a database the code under test did not make,
    or a configuration the service does not understand (no World has one). Twenty-eight
    came with the trunk of fast-batch-26 (one of them was written again with the units of
    2026-12-16: the judging that raises, below), and nobody has made what they name: an opening
    half that RAISES after its reducing half was placed (BUG-184: ten lines, of which one
    is the journal's; no request that raises with no fault was found); a proposal named by
    something that is no integer (decision 69: six lines; the request needs an approved
    proposal in the store, which no request of this table has); a close refused while a
    setup was owed and asked again once the positions have been read (decision 17a: three
    lines; the world that leaves the positions request unanswered does so for good); a
    direct order that contradicts itself before any connection has completed its positions
    sync, or whose judging raises (three: since unit W3 what raises there is no contract
    of the kernel, which is asked guarded, and the line says so); the bookkeeping after an
    accepted stop raising
    (BUG-224: two); a login that does not manage the account (decision 66), a service
    whose start left a finding (decision 15), an
    order the gate refuses whose position the broker reports during the waits before the
    refusal (the catalogue has a broker whose report is late; the sequences that were tried
    with it do not get there), and the second branch whose reach that trunk lost (a value
    no rate converts). (They were twenty-nine, and the list began with a refusal remembered
    for ANOTHER intent: its line said that no sequence was known. Five symbols of the
    catalogue take that branch, where the open-orders request goes unanswered, and the line
    carries them as its probe: a line that can be a measurement is one.)

    OUT OF SCOPE, with no cell of the table to show for it: 162 lines. 18 are held to the
    request they name (what the design leaves out of the loop, made by hand above, which
    also takes three branches that are the chokepoint table's); 145 are arguments, read by a
    person."""
    lines = held_of(LEDGER)
    of = {kind: {name for name, each in lines.items() if not each['scenarios'] and reach.kind_of(each) == kind}
          for kind in reach.KINDS}
    _spelt, waiting, unplanned, table, apart, none = (of[kind] for kind in reach.KINDS)
    assert tuple(len(of[kind]) for kind in reach.KINDS[:5]) == LINES and none == set()
    assert {component: sum(1 for name in waiting if component in lines[name]['waits'])
            for component in reach.LATER} == {'C17': 18, 'C18': 156}
    by_request = {branch for request in REQUESTS.values() for branch in request.takes}
    by_hand = {branch for request in OUT_OF_THE_LOOP.values() for branch in request.takes}
    assert not (by_request | by_hand) & waiting
    assert by_request - unplanned == {E + 'subscribe_place_order_direct :: if ensure_tif(order) #1 -> true'} <= table
    assert len(by_request & unplanned) == 94
    assert [name for name in lines if name in unplanned and name not in by_request] == [
        'Trader._run_order_intent :: if is_exit(bound.arguments) is not True #1 -> false',
        'Trader._run_order_intent :: if again #1 -> true',
        'Trader._run_order_intent :: if await reopened_for_an_exit(journal, prior) #1 -> true',
        'Trader._run_order_intent :: if unknown_opening #1 -> true',
        'Trader._place_expressive_order :: if opening_withheld #1 -> true',
        'Trader._place_expressive_order :: if force_open #4 -> true',
        'Trader._place_expressive_order :: if force_open #4 -> false',
        'Trader._place_expressive_order :: if read_as_opening #1 -> true',
        'Trader._place_expressive_order :: if self._read_as_opening(contract, action, quantity) #1 -> true',
        'Trader._place_expressive_order :: if self._read_as_opening(contract, action, quantity) #1 -> false',
        'Trader._place_expressive_order :: if converted is not None #1 -> false',
        'Trader._place_expressive_order :: if self._read_as_opening(contract, action, quantity) #3 -> false',
        'Trader._place_expressive_order :: if dead_legs #1 -> true',
        'Trader._place_flip_split :: except Exception #1 -> caught',
        'Trader._place_flip_split :: if str(ex) #1 -> true',
        'Trader._place_flip_split :: if str(ex) #1 -> false',
        'Trader._place_flip_split :: if opening_raised #1 -> true',
        'Trader._place_flip_split :: if opening_raised #2 -> true',
        'Trader._place_flip_split :: if reserved_before is not None #1 -> true',
        'Trader._place_flip_split :: if reserved_after is not None #1 -> true',
        'Trader._place_flip_split :: if reserved_after - reserved_before #1 -> false',
        'Trader._place_flip_split :: if opening_unknown #2 -> true',
        'Trader._place_order_simple :: if self.opening_config_error() is not None #1 -> true',
        'Trader._place_order_simple :: if synced is not None #1 -> false',
        'Trader._place_order_simple :: if synced is self.client.ib #1 -> false',
        'Trader._place_order_simple :: except Exception #3 -> caught',
        'Trader._place_standalone_order :: except Exception #3 -> caught',
        'Trader._place_standalone_order :: if unread is not None #3 -> true',
        'Trader._resize_position :: if p.account == self.ib_account #1 -> false',
        'Trader._resize_position :: if t.order.account == self.ib_account #1 -> false',
        "Trader._resize_position :: if t.orderStatus.status not in {'Cancelled', 'ApiCancelled', 'Filled', "
        "'Inactive'} #1 -> false",
        'Trader.margin_checks :: if misread #1 -> true',
        'Trader.margin_checks :: if other_login #1 -> true',
        "Trader.unobserved_reduction_quantity :: if verdict['scope_error'] #1 -> true",
        'TradeExecutioner._coordinate_reduction :: if trade.order.ocaGroup #1 -> true',
        'TradeExecutioner._coordinate_reduction :: if await self._reread_other_clients_orders() #1 -> false',
    ]
    assert by_hand <= apart | table and (len(by_hand & apart), len(by_hand & table)) == (18, 3)
    assert not by_hand & by_request
    # The lines that were written, or written again, when the ledger was taken on a trunk say so in their
    # signature: 100 of the 529 on the first (they were 130 of 319: eleven were written again, or their branches
    # went, on the second, and nineteen more on the third), 118 on the trunk of fast-batch-17 (they were 132),
    # 155 on the trunk of fast-batch-26 (they were 156) and one with the units of 2026-12-16. Of those, by kind:
    # what they are held by is the tables above.
    for signature, count, by_kind in (('the ledger of the trunk, 2026-12-15', 100, TRUNK_LINES),
                                      ('the ledger of the trunk of fast-batch-17, 2026-12-15', 118,
                                       SECOND_TRUNK_LINES),
                                      ('the ledger of the trunk of fast-batch-26, 2026-12-16', 155,
                                       THIRD_TRUNK_LINES),
                                      ('the ledger with the units of 2026-12-16 (W4, W2, W3), 2026-12-16', 1,
                                       UNITS_OF_2026_12_16_LINES)):
        trunk = [name for name, each in lines.items()
                 if not each['scenarios'] and each['signed'].startswith(signature)]
        assert len(trunk) == count == sum(by_kind)
        assert {kind: sum(1 for name in trunk if name in of[kind]) for kind in reach.KINDS[:5]} == dict(zip(
            reach.KINDS[:5], by_kind))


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
