#!/usr/bin/env python3
"""The reach ledger of the execution model: which branches of the placement functions the
exploration executes, and a signed line for each one it does not.

THE CLAIM IT SUPPORTS. The execution model (``tests/execution_model/``,
``tests/invariants/execution_spec.py``) says that the real order path, driven through every
sequence of a catalogue of scenarios, does nothing the specification names. "Every sequence"
is every sequence over an ALPHABET somebody chose. This ledger is the other half of that
sentence: of the ten functions that place orders, WHICH DECISIONS did those sequences take,
each way, and which did they never take. A branch no sequence takes is a branch the model
says nothing about, however green it is. The ledger does not make such a branch covered. It
makes it WRITTEN DOWN: every one carries a line that says which symbol it needs, or why no
symbol of this model can reach it, and who said so.

WHAT IS MEASURED. Tier 2 of the exploration (``catalogue.scenarios(2)``: every scenario the
gate before a push explores, on production's own event table), scenario by scenario, each
HELD TO ITS RECORD while it is measured (``tests/execution_model/expected_counts.json``: the
same sequences, the same digest, nothing standing), so the ledger is of the exploration that
is pinned and of no other. The ten functions are the design's list (``PLACEMENT``).

WHAT A BRANCH IS. Not a line and not an arc between lines: a DECISION, and one of its two
outcomes. A decision is one place where a function goes one of two ways (``Decision``): each
thing an ``if`` / ``elif`` / ``while`` / conditional expression / comprehension filter tests,
EACH operand of an ``and`` / ``or`` that can cut it short (``if a and b`` is two decisions,
four branches), a ``for`` loop (it gave an item; it ran out), an ``except`` clause that
names what it catches (it caught; it did not). They are read off the BYTECODE that runs
(every instruction for which the interpreter reports where execution went is a decision, or
is the one thing that is not counted, or the script refuses to run: ``analyse``), and named
from the SOURCE. Which way each went is the interpreter's own report (``sys.monitoring``,
PEP 669), asked for on the code objects of those ten functions and on no other code: nothing
is rewritten, wrapped or traced line by line, and the exploration measured is to the digest
the exploration that is on record. Not counted, and said: whether a ``with`` block's context
manager swallowed an exception (the manager's branch; nobody wrote it in the function).

A decision's IDENTITY has no line number in it: the function, what is tested, and which
such test of the function it is. So production code that MOVES keeps its ledger, and code
that CHANGES (a test rewritten, a statement edited, a decision added) is told that the
ledger is not of it any more.

THE LEDGER (``execution_reach_baseline.json``, beside this script). Per function, its
decisions in source order, and of each outcome: in how many scenarios it ran and the first
sequence that ran it (the catalogue's order, then the exploration's: shortest first), or
that it did not run and its LINE:

    needs: ...          the symbol (or the sequence, or the fault) that would take it: one the
                        catalogue has and no alphabet does, one a later component is to
                        bring (a storage fault, a kill point, a second caller), or one
                        nobody has planned, named
    out of scope: ...   why no sequence of this model takes it: the design leaves it out of
                        the loop; nothing can take it (and why not); or no caller's request
                        builds what it tests for, and it is the chokepoint table's

``signed``: who wrote the line. A line is a person's statement about production code, and is
reviewed as one. And, where what the branch needs is a later component's to bring, ``waits``:
which (``LATER``), in a field and not only in the line's words, so that what waits can be
counted without reading prose, and held to the one thing that can be said of it today:
nothing that IS played takes it.

A LINE THAT CAN BE A MEASUREMENT IS ONE. Where the model can ALREADY do something that takes
the branch, the line carries it as a PROBE, and ``check`` plays every probe and holds it to
its branch:

    a sequence          symbols of the catalogue, in one of its worlds (or in several of
                        them at once, where the catalogue has not put those together), from
                        one of its starts, against one of its brokers, played as the
                        exploration plays a sequence. With a line that says ``needs``: the
                        catalogue can spell it, and no scenario does
    a cell              one cell of the chokepoint decision table (the real chokepoint handed
                        a token no path builds). With a line that says ``out of scope``:
                        the branch is dark to sequences and is not dark to the model

A probe is about REACH, and is played with no finding answering for anything: what the
specification says of a sequence must not decide whether the sequence can be played. (The
default suite judges, strictly, every sequence among them that nobody else plays, and what
stands in one is pinned there as the finding it is.)

``suggest`` finds most of them: it runs every cell of the single-step product (every caller
action, in every world, from every start) and every cell of the chokepoint table under the
instrument, and says, of each branch no sequence takes, what takes it alone. ``suggest
--deep`` goes ONE SYMBOL FURTHER than every sequence the ledger holds (the first sequence
of every branch that ran, and every beginning of every sequence a line carries): what a
request does depends on what the requests before it LEFT in the process, and a line that
said "nothing takes it" of a branch was untrue for exactly that reason (the record of the
exits a call displaced, left behind by one call and read by the next). A longer sequence
than that is somebody's idea, tried. So the lines WITHOUT a probe are the branches nothing
in the model is known to take: those are the ones to read. Some of them name a request no
symbol makes; ``tests/test_execution_reach.py`` makes each such request by hand, holds the
line to it, and holds every request to taking NO OTHER branch that is on record as not
reached.

THE GATE (``check``). The measurement and the ledger have to be the same, both ways:

    a branch on record as reached that did not run      the gate the design asks for: a
                                                        symbol left an alphabet, a scenario
                                                        was dropped, or the code stopped
                                                        going that way. Named with the
                                                        sequence that used to take it
    a branch on record as NOT reached that ran          the ledger is behind: its line says
                                                        something untrue now. Recorded again
    a branch that ran in another number of scenarios,   the ledger is not of this
    or first in another sequence, than is on record     exploration: a number on file that
                                                        no measurement comes to
    the exploration is not the one on record            (its scenarios, sequences, digest)
    a probe that does not take its branch               the line's claim is false
    the source is not what the ledger was taken on      (see IDENTITY above)

The first row has a form that takes seconds, and the default suite holds it
(``tests/test_execution_reach.py``): a branch is on record WITH THE SEQUENCE that first took
it, a sequence of a scenario of tier 2; played alone, as the exploration plays it, that
sequence has to take the branch still. What only the whole measurement says is the second
row (nothing ELSE is reached: every line is still true), and the third (the counts).

Taking the ledger again (``record``) is a reviewed act. It carries every line over to the
branch it was written for, by identity, and to no other: a line whose decision's statement
changed, or whose test's siblings changed in number, is NOT carried, and until the branch
has a line the ledger is refused. Nothing is ever carried to a branch that runs.

    python scripts/execution_reach.py check   [--jobs N] [--work DIR]    measure tier 2 and hold it to the ledger
    python scripts/execution_reach.py record  [--jobs N] [--work DIR]    measure tier 2 and take the ledger again
    python scripts/execution_reach.py static                             the ledger against the source, no world
    python scripts/execution_reach.py probes                             play the ledger's probes, and nothing else
    python scripts/execution_reach.py report  [--all]                    reached / total a function, and every line
    python scripts/execution_reach.py sign LINES.json --by WHO           put lines (and probes) on unreached branches
    python scripts/execution_reach.py sign --all --by WHO                sign every line as it stands: whoever has
                                                                         read them all says so
    python scripts/execution_reach.py suggest [--jobs N] --out FILE      what the model can already do that takes
                                                                         each branch no sequence takes
    python scripts/execution_reach.py suggest --deep [...] --out FILE    ... and one symbol more after every
                                                                         sequence the ledger holds
    python scripts/execution_reach.py selftest                           the instrument against known branches
    python scripts/execution_reach.py check --only SCENARIO [...]        a partial measurement: held to the ledger
                                                                         one way only (nothing it takes is unrecorded)

Each ends with 0 when the ledger holds; with 1 when it does not, every difference named; with
2 when it could not be measured, read or asked for as it was (a fault of the harness, of the
file or of the asking: never a verdict about a branch, and never a pass); and with 3 if a
container runtime was reached, which nothing here may do.

WHAT IT COSTS. Tier 2 is some sixteen thousand worlds on DuckDB, run as ``--jobs`` processes
at a time (4 by default, and no more than 4 at once: the machine is shared). Measured
2026-12-12 on the development machine (sixteen cores, never idle): 24 minutes of wall clock
with four processes at a load average of 40 to 90, and 5,600 seconds of the jobs' own
elapsed time between them (350 ms a sequence at that load). The instrument itself is about
one part in a hundred of that: a scenario of 49 sequences is 2.99 s of CPU without it and
3.03 s with it (the least of four each, in turn), since events are asked for on ten
functions' code objects and on nothing else. On the in-memory event table (``--events
memory``: tier 1's table under tier 2's scenarios) the same sequences took six and a half
minutes in four processes, and took the same 395 branches in the same number of scenarios
each: the ledger is of the DuckDB run, and the other is the quick look (``check --events
memory`` holds it to the ledger all the same, branch for branch and count for count, and
says at the end which table it was). (A review measured the DuckDB run again, with three
processes, in 36 minutes.) A run that was interrupted goes on from
where it was (``--work DIR``: what a job measured is kept there, and is used again only for
the same production code, model, specification, record and script, to the byte; a run
whose tree changed while it ran is refused). ``static`` and ``probes`` are seconds, and the
default suite runs both (``tests/test_execution_reach.py``). ``suggest --deep`` is some
eight thousand sequences more than ``suggest`` (measured as 7,671 worlds after the first
sequences of the 395 branches: thirteen minutes of ONE process, a tenth of a second each).

WHAT IT DOES NOT SAY. That a reached branch is CHECKED: reach is necessary and not
sufficient (the kill matrix is what says a defect behind a branch is seen). That the two
outcomes of a decision were taken in every COMBINATION with its neighbours. Anything about
code outside the ten functions: the direct path's gate decisions are in
``TradeExecutioner.place_order``, which is not one of them. And nothing about exceptions
that pass through a function without meeting an ``except`` clause that names a type.

WHAT LEFT THE TEN FUNCTIONS, AND IS NOT MEASURED ANY MORE (2026-12-15, the ledger of the
trunk). The verification packages took rules out of the placement functions and made pure,
contracted kernels of them, which the functions now CALL where they used to decide inline
(``KERNELS``). Twenty-two decisions of the ledger as it was first taken (44 branches: 30 on
record as reached, 14 with a line) went that way, and the ledger does NOT follow them: it is
of the ten functions, and a decision inside a kernel is no decision of theirs.

    Trader._place_expressive_order (6)   what an opening order is valued at for the concentration check: the
                                         limit of a BUY limit, else the live price, else not evaluable
                                         -> gate_valuation.opening_valuation (and the one line that asks its
                                         first question before a snapshot is fetched, opening_needs_live_price)
    Trader._place_order_simple (4)       the direct path's walk over the prices it could value an order at
                                         -> gate_valuation.direct_opening_valuation
    Trader._resize_position (5)          what a resize may send: unchanged, deferred, a trim and its side
                                         -> resize_plan.resize_plan
    subscribe_place_order_direct (6)     whether a gate record authorises an opening order
                                         -> gate_evidence.record_refusal
    _coordinate_reduction (1)            which working orders are alternatives of one another
                                         -> reduction_capacity.reserved_capacity

What a placement function still decides about a kernel's ANSWER is in the ledger (``if
plan.verdict != resize_rule.TRIM``, ``if why is not None``, ``if evaluable``), so whether the
exploration is ever handed each answer is measured. WHICH WAY a kernel went inside is not, and
measuring it here would not say what the rest of the ledger says: a kernel's contract clauses
restate its rule by calling the same helpers (``_usable_price``, ``opening_valuation``), so a
branch of one would be on record as taken when only a postcondition had taken it. What holds
those decisions is another kind of evidence than reach: ``deal`` contracts that run on every
call (in every world of this model too), CrossHair over them (``scripts/crosshair_check.py``
names each of these functions), a property file of each module under ``tests/invariants/``,
and the rows of the kill matrix whose seeds are made inside those modules
(``tests/execution_model/seeds.py``). (Not the mutation floor: none of the four modules is in
``scripts/mutation_baseline.json``.) ``tests/test_execution_reach.py`` holds this paragraph
to the tree: every function of ``KERNELS`` is called by the placement function it is listed
for, is contracted, is in CrossHair's scope, and its module has its property file and a seed.
(``gate_decision`` and ``proposal_authorization`` are kernels of the same packages and were
never the ledger's: the risk gate's own decisions and the approval gate of the RPC layer are
in functions that are not among the ten.)

It is tied to CPython 3.12 (the project's interpreter, ``.python-version``): what a branching
instruction is and where its position points are that compiler's. Under another minor
version it refuses to run until its self-test has been made to pass there.
"""
from __future__ import annotations

import argparse
import ast
import concurrent.futures
import dataclasses
import dis
import hashlib
import importlib
import inspect
import json
import os
import shutil
import subprocess
import sys
import tempfile
import threading
import time
import traceback
import types
from pathlib import Path
from typing import Callable, Iterator, Mapping, Optional, Sequence

SCRIPT = Path(__file__).resolve()
REPOSITORY = SCRIPT.parents[1]
LEDGER = SCRIPT.with_name('execution_reach_baseline.json')
RECORD = REPOSITORY / 'tests' / 'execution_model' / 'expected_counts.json'

# The placement functions, as the design lists them (FINAL.md, the build plan, row C13), in
# its order. Adding one is a line here and a ledger taken again.
PLACEMENT = (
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
)
# The kernels a placement function calls where it used to decide inline (WHAT LEFT THE TEN FUNCTIONS, in the
# module docstring): path -> {the kernel: the placement function that calls it}. NOT measured: the ledger is
# of ``PLACEMENT``. Named here so that what the ledger does not cover is data, and is held to the tree
# (``tests/test_execution_reach.py``).
KERNELS = {
    'trader/trading/gate_valuation.py': {'opening_valuation': 'Trader._place_expressive_order',
                                         'direct_opening_valuation': 'Trader._place_order_simple'},
    'trader/trading/gate_evidence.py': {'record_refusal': 'TradeExecutioner.subscribe_place_order_direct'},
    'trader/trading/reduction_capacity.py': {'reserved_capacity': 'TradeExecutioner._coordinate_reduction'},
    'trader/trading/resize_plan.py': {'resize_plan': 'Trader._resize_position'},
}
TIER = 2                            # the tier the ledger is of: what the gate before a push explores
MOST_JOBS = 4                       # processes at a time: the machine is shared
TAGS = ('needs: ', 'out of scope: ')
# The later components of the design's build plan that are to bring symbols: what a line WAITS for,
# said in a field of its own (``waits``) and not only in its words, so that it can be counted, and
# held to everything that IS played (nothing played may take a branch that waits).
LATER = {
    'C17': 'the executor component: the AutoExecutor in the loop, and a broker read that is no number',
    'C18': 'the faults component: a storage fault, a kill point inside a call, two callers at one instant',
}
SEPARATOR = ' > '                   # between the symbols of a sequence (held to ``explore.SEPARATOR`` where it is used)
WITNESS = ' :: '                    # between a scenario and the sequence of it that first took a branch


class ReachError(Exception):
    """The ledger could not be measured, read or written as it is defined. Never a verdict
    about a branch: a fault of the harness, of the ledger's file, or of how this was asked."""


# ---------------------------------------------------------------------------
# THE INSTRUMENT, part one: what the branches of a function ARE
# ---------------------------------------------------------------------------

INTERPRETER = (3, 12)               # the bytecode this reads is CPython 3.12's: see ``Unexplained``

# The instructions for which the interpreter reports where execution went (sys.monitoring's BRANCH).
BRANCHING = frozenset({'POP_JUMP_IF_TRUE', 'POP_JUMP_IF_FALSE', 'POP_JUMP_IF_NONE', 'POP_JUMP_IF_NOT_NONE',
                       'FOR_ITER'})
# What an ``await`` is made of: between a WITH_EXCEPT_START and the test of what ``__aexit__`` returned.
AWAITING = frozenset({'GET_AWAITABLE', 'LOAD_CONST', 'SEND', 'YIELD_VALUE', 'RESUME', 'JUMP_BACKWARD_NO_INTERRUPT',
                      'CLEANUP_THROW', 'END_SEND'})
COMPARING = frozenset({'COMPARE_OP', 'IS_OP', 'CONTAINS_OP'})
OUTCOMES = {'if': ('true', 'false'), 'for': ('item', 'exhausted'), 'except': ('caught', 'uncaught')}
OPERATORS = {ast.Eq: '==', ast.NotEq: '!=', ast.Lt: '<', ast.LtE: '<=', ast.Gt: '>', ast.GtE: '>=', ast.Is: 'is',
             ast.IsNot: 'is not', ast.In: 'in', ast.NotIn: 'not in'}


class Unexplained(ReachError):
    """The bytecode of a measured function has a branch this instrument cannot name in the
    source, or the source has a construct whose branches the interpreter does not report.
    Never a verdict about the code: the instrument has to learn the shape, and until it has
    it measures nothing (it does not guess, and it does not leave the branch out)."""


@dataclasses.dataclass(frozen=True)
class Decision:
    """One place where a function goes one of two ways, named in its source.

    ``kind``    'if'      something is tested for truth: the test of an ``if`` / ``elif`` /
                          ``while`` / conditional expression / ``assert`` / comprehension
                          filter, EACH operand of an ``and`` / ``or`` that can cut it short
                          (so ``if a and b`` is two decisions), each link of a chained
                          comparison. Its outcomes are 'true' and 'false': of the operand
                          as it is WRITTEN, whichever way the compiler jumps (in ``if not
                          x`` the decision is ``x``, and 'true' is the way past the body)
                'for'     a ``for`` loop or the ``for`` of a comprehension: the iterator
                          gave an 'item' (the body ran), or was 'exhausted' (the loop ended
                          by running out, and not by a ``break`` or a ``return``)
                'except'  an ``except`` clause that names what it catches: an exception
                          reached it and was 'caught', or was 'uncaught' by it (it went on
                          to the next clause, or out)
    ``test``    the source of what is tested (white space collapsed): the expression; for a
                loop ``target in iterable``; for a clause the type it names
    ``nth``     which of the function's decisions with this kind and this test, in source
                order, from 1. A decision's IDENTITY is (function, kind, test, nth): no line
                number is in it, so code that moves keeps its ledger
    ``line``    where it is now: for a reader, and for nothing else
    ``within``  the first line of the statement it is in: for a reader, and so that a line
                of the ledger is never carried over to a decision whose statement changed
    """
    function: str
    kind: str
    test: str
    nth: int
    line: int
    within: str

    @property
    def outcomes(self) -> tuple:
        return OUTCOMES[self.kind]

    @property
    def identity(self) -> tuple:
        return self.function, self.kind, self.test, self.nth

    def branch(self, outcome: str) -> str:
        """The name of one branch of it: what every list of this script calls it."""
        if outcome not in self.outcomes:
            raise ValueError(f'{outcome!r} is no outcome of a decision of kind {self.kind!r}')
        return f'{self.function} :: {self.kind} {self.test} #{self.nth} -> {outcome}'


@dataclasses.dataclass(frozen=True)
class Site:
    """One branching instruction, and what its two ways mean. Several sites can be one
    decision: the compiler copies a ``finally`` block onto every way out of its ``try``, and
    tests a ``while`` at the top and again at the bottom."""
    code: types.CodeType
    offset: int
    following: int                  # the offset execution is at next when it does not jump
    lands: int                      # ... and when it does
    decision: int                   # which of the function's decisions, by index
    stays: str                      # the outcome when it does not jump
    jumps: str                      # the outcome when it does


@dataclasses.dataclass(frozen=True)
class Analysis:
    """The branches of one function: its decisions in source order, the instructions that are
    each of them, and what is not counted (``uncounted``: the instructions that test whether
    a ``with`` block's context manager swallowed an exception, each as (code, offset). They
    are the manager's branches, and no decision anybody wrote in the function)."""
    function: str
    path: str
    decisions: tuple
    sites: tuple
    uncounted: tuple

    def branches(self) -> list:
        return [decision.branch(outcome) for decision in self.decisions for outcome in decision.outcomes]


def _span(node) -> tuple:
    return node.lineno, node.col_offset, node.end_lineno, node.end_col_offset


def _at(positions) -> tuple:
    return positions.lineno, positions.col_offset, positions.end_lineno, positions.end_col_offset


def _inside(inner: tuple, outer: tuple) -> bool:
    return (outer[0], outer[1]) <= (inner[0], inner[1]) and (inner[2], inner[3]) <= (outer[2], outer[3])


class Source:
    """One source file, read once: its tree, and what a position in it is."""

    def __init__(self, path: str, text: str):
        self.path, self.text, self.lines = path, text, text.splitlines()
        self.tree = ast.parse(text, filename=path)
        self.parent: dict = {}
        self.expressions: dict = {}                 # span -> [expression nodes], outermost first
        self.handlers: dict = {}                    # span -> the ``except`` clause
        self.loops: dict = {}                       # span of what is iterated -> (target, iterable)
        self.functions: dict = {}                   # qualified name -> its node
        self._module: Optional[types.CodeType] = None
        self._index(self.tree, '')

    def module(self) -> types.CodeType:
        """The whole file, compiled as it was read (once: it is every function's)."""
        if self._module is None:
            self._module = compile(self.text, self.path, 'exec', dont_inherit=True)
        return self._module

    def _index(self, node, prefix: str) -> None:
        for child in ast.iter_child_nodes(node):
            self.parent[child] = node
            inner = prefix
            if isinstance(child, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
                name = prefix + child.name
                if not isinstance(child, ast.ClassDef):
                    self.functions.setdefault(name, child)
                    name += '.<locals>'
                inner = name + '.'
            if isinstance(child, ast.expr):
                self.expressions.setdefault(_span(child), []).append(child)
            elif isinstance(child, ast.ExceptHandler):
                self.handlers[_span(child)] = child
            if isinstance(child, ast.For) or (isinstance(child, ast.comprehension) and not child.is_async):
                self.loops[_span(child.iter)] = (child.target, child.iter)
            self._index(child, inner)

    def segment(self, node) -> str:
        return ' '.join((ast.get_source_segment(self.text, node) or '').split())

    def first_line(self, node) -> str:
        """The first line of the statement (or ``except`` clause) a node is in."""
        while not isinstance(node, (ast.stmt, ast.ExceptHandler)):
            node = self.parent[node]
        return ' '.join(self.lines[node.lineno - 1].split())

    def unreported(self, function: str) -> list:
        """The constructs of a function whose branches the interpreter does not report as
        branches, so that a ledger of it would silently leave them out."""
        found = []
        for node in ast.walk(self.functions[function]):
            if isinstance(node, ast.Match):
                found.append(f'line {node.lineno}: a match statement')
            elif isinstance(node, ast.AsyncFor):
                found.append(f'line {node.lineno}: an async for loop')
            elif isinstance(node, ast.comprehension) and node.is_async:
                found.append(f'line {node.iter.lineno}: an async comprehension')
            elif type(node).__name__ == 'TryStar':
                found.append(f'line {node.lineno}: an except* clause')
        return found


def nested(code: types.CodeType) -> Iterator[types.CodeType]:
    """A code object and every one defined inside it: the function, and its inner functions,
    lambdas and generator expressions."""
    yield code
    for constant in code.co_consts:
        if isinstance(constant, types.CodeType):
            yield from nested(constant)


def compiled(source: Source, function: str) -> types.CodeType:
    """The code object of a function, compiled from the source as it was read."""
    def search(code: types.CodeType) -> Iterator[types.CodeType]:
        for constant in code.co_consts:
            if isinstance(constant, types.CodeType):
                if constant.co_qualname == function:
                    yield constant
                yield from search(constant)
    found = list(search(source.module()))
    if len(found) != 1:
        raise Unexplained(f'{source.path} defines {function} {len(found)} times: one function is measured')
    return found[0]


def same_code(one: types.CodeType, other: types.CodeType) -> bool:
    """Two code objects are one function: the same instructions at the same positions, all the
    way down. (What runs has to be what was read: the decisions are named from the source.)"""
    if (one.co_qualname, one.co_code, list(one.co_positions())) != (
            other.co_qualname, other.co_code, list(other.co_positions())):
        return False
    inner, theirs = ([constant for constant in code.co_consts if isinstance(constant, types.CodeType)]
                     for code in (one, other))
    return len(inner) == len(theirs) and all(same_code(a, b) for a, b in zip(inner, theirs))


def _which_way(opname: str, node) -> tuple:
    """(the outcome when the instruction does not jump, the outcome when it does) for a test of
    truth: of the expression as it is WRITTEN. The compiler tests ``x is None`` and ``x is
    not None`` with one pair of instructions and jumps whichever way is shorter, so the
    instruction alone does not say which way is 'true'."""
    if opname == 'POP_JUMP_IF_TRUE':
        return 'false', 'true'
    if opname == 'POP_JUMP_IF_FALSE':
        return 'true', 'false'
    simple = (isinstance(node, ast.Compare) and len(node.ops) == 1 and isinstance(node.ops[0], (ast.Is, ast.IsNot))
              and isinstance(node.comparators[0], ast.Constant) and node.comparators[0].value is None)
    if not simple:
        raise Unexplained(f'line {getattr(node, "lineno", "?")}: {opname} where the source is not `x is None` or '
                          '`x is not None`')
    none_is_true = isinstance(node.ops[0], ast.Is)
    jumps_on_none = opname == 'POP_JUMP_IF_NONE'
    return ('false', 'true') if jumps_on_none == none_is_true else ('true', 'false')


def analyse(source: Source, function: str, code: Optional[types.CodeType] = None) -> Analysis:
    """The decisions of a function, from its bytecode (``code``: the code object that will RUN;
    none: compiled from the source) and named from its source. Every branching instruction is
    accounted for: it is a decision, or it is the one thing that is not counted, or this
    raises. Inner functions, lambdas and generator expressions are part of the function."""
    if sys.version_info[:2] != INTERPRETER:
        raise Unexplained(f'this reads the bytecode of CPython {INTERPRETER[0]}.{INTERPRETER[1]}, and this is '
                          f'{sys.version_info[0]}.{sys.version_info[1]}: the instrument has to be held to the new '
                          'interpreter (its self-test says where it differs) before it measures anything')
    if function not in source.functions:
        raise Unexplained(f'{source.path} has no function {function}')
    unreported = source.unreported(function)
    if unreported:
        raise Unexplained(f'{function} has branches the interpreter does not report: {"; ".join(unreported)}')
    code = compiled(source, function) if code is None else code
    keys: dict = {}                                 # (kind, span, link) -> (line, column, kind, test, node)
    raw = []                                        # (code, offset, following, lands, key, stays, jumps)
    uncounted = []

    def explained(kind: str, span: tuple, link: int, test: str, node) -> tuple:
        key = (kind, span, link)
        keys.setdefault(key, (span[0], span[1], kind, test, node))
        return key

    for each in nested(code):
        listing = list(dis.get_instructions(each))
        proper = [index for index, instruction in enumerate(listing) if instruction.opname != 'EXTENDED_ARG']
        before = {index: proper[at - 1] for at, index in enumerate(proper) if at}
        swallowed = set()                           # the tests of what a context manager's exit returned
        for index, instruction in enumerate(listing):
            if instruction.opname == 'WITH_EXCEPT_START':
                test = index + 1
                while listing[test].opname in AWAITING or listing[test].opname == 'EXTENDED_ARG':
                    test += 1
                if listing[test].opname != 'POP_JUMP_IF_TRUE':
                    raise Unexplained(f'{function}: line {instruction.positions.lineno}: a with block whose exit '
                                      f'is followed by {listing[test].opname}')
                swallowed.add(test)
        for index, instruction in enumerate(listing):
            if instruction.opname not in BRANCHING:
                continue
            if index in swallowed:
                uncounted.append((each, instruction.offset))
                continue
            where = instruction.positions
            if where is None or where.lineno is None or where.col_offset is None:
                raise Unexplained(f'{function}: a {instruction.opname} at offset {instruction.offset} of '
                                  f'{each.co_name} has no position in the source')
            span = _at(where)
            previous = listing[before[index]]
            if instruction.opname == 'FOR_ITER':
                if span not in source.loops:
                    raise Unexplained(f'{function}: line {span[0]}: a FOR_ITER that is no for loop of the source')
                target, iterable = source.loops[span]
                key = explained('for', span, 0, f'{source.segment(target)} in {source.segment(iterable)}', iterable)
                stays, jumps = 'item', 'exhausted'
            elif previous.opname == 'CHECK_EXC_MATCH':
                handler = source.handlers.get(span)
                if handler is None or handler.type is None or instruction.opname != 'POP_JUMP_IF_FALSE':
                    raise Unexplained(f'{function}: line {span[0]}: an exception match that is no except clause')
                key = explained('except', span, 0, source.segment(handler.type), handler)
                stays, jumps = 'caught', 'uncaught'
            else:
                nodes = source.expressions.get(span)
                if not nodes:
                    raise Unexplained(f'{function}: line {span[0]}: a {instruction.opname} whose position '
                                      f'{span} is no expression of the source')
                node = nodes[0]
                if isinstance(node, ast.Compare) and len(node.ops) > 1:
                    # A chained comparison: one test a link, all at the position of the whole. Which
                    # link this is, is which comparison instruction of that position came before it.
                    if instruction.opname not in ('POP_JUMP_IF_TRUE', 'POP_JUMP_IF_FALSE'):
                        raise Unexplained(f'{function}: line {span[0]}: a chained comparison tested against None')
                    links = [at for at in proper if at < index and listing[at].opname in COMPARING
                             and listing[at].positions is not None and _at(listing[at].positions) == span]
                    link = (len(links) - 1) % len(node.ops)
                    operands = [node.left] + list(node.comparators)
                    test = (f'{source.segment(operands[link])} {OPERATORS[type(node.ops[link])]} '
                            f'{source.segment(operands[link + 1])}')
                    key = explained('if', span, link, test, node)
                    stays, jumps = _which_way(instruction.opname, node)
                elif isinstance(node, ast.BoolOp):
                    # ``a or b`` where its VALUE is wanted: one test an operand that can cut it short,
                    # all at the position of the whole. Which operand, is whose evaluation ended just
                    # before the copy that is tested.
                    if previous.opname != 'COPY' or instruction.opname not in ('POP_JUMP_IF_TRUE', 'POP_JUMP_IF_FALSE'):
                        raise Unexplained(f'{function}: line {span[0]}: an and/or tested as a whole')
                    tail = listing[before[before[index]]].positions
                    operand = [value for value in node.values
                               if tail is not None and tail.lineno is not None and _inside(_at(tail), _span(value))]
                    if len(operand) != 1:
                        raise Unexplained(f'{function}: line {span[0]}: which operand of '
                                          f'`{source.segment(node)}` is tested cannot be told')
                    key = explained('if', _span(operand[0]), 0, source.segment(operand[0]), operand[0])
                    stays, jumps = _which_way(instruction.opname, operand[0])
                else:
                    key = explained('if', span, 0, source.segment(node), node)
                    stays, jumps = _which_way(instruction.opname, node)
            following = listing[index + 1].offset
            # (A loop that runs out lands PAST the END_FOR its FOR_ITER names: the interpreter skips it.)
            lands = instruction.argval + 2 if instruction.opname == 'FOR_ITER' else instruction.argval
            if lands == following:
                raise Unexplained(f'{function}: line {span[0]}: a {instruction.opname} whose two ways are one')
            raw.append((each, instruction.offset, following, lands, key, stays, jumps))

    ordered = sorted(keys, key=lambda key: (keys[key][0], keys[key][1], key[0], key[2]))
    counts: dict = {}
    decisions = []
    for key in ordered:
        line, _column, kind, test, node = keys[key]
        counts[kind, test] = counts.get((kind, test), 0) + 1
        decisions.append(Decision(function, kind, test, counts[kind, test], line, source.first_line(node)))
    index_of = {key: index for index, key in enumerate(ordered)}
    sites = tuple(Site(each, offset, following, lands, index_of[key], stays, jumps)
                  for each, offset, following, lands, key, stays, jumps in raw)
    return Analysis(function, source.path, tuple(decisions), sites, tuple(uncounted))


# ---------------------------------------------------------------------------
# THE INSTRUMENT, part two: which of them RAN
# ---------------------------------------------------------------------------

class Instrument:
    """The interpreter's own account of where execution went (``sys.monitoring``, PEP 669), asked
    for on the code objects of the measured functions and on NO other code: nothing else in
    the process is traced, slowed or seen, and what runs is the code as it is (no line of it
    is rewritten, wrapped or replaced). It records and alters nothing.

    ``reached``   (analysis, decision, outcome) -> the value of ``calls`` when it first ran
    ``calls``     how often any of ``counting`` (code objects) has begun to run: the caller's
                  clock. Measuring an exploration, it counts the worlds that were booted,
                  so a branch is on record with the world it first ran in. (A caller with
                  another clock sets it.)
    ``strays``    what the interpreter reported that the analysis cannot explain. Any is a
                  fault of the instrument, and the measurement is void (``taken`` raises)
    """
    TOOLS = (4, 3)                  # ids no well-known tool claims (0 debugger, 1 coverage, 2 profiler, 5 optimizer)

    def __init__(self, analyses: Sequence[Analysis], counting: Sequence[types.CodeType] = ()):
        self.analyses = tuple(analyses)
        self.counting = tuple(counting)
        self._sites: dict = {}
        for which, analysis in enumerate(self.analyses):
            for site in analysis.sites:
                self._sites[id(site.code), site.offset] = (which, site)
        self._uncounted = {(id(code), offset) for analysis in self.analyses for code, offset in analysis.uncounted}
        self._codes = list({id(code): code for analysis in self.analyses
                            for code in [site.code for site in analysis.sites]
                            + [code for code, _offset in analysis.uncounted]}.values())
        self.reached: dict = {}
        self.calls = 0
        self.strays: list = []
        self._tool: Optional[int] = None

    def __enter__(self) -> 'Instrument':
        monitoring = sys.monitoring
        for tool in self.TOOLS:
            if monitoring.get_tool(tool) is None:
                break
        else:
            raise ReachError('no sys.monitoring tool id is free: '
                             f'{[monitoring.get_tool(tool) for tool in self.TOOLS]} hold them')
        monitoring.use_tool_id(tool, 'execution-reach')
        self._tool = tool
        monitoring.register_callback(tool, monitoring.events.BRANCH, self._went)
        monitoring.register_callback(tool, monitoring.events.PY_START, self._began)
        for code in self._codes:
            monitoring.set_local_events(tool, code, monitoring.events.BRANCH)
        for code in self.counting:
            monitoring.set_local_events(tool, code, monitoring.events.PY_START)
        return self

    def __exit__(self, *_exc) -> None:
        monitoring, tool = sys.monitoring, self._tool
        for code in list(self._codes) + list(self.counting):
            monitoring.set_local_events(tool, code, 0)
        monitoring.register_callback(tool, monitoring.events.BRANCH, None)
        monitoring.register_callback(tool, monitoring.events.PY_START, None)
        monitoring.free_tool_id(tool)
        self._tool = None

    def begin(self) -> None:
        """From here on, as if nothing had run: what was reached is forgotten, the clock is at
        nought, and every branch is reported again."""
        self.reached, self.calls = {}, 0
        sys.monitoring.restart_events()

    def _began(self, _code, _offset):
        self.calls += 1

    def _went(self, code, offset, destination):
        found = self._sites.get((id(code), offset))
        if found is None:
            if (id(code), offset) in self._uncounted:
                return sys.monitoring.DISABLE       # a context manager's: known, and no decision of the function
            self.strays.append(f'{code.co_qualname}: a branch at offset {offset} that the analysis does not list')
            return sys.monitoring.DISABLE
        which, site = found
        if destination == site.following:
            outcome = site.stays
        elif destination == site.lands:
            outcome = site.jumps
        else:
            self.strays.append(f'{code.co_qualname}: the branch at offset {offset} went to {destination}, which is '
                               f'neither {site.following} nor {site.lands}')
            return None
        reached = self.reached
        key = (which, site.decision, outcome)
        if key not in reached:
            reached[key] = self.calls
        first, second = self.analyses[which].decisions[site.decision].outcomes
        if (which, site.decision, first) in reached and (which, site.decision, second) in reached:
            return sys.monitoring.DISABLE           # both ways are on record: this instruction has no more to say
        return None

    def taken(self) -> dict:
        """branch name -> the value of the clock when it first ran, since ``begin``."""
        if self.strays:
            raise Unexplained('the interpreter reported what the analysis cannot explain: '
                              + '; '.join(self.strays[:5]))
        return {self.analyses[which].decisions[decision].branch(outcome): calls
                for (which, decision, outcome), calls in self.reached.items()}


# ---------------------------------------------------------------------------
# THE INSTRUMENT, held to itself: functions whose branches are known
# ---------------------------------------------------------------------------

_FILLER = '\n'.join(f'        filler = [flag, flag, flag, flag, flag, flag, {number}]' for number in range(48))
SPECIMEN = '''
log = []


class Swallow:
    def __enter__(self):
        return self

    def __exit__(self, *raised):
        return True

    async def __aenter__(self):
        return self

    async def __aexit__(self, *raised):
        return True


class Stop(BaseException):
    pass


def chosen(a, b):
    if a:
        return 1
    elif not b:
        return 2
    return 3


def short(a, b, c):
    if a and (b or not c):
        return 1
    return 0


def fallback(a, b):
    first = a or b
    last = a and b
    return first, last


def absent(a):
    if a is None:
        return 'none'
    if a is not None and a > 1:
        return 'big'
    return 'small'


def drain(queue):
    taken = 0
    while queue:
        queue.pop()
        taken += 1
    return taken


def follow(node):
    while node is not None:
        node = node.get('next')
    return True


def total(items):
    result = 0
    for item in items:
        if item < 0:
            break
        result += item
    return result


def picked(items):
    kept = [item for item in items if item]
    count = sum(1 for item in kept if item > 1)
    order = sorted(kept, key=lambda item: -item if item > 1 else item)
    return kept, count, order


def guarded(action, loud):
    try:
        return action()
    except KeyError:
        return 'key'
    except (TypeError, ValueError) as error:
        return str(error)
    finally:
        if loud:
            log.append('done')


def shielded(action):
    try:
        return action()
    except Exception:
        return None


def held(manager, flag):
    with manager:
        if flag:
            raise KeyError(flag)
    return 0


async def aheld(manager, flag):
    async with manager:
        if flag:
            raise KeyError(flag)
    return 0


def between(low, x, high):
    if low < x < high:
        return True
    inside = low <= x <= high
    return inside


def sure(x):
    assert x, 'no x'
    return x


def inner(items):
    def keep(item):
        return item if item else None
    return [keep(item) for item in items]


async def echo(answer):
    return answer


async def awaited(flag):
    if not await echo(flag):
        return 'no'
    return 'yes' if await echo(flag) > 1 else 'one'


def far(flag, filler=None):
    if flag:
FILLER
        return filler
    return 'near' if filler is None else 'given'


def tick():
    return None


def matched(x):
    match x:
        case 1:
            return 'one'
    return 'other'


async def stream(source):
    async for item in source:
        if item:
            return item
'''.replace('FILLER', _FILLER)

# function -> its decisions, in source order: 'kind test #nth'
SPECIMEN_DECISIONS = {
    'chosen': ['if a #1', 'if b #1'],
    'short': ['if a #1', 'if b #1', 'if c #1'],
    'fallback': ['if a #1', 'if a #2'],
    'absent': ['if a is None #1', 'if a is not None #1', 'if a > 1 #1'],
    'drain': ['if queue #1'],
    'follow': ['if node is not None #1'],
    'total': ['for item in items #1', 'if item < 0 #1'],
    'picked': ['for item in items #1', 'if item #1', 'for item in kept #1', 'if item > 1 #1', 'if item > 1 #2'],
    'guarded': ['except KeyError #1', 'except (TypeError, ValueError) #1', 'if loud #1'],
    'shielded': ['except Exception #1'],
    'held': ['if flag #1'],
    'aheld': ['if flag #1'],
    'between': ['if low < x #1', 'if x < high #1', 'if low <= x #1'],
    'sure': ['if x #1'],
    'inner': ['if item #1', 'for item in items #1'],
    'awaited': ['if await echo(flag) #1', 'if await echo(flag) > 1 #1'],
    'far': ['if flag #1', 'if filler is None #1'],
    'tick': [],
}
SPECIMEN_UNCOUNTED = {'held': 1, 'aheld': 1}


def _raising(error):
    def action():
        raise error
    return action


def _driven(coroutine):
    """Run a coroutine that waits for nothing."""
    try:
        coroutine.send(None)
    except StopIteration as stopped:
        return stopped.value
    raise AssertionError('the coroutine waited for something')


# (function, what is run: with the specimen's names, the branches that ran, and no other: 'kind test #nth -> outcome')
SPECIMEN_CASES = (
    ('chosen', lambda s: s.chosen(1, 0), {'if a #1 -> true'}),
    ('chosen', lambda s: s.chosen(0, 0), {'if a #1 -> false', 'if b #1 -> false'}),            # ``not b``: b is false
    ('chosen', lambda s: s.chosen(0, 1), {'if a #1 -> false', 'if b #1 -> true'}),
    ('short', lambda s: s.short(1, 0, 1), {'if a #1 -> true', 'if b #1 -> false', 'if c #1 -> true'}),
    ('short', lambda s: s.short(0, 1, 1), {'if a #1 -> false'}),                                # b, c are not tested
    ('short', lambda s: s.short(1, 1, 0), {'if a #1 -> true', 'if b #1 -> true'}),
    ('short', lambda s: s.short(1, 0, 0), {'if a #1 -> true', 'if b #1 -> false', 'if c #1 -> false'}),
    ('fallback', lambda s: s.fallback(0, 1), {'if a #1 -> false', 'if a #2 -> false'}),         # a value, not a jump
    ('fallback', lambda s: s.fallback(1, 0), {'if a #1 -> true', 'if a #2 -> true'}),
    ('absent', lambda s: s.absent(None), {'if a is None #1 -> true'}),
    ('absent', lambda s: s.absent(1), {'if a is None #1 -> false', 'if a is not None #1 -> true',
                                       'if a > 1 #1 -> false'}),
    ('absent', lambda s: s.absent(2), {'if a is None #1 -> false', 'if a is not None #1 -> true',
                                       'if a > 1 #1 -> true'}),
    ('drain', lambda s: s.drain([]), {'if queue #1 -> false'}),                                 # the test at the top
    ('drain', lambda s: s.drain([1]), {'if queue #1 -> true', 'if queue #1 -> false'}),         # ... and at the bottom
    ('follow', lambda s: s.follow(None), {'if node is not None #1 -> false'}),
    ('follow', lambda s: s.follow({'next': None}), {'if node is not None #1 -> true',
                                                    'if node is not None #1 -> false'}),
    ('total', lambda s: s.total([]), {'for item in items #1 -> exhausted'}),
    ('total', lambda s: s.total([1, -1]), {'for item in items #1 -> item', 'if item < 0 #1 -> false',
                                           'if item < 0 #1 -> true'}),                          # left by a break
    ('total', lambda s: s.total([1]), {'for item in items #1 -> item', 'for item in items #1 -> exhausted',
                                       'if item < 0 #1 -> false'}),
    ('picked', lambda s: s.picked([0, 2]), {
        'for item in items #1 -> item', 'for item in items #1 -> exhausted', 'if item #1 -> true',
        'if item #1 -> false', 'for item in kept #1 -> item', 'for item in kept #1 -> exhausted',
        'if item > 1 #1 -> true', 'if item > 1 #2 -> true'}),                                   # a generator, a lambda
    ('picked', lambda s: s.picked([]), {'for item in items #1 -> exhausted', 'for item in kept #1 -> exhausted'}),
    ('guarded', lambda s: s.guarded(lambda: 1, True), {'if loud #1 -> true'}),
    ('guarded', lambda s: s.guarded(_raising(ValueError('v')), False), {
        'except KeyError #1 -> uncaught', 'except (TypeError, ValueError) #1 -> caught', 'if loud #1 -> false'}),
    ('guarded', lambda s: s.guarded(_raising(KeyError('k')), True), {'except KeyError #1 -> caught',
                                                                     'if loud #1 -> true'}),
    ('guarded', lambda s: _expecting(OSError, s.guarded, _raising(OSError('o')), False), {
        'except KeyError #1 -> uncaught', 'except (TypeError, ValueError) #1 -> uncaught', 'if loud #1 -> false'}),
    ('shielded', lambda s: s.shielded(lambda: 1), set()),
    ('shielded', lambda s: s.shielded(_raising(KeyError('k'))), {'except Exception #1 -> caught'}),
    ('shielded', lambda s: _expecting(s.Stop, s.shielded, _raising(s.Stop())), {'except Exception #1 -> uncaught'}),
    ('held', lambda s: s.held(s.Swallow(), 1), {'if flag #1 -> true'}),                         # swallowed: no branch
    ('held', lambda s: s.held(s.Swallow(), 0), {'if flag #1 -> false'}),
    ('aheld', lambda s: _driven(s.aheld(s.Swallow(), 1)), {'if flag #1 -> true'}),
    ('aheld', lambda s: _driven(s.aheld(s.Swallow(), 0)), {'if flag #1 -> false'}),
    ('between', lambda s: s.between(0, 1, 2), {'if low < x #1 -> true', 'if x < high #1 -> true'}),
    ('between', lambda s: s.between(0, 5, 2), {'if low < x #1 -> true', 'if x < high #1 -> false',
                                               'if low <= x #1 -> true'}),
    ('between', lambda s: s.between(3, 1, 2), {'if low < x #1 -> false', 'if low <= x #1 -> false'}),
    ('sure', lambda s: s.sure(1), {'if x #1 -> true'}),
    ('sure', lambda s: _expecting(AssertionError, s.sure, 0), {'if x #1 -> false'}),
    ('inner', lambda s: s.inner([0, 1]), {'if item #1 -> true', 'if item #1 -> false',
                                          'for item in items #1 -> item', 'for item in items #1 -> exhausted'}),
    ('far', lambda s: s.far(0), {'if flag #1 -> false', 'if filler is None #1 -> true'}),      # a jump over 255 units
    ('far', lambda s: s.far(1), {'if flag #1 -> true'}),
    ('far', lambda s: s.far(0, 'x'), {'if flag #1 -> false', 'if filler is None #1 -> false'}),
    ('awaited', lambda s: _driven(s.awaited(0)), {'if await echo(flag) #1 -> false'}),         # what was awaited
    ('awaited', lambda s: _driven(s.awaited(1)), {'if await echo(flag) #1 -> true',
                                                  'if await echo(flag) > 1 #1 -> false'}),
    ('awaited', lambda s: _driven(s.awaited(2)), {'if await echo(flag) #1 -> true',
                                                  'if await echo(flag) > 1 #1 -> true'}),
)


def _expecting(error, function, *arguments):
    try:
        function(*arguments)
    except error:
        return None
    raise AssertionError(f'{function.__name__} did not raise {error.__name__}')


def selftest() -> list:
    """The instrument against the specimen: what it says the decisions of each function are,
    and which branches it says ran, are what they are known to be. The faults it finds, for a
    person; none: it measures what it says it measures, on this interpreter."""
    faults: list = []
    source = Source('<the specimen of the reach ledger>', SPECIMEN)
    names: dict = {}
    exec(compile(SPECIMEN, source.path, 'exec', dont_inherit=True), names)      # noqa: S102 - the script's own text
    specimen = types.SimpleNamespace(**names)
    try:
        analyses = {name: analyse(source, name, names[name].__code__) for name in SPECIMEN_DECISIONS}
    except Unexplained as error:
        return [f'the specimen cannot be analysed: {error}']
    for name, expected in SPECIMEN_DECISIONS.items():
        found = [f'{decision.kind} {decision.test} #{decision.nth}' for decision in analyses[name].decisions]
        if found != expected:
            faults.append(f'{name}: its decisions are {expected}, and the analysis says {found}')
        if len(analyses[name].uncounted) != SPECIMEN_UNCOUNTED.get(name, 0):
            faults.append(f'{name}: {SPECIMEN_UNCOUNTED.get(name, 0)} tests of a context manager are not counted, '
                          f'and the analysis leaves out {len(analyses[name].uncounted)}')
        if not same_code(compiled(source, name), names[name].__code__):
            faults.append(f'{name}: compiled again from its source it is another function')
    for name, construct in (('matched', 'match'), ('stream', 'async for')):
        try:
            analyse(source, name, names[name].__code__)
        except Unexplained as error:
            if construct not in str(error):
                faults.append(f'{name}: refused, but not for its {construct}: {error}')
        else:
            faults.append(f'{name}: a function with a {construct} was analysed, and its branches would be left out')
    # The jump over the long body of ``far`` is one the compiler needs an EXTENDED_ARG for, and the `while` of
    # ``drain`` is two instructions: both are what the cases below are there to hold.
    listing = list(dis.get_instructions(names['far']))
    if not any(listing[index].opname == 'EXTENDED_ARG' and listing[index + 1].opname in BRANCHING
               for index in range(len(listing) - 1)):
        faults.append('far: no branching instruction of it needs an EXTENDED_ARG: the specimen is too short')
    if len(analyses['drain'].sites) != 2 or len(analyses['drain'].decisions) != 1:
        faults.append('drain: its while is not two instructions and one decision')
    if len(analyses['guarded'].sites) <= len(analyses['guarded'].decisions):
        faults.append('guarded: its finally block was not copied: no decision of it is several instructions')
    within = {decision.test: decision.within for decision in analyses['short'].decisions}
    if within != dict.fromkeys(('a', 'b', 'c'), 'if a and (b or not c):'):
        faults.append(f'short: its decisions are in `if a and (b or not c):`, and the analysis says {within}')

    with Instrument(list(analyses.values()), counting=[names['tick'].__code__]) as instrument:
        for name, run, expected in SPECIMEN_CASES:
            instrument.begin()
            try:
                run(specimen)
                ran = {branch.split(' :: ', 1)[1] for branch in instrument.taken()
                       if branch.startswith(name + ' :: ')}
                others = [branch for branch in instrument.taken() if not branch.startswith(name + ' :: ')]
            except Exception as error:              # noqa: BLE001 - whatever it is, the case failed and says so
                faults.append(f'{name}: the case could not be run: {type(error).__name__}: {error}')
                continue
            if ran != expected or others:
                faults.append(f'{name}: {sorted(expected)} ran, and the instrument says {sorted(ran)}'
                              + (f' and, of other functions, {others}' if others else ''))
        # The clock: a branch is on record with the count at which it FIRST ran, and not a later one.
        instrument.begin()
        specimen.chosen(1, 0)
        specimen.tick()
        specimen.chosen(0, 0)
        specimen.tick()
        specimen.chosen(1, 0)
        clock = {branch.split(' :: ', 1)[1]: calls for branch, calls in instrument.taken().items()}
        if clock != {'if a #1 -> true': 0, 'if a #1 -> false': 1, 'if b #1 -> false': 1} or instrument.calls != 2:
            faults.append(f'the clock: {clock} after {instrument.calls} ticks')
        # A decision that has gone both ways is no longer reported, and is reported again after ``begin``.
        instrument.begin()
        specimen.chosen(1, 0)
        if set(instrument.taken()) != {'chosen :: if a #1 -> true'}:
            faults.append(f'after begin(): {sorted(instrument.taken())}')
    for tool in Instrument.TOOLS:
        if sys.monitoring.get_tool(tool) == 'execution-reach':
            faults.append('the instrument did not give its tool id back')
    return faults


# ---------------------------------------------------------------------------
# The functions that are measured, and the exploration they are measured under
# ---------------------------------------------------------------------------

_ANALYSED: dict = {}                # what was read -> ((an analysis, the code object it is of), ...)


def _running(path: str, function: str) -> types.CodeType:
    """The code object of a placement function as ``trader`` has it NOW: imported from this
    tree, behind whatever decorates it."""
    module = importlib.import_module(path[:-3].replace('/', '.'))
    if Path(module.__file__).resolve() != (REPOSITORY / path).resolve():
        raise ReachError(f'{module.__name__} was imported from {module.__file__}, and not from this tree')
    owner, _, name = function.rpartition('.')
    return inspect.unwrap(vars(getattr(module, owner))[name]).__code__


def analyses(live: bool = False) -> list:
    """The analysis of each placement function, in ``PLACEMENT``'s order. ``live``: of the code
    objects that RUN (``trader`` is imported, from this tree, and each function is the source
    that was read); else of the source alone, and nothing of ``trader`` is imported.

    Reading a file of eight thousand lines is a second or more, and a process may ask many
    times: what was found is kept for as long as the files are, to the byte, what they were
    when they were read (and, live, the functions that run are the ones that were analysed)."""
    texts = {path: (REPOSITORY / path).read_text() for path in dict.fromkeys(path for path, _function in PLACEMENT)}
    key = (live, INTERPRETER, str(REPOSITORY), PLACEMENT, tuple(texts.items()))
    kept = _ANALYSED.get(key)
    if kept is not None and (not live or all(_running(path, function) is code
                                             for (path, function), (_analysis, code) in zip(PLACEMENT, kept))):
        return [analysis for analysis, _code in kept]
    sources = {path: Source(path, text) for path, text in texts.items()}
    found = []
    for path, function in PLACEMENT:
        code = None
        if live:
            code = _running(path, function)
            if not same_code(code, compiled(sources[path], function)):
                raise ReachError(f'{function} as it is imported is not {path} as it is on disk')
        found.append((analyse(sources[path], function, code), code))
    _ANALYSED[key] = tuple(found)
    return [analysis for analysis, _code in found]


def harness() -> types.SimpleNamespace:
    """The execution model, imported: what a measurement is made with. (``tests`` and the
    repository have to be importable: they are under pytest, and ``main`` sees to it for the
    script.)"""
    from execution_model import catalogue, gateway
    from execution_model import explore as explorer
    from execution_model.judge import Judge
    from execution_model.world import World
    if explorer.SEPARATOR != SEPARATOR:
        raise ReachError('the explorer separates the symbols of a sequence otherwise than this script does')
    return types.SimpleNamespace(catalogue=catalogue, explorer=explorer, World=World, gateway=gateway, Judge=Judge)


def expected() -> dict:
    """scenario -> the record it is held to (as ``tests/test_execution_model.py`` reads it)."""
    from execution_model.explore import Record
    return {name: Record.from_json(each) for name, each in json.loads(RECORD.read_text())['scenarios'].items()}


def sequences_on_record() -> dict:
    """scenario -> how many sequences its record has, read without importing anything."""
    return {name: each['sequences'] for name, each in json.loads(RECORD.read_text())['scenarios'].items()}


def first_sequences(name: str, taken: Mapping, played: Sequence[Sequence[str]], spare: int) -> dict:
    """branch -> the sequence whose world it FIRST ran in, from the instrument's clock (``taken``:
    branch -> the number of the world, from 1, in which it first ran) and the sequences of a
    scenario in the order their worlds were booted (``played``).

    ``spare`` worlds were booted before the first sequence's: none; or one, where the first
    symbol of the alphabet does not apply at the start, and the world that was opened to ask
    was no sequence's. What ran THERE is what the family says is given, which runs first in
    every world of the scenario: so a branch that first ran in that world is on record with
    the first sequence, whose world took it in the same steps. (No scenario of the catalogue
    has such a world today; the default suite makes one, and holds this to it.)"""
    if not played:
        raise ReachError(f'{name}: no sequence was played, so no branch can be on record with one')
    reached = {}
    for branch, world in taken.items():
        if not 1 <= world <= len(played) + spare:
            raise ReachError(f'{name}: {branch} is on the clock at world {world} of {len(played) + spare}')
        reached[branch] = SEPARATOR.join(played[max(0, world - 1 - spare)])
    return reached


def measure(names: Sequence[str], events: str, said: Callable[[str], None] = lambda _line: None) -> dict:
    """Explore scenarios under the instrument, each held to its record.

    scenario -> {'sequences', 'digest', 'seconds', 'reached': {branch: the sequence whose world
    it first ran in}}. A scenario that is not its record is refused: what would be measured is
    not the exploration that is pinned."""
    model = harness()
    pinned = expected()
    found: dict = {}
    with Instrument(analyses(live=True), counting=[model.World.__init__.__code__]) as instrument:
        for name in names:
            began = time.perf_counter()
            instrument.begin()
            explored = model.explorer.explore(model.catalogue.SCENARIOS[name], events, pinned[name].ceilings())
            taken = instrument.taken()
            if explored.record != pinned[name] or explored.over or explored.record.stand:
                raise ReachError(f'{name} is not its record under the instrument: what was measured is not the '
                                 'exploration on record (tests/test_execution_model.py says where they differ)')
            # A world a sequence, in the order they were played: so the n-th world is the n-th sequence. (Where
            # the first symbol of an alphabet does not apply at the start, the first world was no sequence's.)
            spare = explored.worlds - len(explored.played)
            if instrument.calls != explored.worlds or spare not in (0, 1):
                raise ReachError(f'{name}: {instrument.calls} worlds were booted for {len(explored.played)} '
                                 f'sequences in {explored.worlds} worlds')
            reached = first_sequences(name, taken, [each.names for each in explored.played], spare)
            found[name] = {'sequences': explored.record.sequences, 'digest': explored.record.digest,
                           'seconds': round(time.perf_counter() - began, 1), 'reached': reached}
            said(f'{name}: {explored.record.sequences} sequences took {len(reached)} branches in '
                 f'{time.perf_counter() - began:.0f}s')
    return found


# A PROBE: something the model can already do, that takes a branch no sequence of tier 2 takes.
# Played and held to its claim by ``check``. Two kinds:
#
#   a sequence   {'world', 'start', 'then': [symbols], and at will 'broker', 'given': [symbols]}
#                symbols of the catalogue, in a world of the catalogue, played as the exploration
#                plays a sequence. It goes with a line that says what a branch NEEDS: the catalogue
#                can spell it, and no scenario's alphabet does
#   a cell       {'cell': [restored, token, gate record, order shape, account, contract]}
#                one cell of the chokepoint decision table (``catalogue.chokepoint_cells``): the real
#                chokepoint is handed a token no caller's request builds. It goes with a line that
#                says a branch is OUT OF SCOPE for sequences, and is the table's
SEQUENCE_KEYS = {'world', 'start', 'broker', 'given', 'then'}


def probe_text(probe: Mapping) -> str:
    if 'cell' in probe:
        restored, token, record, shape, account, contract = probe['cell']
        return (f'the chokepoint table\'s cell: a token `{token}` with the gate record `{record}`, for the order '
                f'`{shape}` on the account `{account}` and the contract `{contract}`'
                + (', beside a restored database' if restored else ''))
    given = f' after {", ".join(probe["given"])}' if probe.get('given') else ''
    broker = f' against a {probe["broker"]} broker' if probe.get('broker', 'prompt') != 'prompt' else ''
    return f'{SEPARATOR.join(probe["then"])}, in the {probe["world"]} world from {probe["start"]}{broker}{given}'


def probe_faults(probe, why: str = '') -> list:
    """What is wrong with a probe as it is written, beside the line it is with (nothing is run)."""
    if isinstance(probe, dict) and set(probe) == {'cell'}:
        cell = probe['cell']
        if not (isinstance(cell, list) and len(cell) == 6 and isinstance(cell[0], bool)
                and all(isinstance(name, str) for name in cell[1:])):
            return [f'a cell is [restored, token, gate record, order shape, account, contract], not {cell!r}']
        return [] if not why or why.startswith(TAGS[1]) else [
            'a cell of the chokepoint table is with a line that says "out of scope: ..." (no sequence reaches it)']
    if not isinstance(probe, dict) or not {'world', 'start', 'then'} <= set(probe) or set(probe) - SEQUENCE_KEYS:
        return [f'a probe is a sequence {{world, start, then, and at will broker and given}} or a {{cell}}, '
                f'not {probe!r}']
    if not (isinstance(probe['then'], list) and probe['then'] and all(isinstance(name, str) for name in probe['then'])):
        return [f'a probe\'s `then` is one or more symbols, not {probe["then"]!r}']
    if not (isinstance(probe.get('given', []), list) and all(isinstance(name, str) for name in probe.get('given', []))):
        return [f'a probe\'s `given` is symbols, not {probe["given"]!r}']
    return [] if not why or why.startswith(TAGS[0]) else [
        'a sequence is with a line that says "needs: ..." (it is what the branch needs)']


def _world_of(catalogue, name: str):
    """The world a probe names: one of the catalogue's; or SEVERAL of its worlds with one thing
    wrong each, at once ('approval-required+quote-silent'), where the catalogue has not
    declared that combination. It is put together as the catalogue puts its own together
    (what each states, what each boots with, how each is realised, in that order), and is
    NOT added to the catalogue: no product and no scenario gains a world by it."""
    if name in catalogue.WORLDS:
        return catalogue.WORLDS[name]
    parts = [catalogue.ENVIRONMENTS[part] for part in name.split('+')]
    if len(parts) < 2 or any(part.flags != 1 for part in parts):
        raise KeyError(name)
    states: dict = {}
    boot: dict = {}
    for part in parts:
        for held, said in ((states, dict(part.states)), (boot, dict(part.boot))):
            if any(key in held and held[key] != said[key] for key in said):
                raise ReachError(f'the worlds of {name!r} state one thing two ways')
            held.update(said)
    return dataclasses.replace(parts[0], name=name, states=tuple(sorted(states.items())),
                               boot=tuple(sorted(boot.items())),
                               realise=tuple(step for part in parts for step in part.realise),
                               how='; '.join(part.how for part in parts))


def scenario_of(model, probe: Mapping):
    """The scenario a sequence probe is one sequence of: its world, start and broker, an alphabet
    of its own symbols and no more, as deep as it is long. Made as the catalogue makes its
    own, and NOT added to it."""
    catalogue = model.catalogue
    try:
        family = catalogue.Family('a-probe-of-the-reach-ledger', 'a sequence no scenario explores',
                                  tuple(dict.fromkeys(probe['then'])), tuple(probe.get('given', ())))
        for name in family.alphabet + family.given:
            catalogue.named(name)
        return catalogue.Scenario(family, _world_of(catalogue, probe['world']), catalogue.STARTS[probe['start']],
                                  model.gateway.DISPOSITIONS[probe.get('broker', 'prompt')], len(probe['then']), 1)
    except KeyError as unknown:
        raise ReachError(f'the probe {probe_text(probe)} names {unknown}, which the catalogue does not have') from None


def _play_sequence(model, instrument: Instrument, probe: Mapping, events: str) -> set:
    """A sequence probe, played as the exploration plays a sequence, with NO finding answering
    for anything (``pinned=()``). A probe says what a sequence REACHES. What the specification
    says of it is asked by whoever judges it (the default suite judges every probe that
    nobody else plays, strictly), and must not decide whether it can be played: with the
    exploration's register, a verdict that a finding's predicate cannot read would stop the
    sequence here, and the branch it takes would be called unreachable for it."""
    scenario = scenario_of(model, probe)
    instrument.begin()
    try:
        model.explorer.play(scenario, tuple(probe['then']), events, pinned=())
    except model.explorer.ExploreError as error:
        raise ReachError(f'the probe {probe_text(probe)} is no sequence the model can play: {error}') from error
    return set(instrument.taken())


def _play_cell(model, instrument: Instrument, cell: Sequence, events: str) -> set:
    """One cell of the chokepoint table, as the table runs it, alone in a world of its own (a
    long of 100, nothing working, the database restored or not as the cell says)."""
    catalogue = model.catalogue
    restored, token, record, shape, account, contract = cell
    for name, column in ((token, catalogue.TOKENS), (record, catalogue.RECORDS), (shape, catalogue.ORDER_SHAPES),
                         (account, catalogue.ACCOUNTS), (contract, catalogue.CONTRACTS)):
        if name not in column:
            raise ReachError(f'the probe {probe_text({"cell": list(cell)})} names {name!r}, which is no value of '
                             'its column of the chokepoint table')
    with model.World(positions={model.gateway.X: 100}, events=events) as world:
        judge = model.Judge(world)
        world.restore_marker(restored)
        instrument.begin()
        catalogue.run_chokepoint_cell(world, judge, tuple(cell))
        return set(instrument.taken())


def play_probes(probes: Sequence[Mapping], events: str = 'memory') -> list:
    """Play each probe under the instrument, in a world of its own: the set of branches each
    took. A sequence is played as the exploration plays one (what is given, the sequence, a
    second more), a cell as the chokepoint table runs one. What the specification says of
    either is nobody's concern here: a probe says what something REACHES."""
    model = harness()
    took = []
    with Instrument(analyses(live=True)) as instrument:
        for probe in probes:
            took.append(_play_cell(model, instrument, probe['cell'], events) if 'cell' in probe
                        else _play_sequence(model, instrument, probe, events))
    return took


def _noted(took: dict, taken, probe: dict, same: Callable[[dict], bool], most: int = 3) -> None:
    for branch in taken:
        cells_of = took.setdefault(branch, [])
        if sum(1 for cell in cells_of if same(cell)) < most:
            cells_of.append(probe)


def product(worlds: Sequence[str], said: Callable[[str], None] = lambda _line: None) -> dict:
    """Every caller action of the catalogue, in each of ``worlds``, from every start, one at a
    time and each from the start again (the cells of the single-step product, on the in-memory
    event table): branch -> the cells that took it, as sequences of one symbol, the first few
    of each world."""
    model = harness()
    catalogue = model.catalogue
    took: dict = {}
    with Instrument(analyses(live=True)) as instrument:
        for world in worlds:
            began, cells = time.perf_counter(), 0
            for start in catalogue.starts(2):
                with catalogue.Scene(catalogue.WORLDS[world], start) as scene:
                    for symbol in catalogue.symbols(2):
                        instrument.begin()
                        if scene.run(symbol) is None:
                            continue
                        cells += 1
                        taken = instrument.taken()
                        scene.clear()
                        _noted(took, taken, {'world': world, 'start': start.name, 'then': [symbol.name]},
                               lambda cell: cell['world'] == world)
            said(f'{world}: {cells} cells in {time.perf_counter() - began:.0f}s')
    return took


def table(halves: Sequence[str], said: Callable[[str], None] = lambda _line: None) -> dict:
    """Every cell of the chokepoint table of each of ``halves`` ('restored/token' or
    'current/token': one world each, as the table's own test runs them, on the in-memory event
    table): branch -> the cells that took it, as probes, the first few of each half."""
    import itertools
    model = harness()
    catalogue = model.catalogue
    took: dict = {}
    with Instrument(analyses(live=True)) as instrument:
        for half in halves:
            database, _, token = half.partition('/')
            if database not in ('restored', 'current') or token not in catalogue.TOKENS:
                raise ReachError(f'a half of the chokepoint table is restored/TOKEN or current/TOKEN, not {half!r}')
            began, cells = time.perf_counter(), 0
            with model.World(positions={model.gateway.X: 100}) as world:
                judge = model.Judge(world)
                world.restore_marker(database == 'restored')
                for record, shape, account, contract in itertools.product(
                        catalogue.RECORDS, catalogue.ORDER_SHAPES, catalogue.ACCOUNTS, catalogue.CONTRACTS):
                    cell = [database == 'restored', token, record, shape, account, contract]
                    instrument.begin()
                    catalogue.run_chokepoint_cell(world, judge, tuple(cell))
                    cells += 1
                    _noted(took, instrument.taken(), {'cell': cell}, lambda other: other['cell'][:2] == cell[:2])
            said(f'{half}: {cells} cells in {time.perf_counter() - began:.0f}s')
    return took


def sequences_held(catalogue, ledger: Mapping) -> list:
    """Every sequence the ledger HOLDS, each as a sequence probe and each once, in the ledger's
    order: the first sequence of every branch that ran (in its scenario's world, from its
    start, against its broker, after what its family says is given), and every sequence a
    line carries as its probe, with each of its beginnings. They are what ``suggest --deep``
    goes one symbol further than. (A scenario whose servers take time to start is left out:
    a probe has no word for a boot interleaving.)"""
    found: dict = {}

    def held(probe: dict) -> None:
        found.setdefault(json.dumps(probe, sort_keys=True), probe)
    for _name, _function, _decision, _outcome, line in branches_of(ledger):
        if line.get('scenarios'):
            scenario_name, _, sequence = line['first'].partition(WITNESS)
            scenario = catalogue.SCENARIOS[scenario_name]
            if scenario.zmq_start:
                continue
            probe = {'world': scenario.environment.name, 'start': scenario.start.name,
                     'then': sequence.split(SEPARATOR)}
            if scenario.disposition.name != 'prompt':
                probe['broker'] = scenario.disposition.name
            if scenario.family.given:
                probe['given'] = list(scenario.family.given)
            held(probe)
        elif 'probe' in line and 'cell' not in line['probe']:
            for length in range(1, len(line['probe']['then']) + 1):
                held({**line['probe'], 'then': line['probe']['then'][:length]})
    return list(found.values())


def deeper(prefixes: Sequence[Mapping], said: Callable[[str], None] = lambda _line: None,
           symbols: Optional[Sequence[str]] = None) -> dict:
    """ONE SYMBOL MORE: after each of ``prefixes`` (a sequence probe each), every caller symbol
    of the catalogue that applies there (``symbols``: of those only), played after it as one
    sequence in a world of its own, on the in-memory event table: branch -> the sequences
    that took it, as probes, the first few of each prefix. Whether a symbol applies after a
    prefix is ASKED, as the exploration asks it, in a world that is opened for the question."""
    model = harness()
    catalogue = model.catalogue
    callers = list(catalogue.symbols(TIER)) + list(catalogue.SEQUENCE_ONLY.values())
    took: dict = {}
    with Instrument(analyses(live=True)) as instrument:
        for prefix in prefixes:
            began, plays = time.perf_counter(), 0
            scenario = scenario_of(model, prefix)
            with catalogue.Scene(scenario.environment, scenario.start, disposition=scenario.disposition) as scene:
                for name in tuple(prefix.get('given', ())) + tuple(prefix['then']):
                    if catalogue.named(name).run(scene) is None:
                        raise ReachError(f'{probe_text(prefix)} is no sequence the model can play: {name} does not '
                                         'apply where its turn comes')
                applying = [symbol.name for symbol in callers
                            if (symbols is None or symbol.name in symbols) and symbol.applies(scene)]
            for name in applying:
                probe = {**prefix, 'then': list(prefix['then']) + [name]}
                plays += 1
                _noted(took, _play_sequence(model, instrument, probe, 'memory'), probe,
                       lambda other: other['then'][:-1] == probe['then'][:-1] and {
                           key: other.get(key) for key in ('world', 'start', 'broker', 'given')} == {
                           key: probe.get(key) for key in ('world', 'start', 'broker', 'given')})
            said(f'after {probe_text(prefix)}: {plays} sequences in {time.perf_counter() - began:.0f}s')
    return took


# ---------------------------------------------------------------------------
# THE LEDGER
# ---------------------------------------------------------------------------

ABOUT = (
    'The reach ledger of the execution model (scripts/execution_reach.py says what every word here means). Per '
    'placement function, its decisions in source order; of each outcome, in how many scenarios of tier 2 of the '
    'exploration it ran and the first sequence that ran it, or that it did not run and the line that answers for '
    'that: the symbol it needs, or why it is out of scope; and who signed the line. Where the model can already do '
    'something that takes the branch, the line carries it as a probe (a sequence of the catalogue\'s symbols, or a '
    'cell of the chokepoint table), which `check` plays and holds to the claim. Where what it needs is a later '
    'component\'s to bring, the line says which (`waits`). `line` is where a decision was when the ledger was '
    'taken, and is no part of its identity. Held by `python scripts/execution_reach.py check`; taken again, a '
    'reviewed act, by `record`.')


def fingerprint() -> str:
    """Of everything a measurement depends on, to the byte: production's code, the model (the
    record it is held to is one of its files), the specification, the configuration a world
    is made from, the lock file of what is installed, the interpreter, and this script, which
    is the instrument. What a job measured is used again for this tree and for no other; and
    a run whose tree changed under it is refused (``run_jobs``). (More than is needed, on
    purpose: the price of a file too many is a measurement taken again.)"""
    digest = hashlib.sha256(sys.version.encode() + b'\0' + SCRIPT.read_bytes() + b'\0')
    files = (sorted((REPOSITORY / 'trader').rglob('*.py'))
             + sorted((REPOSITORY / 'tests' / 'execution_model').glob('*'))
             + [REPOSITORY / 'tests' / 'invariants' / 'execution_spec.py']
             + sorted((REPOSITORY / 'config_defaults').glob('*')) + [REPOSITORY / 'uv.lock'])
    for path in files:
        if path.is_file():
            digest.update(str(path.relative_to(REPOSITORY)).encode() + b'\0' + path.read_bytes() + b'\0')
    return digest.hexdigest()


def merged(parts: Mapping, order: Sequence[str]) -> dict:
    """branch -> (in how many scenarios it ran, the first of them in ``order`` and the sequence
    of it that ran it first), from what each scenario's measurement took."""
    reach: dict = {}
    for name in order:
        for branch, sequence in parts[name]['reached'].items():
            count, first = reach.get(branch, (0, ''))
            reach[branch] = (count + 1, first or f'{name}{WITNESS}{sequence}')
    return reach


def reach_digest(reach: Mapping) -> str:
    """One number for a whole measurement: every branch that ran, in how many scenarios, and
    the sequence that ran it first. Two runs of one tree have the same."""
    lines = [f'{branch}\t{count}\t{first}' for branch, (count, first) in sorted(reach.items())]
    return hashlib.sha256('\n'.join(lines).encode()).hexdigest()


def exploration(names: Sequence[str], parts: Mapping, events: str) -> dict:
    """What was measured, for the ledger's head: so that it says which exploration it is of."""
    over = hashlib.sha256('\n'.join(f'{name} {parts[name]["digest"]}' for name in names).encode()).hexdigest()
    return {'tier': TIER, 'events': events, 'scenarios': len(names),
            'sequences': sum(parts[name]['sequences'] for name in names), 'digest': over}


LINE_KEYS = ('why', 'signed', 'probe', 'waits')     # what a line is made of, beside the `scenarios: 0` it answers for


def waits_faults(waits, why: str = '', probed: bool = False) -> list:
    """What is wrong with what a line says it waits for, beside the line it is with."""
    if not (isinstance(waits, list) and waits and all(isinstance(each, str) for each in waits)
            and waits == [each for each in LATER if each in waits]):
        return [f'`waits` names the later components that are to bring what the branch needs (of {list(LATER)}, '
                f'each once, in that order), not {waits!r}']
    if why and not why.startswith(TAGS[0]):
        return ['what a later component is to bring is what a branch NEEDS: `waits` is with a line that says '
                '"needs: ..."']
    if probed:
        return ['a line that waits for a later component has no probe: a branch something takes today waits for '
                'nothing']
    return []


def lines_of(ledger: Optional[Mapping]) -> dict:
    """(function, kind, test, nth, outcome) -> (the decision's `within`, how many decisions of
    the function have that kind and test, the outcome as the ledger holds it), of every
    outcome an earlier ledger holds a line for."""
    held: dict = {}
    for function, entry in ((ledger or {}).get('functions') or {}).items():
        siblings: dict = {}
        for decision in entry['decisions']:
            siblings[decision['kind'], decision['test']] = siblings.get((decision['kind'], decision['test']), 0) + 1
        for decision in entry['decisions']:
            for outcome in OUTCOMES[decision['kind']]:
                if decision[outcome].get('why'):
                    held[function, decision['kind'], decision['test'], decision['nth'], outcome] = (
                        decision['within'], siblings[decision['kind'], decision['test']], decision[outcome])
    return held


def build(found: Sequence[Analysis], reach: Mapping, measured: Mapping, earlier: Optional[Mapping] = None) -> tuple:
    """(the ledger of a measurement, what became of the earlier one's lines: for a person).

    A line of ``earlier`` is carried to the branch it was written for and to no other: the
    same function, kind, test and place among the tests like it, in a statement whose first
    line has not changed, among as many such tests as there were. A branch that RAN carries
    nothing: its line is retired, and said. And a branch that ran when ``earlier`` was taken
    and does not now is SAID, with the sequence that used to take it: it has no line, so the
    ledger is not whole until somebody writes what it needs now (taking the ledger again
    never makes a lost branch quiet)."""
    held = lines_of(earlier)
    ran = {(function, decision['kind'], decision['test'], decision['nth'], outcome): decision[outcome]
           for function, entry in ((earlier or {}).get('functions') or {}).items()
           for decision in entry['decisions'] for outcome in OUTCOMES[decision['kind']]
           if decision[outcome].get('scenarios')}
    notes = []
    functions: dict = {}
    carried = set()
    for analysis in found:
        siblings: dict = {}
        for decision in analysis.decisions:
            siblings[decision.kind, decision.test] = siblings.get((decision.kind, decision.test), 0) + 1
        decisions = []
        for decision in analysis.decisions:
            entry = {'line': decision.line, 'kind': decision.kind, 'test': decision.test, 'nth': decision.nth,
                     'within': decision.within}
            for outcome in decision.outcomes:
                branch = decision.branch(outcome)
                key = decision.identity + (outcome,)
                if branch in reach:
                    count, first = reach[branch]
                    entry[outcome] = {'scenarios': count, 'first': first}
                    if key in held:
                        carried.add(key)
                        notes.append(f'now reached, and its line is retired: {branch} (it was: {held[key][2]["why"]})')
                    continue
                entry[outcome] = {'scenarios': 0, 'why': '', 'signed': ''}
                if key in ran:
                    notes.append(f'NO LONGER REACHED, and it has no line: {branch} (it ran in {ran[key]["scenarios"]} '
                                 f'scenarios, first in {ran[key].get("first", "")})')
                if key in held:
                    within, among, line = held[key]
                    if within == decision.within and among == siblings[decision.kind, decision.test]:
                        entry[outcome] = {'scenarios': 0, **{name: line[name] for name in LINE_KEYS if name in line}}
                        carried.add(key)
                    else:
                        carried.add(key)
                        notes.append(f'NOT carried (its statement, or the tests like it, changed): {branch}; the '
                                     f'line was: {line["why"]}')
            decisions.append(entry)
        every = analysis.branches()
        functions[analysis.function] = {'path': analysis.path, 'reached': sum(1 for branch in every if branch in reach),
                                        'branches': len(every), 'not counted': len(analysis.uncounted),
                                        'decisions': decisions}
    for key in sorted(set(held) - carried):
        notes.append(f'its branch is gone from the source: {key[0]} :: {key[1]} {key[2]} #{key[3]} -> {key[4]}; the '
                     f'line was: {held[key][2]["why"]}')
    unknown = sorted(set(reach) - {branch for analysis in found for branch in analysis.branches()})
    if unknown:
        raise ReachError(f'the measurement took branches the analysis does not have: {unknown[:3]}')
    ledger = {'about': ABOUT, 'python': '.'.join(map(str, INTERPRETER)), 'measured': dict(measured),
              'reached': sum(entry['reached'] for entry in functions.values()),
              'branches': sum(entry['branches'] for entry in functions.values()), 'functions': functions}
    return ledger, notes


def read_ledger(path: Optional[Path] = None) -> dict:
    path = LEDGER if path is None else path
    if not path.exists():
        raise ReachError(f'there is no ledger at {path}: take one (`record`)')
    try:
        return json.loads(path.read_text())
    except ValueError as error:
        raise ReachError(f'{path} cannot be read as a ledger ({error}): put it back as it was committed, or take it '
                         'again (`record`)') from error


def written(ledger: Mapping) -> str:
    """The ledger as it is on file: a decision is three lines (what it is; one outcome; the
    other), so that a line of the ledger is a line of the file, and a change to one is one
    line of a diff."""
    def one(value) -> str:
        return json.dumps(value, ensure_ascii=False)
    out = ['{']
    out += [f' {one(key)}: {one(ledger[key])},' for key in ('about', 'python', 'measured', 'reached', 'branches')]
    out.append(' "functions": {')
    functions = list(ledger['functions'])
    for function in functions:
        entry = ledger['functions'][function]
        out.append(f'  {one(function)}: {{')
        out += [f'   {one(key)}: {one(entry[key])},' for key in ('path', 'reached', 'branches', 'not counted')]
        out.append('   "decisions": [')
        for index, decision in enumerate(entry['decisions']):
            head = {key: decision[key] for key in ('line', 'kind', 'test', 'nth', 'within')}
            first, second = OUTCOMES[decision['kind']]
            last = index + 1 == len(entry['decisions'])
            out += [f'    {one(head)[:-1]},', f'     {one(first)}: {one(decision[first])},',
                    f'     {one(second)}: {one(decision[second])}}}' + ('' if last else ',')]
        out += ['   ]', '  }' + (',' if function != functions[-1] else '')]
    out += [' }', '}']
    text = '\n'.join(out) + '\n'
    if json.loads(text) != ledger:
        raise ReachError('the ledger as it would be written is not the ledger: it holds something a ledger has not')
    return text


def write_ledger(ledger: Mapping, path: Optional[Path] = None) -> None:
    (LEDGER if path is None else path).write_text(written(ledger))


def branches_of(ledger: Mapping) -> Iterator[tuple]:
    """(branch name, function, the decision's entry, the outcome, what the ledger holds of it)."""
    for function, entry in ledger['functions'].items():
        for decision in entry['decisions']:
            for outcome in OUTCOMES[decision['kind']]:
                name = f'{function} :: {decision["kind"]} {decision["test"]} #{decision["nth"]} -> {outcome}'
                yield name, function, decision, outcome, decision[outcome]


def faults(ledger: Mapping, found: Sequence[Analysis]) -> list:
    """What is wrong with a ledger as it stands, against the source as it stands: without a
    world. It is of the ten functions and of this interpreter; its decisions are the source's,
    to the statement each is in; every outcome is reached with its first sequence or is not
    reached with its line; a line is one of the two kinds, and is signed; a probe is with
    the kind of line it is evidence for; a later component is waited for by a line that says
    what a branch needs and has no probe; and what it adds up to is what it says."""
    try:
        return _faults(ledger, found)
    except (KeyError, TypeError, AttributeError) as error:
        return [f'the ledger is not in the shape of one ({type(error).__name__}: {error}): take it again']


def _faults(ledger: Mapping, found: Sequence[Analysis]) -> list:
    wrong = []
    if ledger.get('python') != '.'.join(map(str, INTERPRETER)):
        wrong.append(f'the ledger is of Python {ledger.get("python")}, and the instrument of '
                     f'{INTERPRETER[0]}.{INTERPRETER[1]}')
    if list(ledger.get('functions', {})) != [function for _path, function in PLACEMENT]:
        wrong.append(f'the ledger is of {list(ledger.get("functions", {}))}, and the placement functions are '
                     f'{[function for _path, function in PLACEMENT]}')
        return wrong
    for analysis in found:
        entry = ledger['functions'][analysis.function]
        on_file = [(each['kind'], each['test'], each['nth'], each['within']) for each in entry['decisions']]
        in_source = [(each.kind, each.test, each.nth, each.within) for each in analysis.decisions]
        if on_file != in_source:
            gone = [each for each in on_file if each not in in_source]
            new = [each for each in in_source if each not in on_file]
            wrong.append(f'{analysis.function} is not the function the ledger was taken on: record again. '
                         f'{len(gone)} decisions of the ledger are not in the source (the first: {gone[:2]}), and '
                         f'{len(new)} of the source are not in the ledger (the first: {new[:2]})'
                         + ('' if gone or new else '; the same decisions, in another order'))
            continue
        if entry.get('not counted') != len(analysis.uncounted) or entry.get('path') != analysis.path:
            wrong.append(f'{analysis.function}: what is not counted of it, or where it is, is not what the ledger says')
        reached = sum(1 for each in entry['decisions'] for outcome in OUTCOMES[each['kind']]
                      if each[outcome].get('scenarios', 0) > 0)
        if (entry.get('reached'), entry.get('branches')) != (reached, 2 * len(entry['decisions'])):
            wrong.append(f'{analysis.function}: the ledger says {entry.get("reached")} of {entry.get("branches")}, '
                         f'and holds {reached} of {2 * len(entry["decisions"])}')
    if not wrong and (ledger.get('reached'), ledger.get('branches')) != (
            sum(entry['reached'] for entry in ledger['functions'].values()),
            sum(entry['branches'] for entry in ledger['functions'].values())):
        wrong.append('what the ledger says it adds up to is not what its functions add up to')
    for name, _function, _decision, _outcome, held in branches_of(ledger):
        scenarios = held.get('scenarios')
        if not isinstance(scenarios, int) or isinstance(scenarios, bool) or scenarios < 0:
            wrong.append(f'{name}: in how many scenarios it ran is a count, not {scenarios!r}')
        elif scenarios:
            if set(held) != {'scenarios', 'first'} or WITNESS not in str(held['first']):
                wrong.append(f'{name}: a branch that ran holds the first sequence that ran it, and nothing else')
        else:
            why, signed = held.get('why', ''), held.get('signed', '')
            if not isinstance(why, str) or not any(why.startswith(tag) and why[len(tag):].strip() for tag in TAGS):
                wrong.append(f'{name}: NO LINE. A branch that did not run says "needs: ..." (the symbol it needs) or '
                             f'"out of scope: ..." (why no symbol reaches it)' + (f', not {why!r}' if why else ''))
            elif not (isinstance(signed, str) and signed.strip()):
                wrong.append(f'{name}: its line is not signed')
            more = sorted(set(held) - {'scenarios', *LINE_KEYS})
            if more:
                wrong.append(f'{name}: {more} are no part of a line')
            if 'probe' in held:
                wrong += [f'{name}: {fault}'
                          for fault in probe_faults(held['probe'], why if isinstance(why, str) else '')]
            if 'waits' in held:
                wrong += [f'{name}: {fault}' for fault in waits_faults(
                    held['waits'], why if isinstance(why, str) else '', 'probe' in held)]
    return wrong


def compare(ledger: Mapping, reach: Mapping, complete: bool) -> list:
    """What differs between a measurement and the ledger: every difference, named. ``complete``:
    the measurement is of the whole of tier 2. Then the two have to be the SAME: a branch on
    record that it did not take is LOST; and a branch that ran in another number of
    scenarios than is on record, or first in another sequence, is a ledger that is not of
    this exploration (nothing was lost by it, and it is not the ledger all the same: a count
    on file that no measurement comes to is a number somebody wrote). Else the measurement is
    of some scenarios, and can only show a branch the ledger does not know to be reached."""
    fails = []
    otherwise = []
    unknown = sorted(set(reach) - {name for name, *_rest in branches_of(ledger)})
    if unknown:
        fails.append(f'the measurement took {len(unknown)} branches the ledger does not have (the first: '
                     f'{unknown[0]}): the ledger is not of this source')
    for name, _function, decision, _outcome, held in branches_of(ledger):
        on_record = held.get('scenarios', 0) > 0
        if name in reach and not on_record:
            count, first = reach[name]
            fails.append(f'REACHED, and the ledger says it is not: {name} (line {decision["line"]} when recorded)\n'
                         f'      it ran in {count} scenarios, first in {first}\n'
                         f'      its line: {held.get("why", "")!r}: record again, and the line is retired')
        elif on_record and name not in reach and complete:
            fails.append(f'NO LONGER REACHED: {name} (line {decision["line"]} when recorded)\n'
                         f'      it ran in {held["scenarios"]} scenarios, first in {held["first"]}')
        elif on_record and complete and (held['scenarios'], held['first']) != tuple(reach[name]):
            count, first = reach[name]
            otherwise.append(f'{name}\n      on record: {held["scenarios"]} scenarios, first in {held["first"]}\n'
                             f'      measured:  {count} scenarios, first in {first}')
    if otherwise:
        more = f'\n      ... and {len(otherwise) - 5} more' if len(otherwise) > 5 else ''
        fails.append(f'REACHED OTHERWISE THAN IS ON RECORD: {len(otherwise)} branches ran in another number of '
                     'scenarios, or first in another sequence, than the ledger says. Nothing was lost; the ledger '
                     'is not of this exploration, and `record` takes it again\n      '
                     + '\n      '.join(otherwise[:5]) + more)
    return fails


def probes_of(ledger: Mapping) -> list:
    """[(branch name, its probe)] of every line that has one."""
    return [(name, held['probe']) for name, _function, _decision, _outcome, held in branches_of(ledger)
            if 'probe' in held]


def distinct_probes(ledger: Mapping) -> list:
    """The probes of the ledger, each once, in its order. (Several lines may have one probe.)"""
    return list({json.dumps(probe, sort_keys=True): probe for _name, probe in probes_of(ledger)}.values())


def hold_probes(ledger: Mapping, events: str = 'memory', took: Optional[Sequence] = None) -> list:
    """Play every probe of the ledger (``took``: what each of ``distinct_probes`` took, if
    somebody has played them already), and hold the lines to it BOTH ways. What fails:

        a probe that does not take the branch it is the line of
        a probe that takes a branch whose line SAYS OTHERWISE: one that is on record as not
        reached and carries no probe at all (its line says nothing takes it, or a request no
        symbol makes, or a later component); or, the probe being a sequence of the
        catalogue's symbols, one whose line carries only a cell of the chokepoint table
        (which says no sequence takes it)
    """
    lines = probes_of(ledger)
    distinct = distinct_probes(ledger)
    took = play_probes(distinct, events) if took is None else took
    by = {json.dumps(probe, sort_keys=True): each for probe, each in zip(distinct, took)}
    fails = [f'A PROBE DOES NOT TAKE ITS BRANCH: {name}\n      the probe: {probe_text(probe)}'
             for name, probe in lines if name not in by[json.dumps(probe, sort_keys=True)]]
    held = {name: each for name, _function, _decision, _outcome, each in branches_of(ledger)}
    for probe, each in zip(distinct, took):
        for name in sorted(each):
            line = held[name]
            if line.get('scenarios') or ('probe' in line and ('cell' in probe or 'cell' not in line['probe'])):
                continue
            fails.append(f'A PROBE TAKES A BRANCH WHOSE LINE SAYS OTHERWISE: {name}\n'
                         f'      the probe: {probe_text(probe)}\n      its line: {line.get("why", "")!r}')
    return fails


KINDS = (
    'need what the catalogue already has: a symbol no alphabet has, a sequence no scenario is deep enough for, worlds '
    'it has not put together (each line a sequence that takes the branch, played by check)',
    'need what a later component is to bring, and say which (`waits`): ' + ', '.join(LATER),
    'need a symbol nobody has planned: a request no symbol makes, or a broker the simulated gateway is not',
    'out of scope for sequences, and taken by the chokepoint table (each line a cell of it, played by check)',
    'out of scope: taken by nothing in the model',
    'have NO LINE',
)


def kind_of(held: Mapping) -> str:
    """The kind of line a branch that did not run has (one of ``KINDS``). By what the line IS
    made of (its tag, its probe, its ``waits``), never by a word of its text."""
    why, probe = held.get('why') or '', held.get('probe')
    if why.startswith(TAGS[0]):
        return KINDS[0] if probe else KINDS[1] if held.get('waits') else KINDS[2]
    if why.startswith(TAGS[1]):
        return KINDS[3] if probe else KINDS[4]
    return KINDS[5]


def kinds_of(ledger: Mapping) -> dict:
    """What the branches that did not run come to, by the kind of line each has."""
    counts = dict.fromkeys(KINDS, 0)
    for _name, _function, _decision, _outcome, held in branches_of(ledger):
        if not held.get('scenarios'):
            counts[kind_of(held)] += 1
    return {kind: count for kind, count in counts.items() if count or kind != KINDS[5]}


def report(ledger: Mapping, everything: bool = False) -> str:
    """The ledger for a person: reached / total a function, and every branch that did not run
    with its line (``everything``: and every one that did, with the sequence that ran it)."""
    measured = ledger['measured']
    lines = [f'The reach ledger: tier {measured["tier"]} of the exploration ({measured["scenarios"]} scenarios, '
             f'{measured["sequences"]} sequences) takes {ledger["reached"]} of the {ledger["branches"]} branches of '
             f'the placement functions.', '']
    width = max(len(function) for function in ledger['functions'])
    for function, entry in ledger['functions'].items():
        apart = f'   ({entry["not counted"]} not counted: a context manager\'s)' if entry['not counted'] else ''
        lines.append(f'  {function:<{width}}  {entry["reached"]:>3} / {entry["branches"]:<3}{apart}')
    lines += ['', f'  not reached: {ledger["branches"] - ledger["reached"]}', *(
        f'    {count:>3}  {kind}' for kind, count in kinds_of(ledger).items()), '']
    for function, entry in ledger['functions'].items():
        lines.append(f'== {function} ({entry["path"]}): {entry["reached"]} / {entry["branches"]}')
        for decision in entry['decisions']:
            for outcome in OUTCOMES[decision['kind']]:
                held = decision[outcome]
                branch = f'{decision["kind"]} {decision["test"]} #{decision["nth"]} -> {outcome}'
                if held.get('scenarios'):
                    if everything:
                        lines.append(f'   {decision["line"]:>5}  {branch}\n          reached in {held["scenarios"]} '
                                     f'scenarios; first: {held["first"]}')
                    continue
                lines.append(f'   {decision["line"]:>5}  {branch}        [in: {decision["within"]}]\n'
                             f'          {held.get("why") or "NO LINE"}'
                             + (f'\n          probe: {probe_text(held["probe"])}' if 'probe' in held else '')
                             + (f'\n          waits for: {", ".join(held["waits"])}' if 'waits' in held else '')
                             + (f'   [{held["signed"]}]' if held.get('signed') else ''))
        lines.append('')
    return '\n'.join(lines)


def sign(ledger: dict, lines: Mapping, by: str) -> list:
    """Put lines on branches of the ledger that did not run: ``lines`` is {branch name: the line,
    or {'why': the line, and at will 'probe': ..., 'waits': [...]}}. Every one is signed
    ``by``. What is wrong with the request (and then nothing was put anywhere)."""
    held = {name: each for name, _function, _decision, _outcome, each in branches_of(ledger)}
    wrong = []
    if not by.strip():
        wrong.append('a line is signed: say by whom (--by)')
    for name, line in lines.items():
        line = {'why': line} if isinstance(line, str) else line
        if name not in held:
            wrong.append(f'{name}: the ledger has no such branch')
        elif held[name].get('scenarios'):
            wrong.append(f'{name}: it is reached: a line is for a branch that is not')
        elif (not isinstance(line, dict) or set(line) - {'why', 'probe', 'waits'}
              or not isinstance(line.get('why'), str)):
            wrong.append(f'{name}: a line is its text, or {{why, and at will probe and waits}}')
        elif not any(line['why'].startswith(tag) and line['why'][len(tag):].strip() for tag in TAGS):
            wrong.append(f'{name}: a line says "needs: ..." or "out of scope: ...", not {line["why"]!r}')
        elif 'probe' in line and probe_faults(line['probe'], line['why']):
            wrong.append(f'{name}: {probe_faults(line["probe"], line["why"])[0]}')
        elif 'waits' in line and waits_faults(line['waits'], line['why'], 'probe' in line):
            wrong.append(f'{name}: {waits_faults(line["waits"], line["why"], "probe" in line)[0]}')
    if wrong:
        return wrong
    for name, line in lines.items():
        line = {'why': line} if isinstance(line, str) else line
        held[name].clear()
        held[name].update({'scenarios': 0, 'why': line['why'], 'signed': by.strip(),
                           **{key: line[key] for key in ('probe', 'waits') if key in line}})
    return []


# ---------------------------------------------------------------------------
# Measuring in several processes, and going on from where a run was interrupted
# ---------------------------------------------------------------------------

ALONE = 150                         # a scenario of this many sequences is a job by itself; smaller ones share one
JOB_LIMIT = 3600.0                  # REAL seconds a job may take (the longest has taken 240 on a loaded machine): a
#                                     job that hangs is killed and said, and is not waited for for ever


def jobs_of(names: Sequence[str]) -> list:
    """The scenarios in jobs, the heaviest first: one process a job."""
    weight = sequences_on_record()
    heavy = sorted((name for name in names if weight[name] >= ALONE), key=lambda name: (-weight[name], name))
    jobs = [[name] for name in heavy]
    shared: list = []
    for name in sorted((name for name in names if weight[name] < ALONE), key=lambda name: (-weight[name], name)):
        for job in shared:
            if sum(weight[each] for each in job) + weight[name] <= ALONE:
                job.append(name)
                break
        else:
            shared.append([name])
    return jobs + shared


def run_jobs(command: str, jobs: Sequence[Sequence[str]], extra: Sequence[str], workers: int, work: Path,
             said: Callable[[str], None]) -> list:
    """Run ``command`` (a private command of this script) once a job, ``workers`` processes at
    a time: what each job wrote, in the order of ``jobs`` (whatever order they ended in). What
    a job wrote for this tree in an earlier run of the same ``work`` directory is used again,
    and that job is not run. A job that measured ANOTHER tree than the one this run began on
    (somebody edited a file while it ran) is refused: a measurement is of one tree."""
    if not 1 <= workers <= MOST_JOBS:
        raise ReachError(f'--jobs is 1 to {MOST_JOBS}: the machine is shared')
    work.mkdir(parents=True, exist_ok=True)
    mark = fingerprint()
    parts = [work / f'{command}-{hashlib.sha1(json.dumps([list(job), list(extra)]).encode()).hexdigest()[:16]}.json'
             for job in jobs]
    waiting = []
    for job, part in zip(jobs, parts):
        if part.exists():
            try:
                if json.loads(part.read_text()).get('fingerprint') == mark:
                    continue
            except (ValueError, AttributeError):
                pass                                # (not something a job wrote: measured again)
            part.unlink()
        waiting.append((list(job), part))
    if len(waiting) < len(jobs):
        said(f'{len(jobs) - len(waiting)} of {len(jobs)} jobs were measured on this tree before, in {work}: used again')
    running: dict = {}                              # the process of each job that is running, by where it writes
    failed: list = []
    stop = threading.Event()                        # set by the first job that fails, and by an interrupt
    done = len(jobs) - len(waiting)
    began = time.perf_counter()

    def one(job: list, part: Path) -> Optional[float]:
        """One job, in a process of its own, WAITED for by a thread of its own: nobody polls and
        nobody sleeps. The REAL seconds it took; None: it was not started, or it failed (and
        ``failed`` says how). Once a job has failed no other is started: the ones that are
        running end, and the run says what failed."""
        if stop.is_set():
            return None
        of = f'the job of {job[0]}' + (f' and {len(job) - 1} more' if len(job) > 1 else '')
        log = part.with_suffix('.log')
        started = time.perf_counter()
        with log.open('w') as output:
            process = subprocess.Popen(
                [sys.executable, str(SCRIPT), f'_{command}', '--out', str(part), *extra, *job],
                cwd=REPOSITORY, stdout=output, stderr=subprocess.STDOUT)
        running[part] = process
        try:
            process.wait(timeout=JOB_LIMIT)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()
            failed.append(f'{of} was still running after {JOB_LIMIT:g}s, and was killed: {log}\n'
                          + log.read_text()[-3000:])
            stop.set()
            return None
        finally:
            running.pop(part, None)
        if process.returncode != 0 or not part.exists():
            failed.append(f'{of} ended with {process.returncode}: {log}\n' + log.read_text()[-3000:])
            stop.set()
            return None
        return time.perf_counter() - started

    pool = concurrent.futures.ThreadPoolExecutor(max_workers=workers, thread_name_prefix='execution-reach-job')
    try:
        futures = {pool.submit(one, job, part): job for job, part in waiting}
        for future in concurrent.futures.as_completed(futures):
            job, took = futures[future], future.result()
            if took is None:
                continue
            done += 1
            said(f'[{done}/{len(jobs)}] {job[0]}' + (f' and {len(job) - 1} more' if len(job) > 1 else '')
                 + f': {took:.0f}s ({time.perf_counter() - began:.0f}s in all)')
    finally:
        stop.set()                                  # (left by an interrupt: no job is started after it ...
        for process in list(running.values()):      # ... and nothing goes on measuring for nobody)
            process.kill()
        pool.shutdown(wait=True, cancel_futures=True)
    if failed:
        raise ReachError('a job failed (what the others measured is kept in '
                         f'{work}, and a run with --work {work} goes on from there):\n' + '\n'.join(failed))
    found = []
    for part in parts:
        wrote = json.loads(part.read_text())
        if wrote.get('fingerprint') != mark:
            raise ReachError(f'{part.name} was measured on another tree than this run began on: a file of the '
                             'production code, the model, the specification or this script changed while it ran. '
                             f'Run it again (--work {work}: what was measured on the tree as it is now is used again)')
        found.append(wrote['found'])
    return found


def write_part(path: Path, found: Mapping) -> None:
    scratch = path.with_suffix('.partial')
    scratch.write_text(json.dumps({'fingerprint': fingerprint(), 'found': found}, sort_keys=True))
    os.replace(scratch, path)


# ---------------------------------------------------------------------------
# The commands
# ---------------------------------------------------------------------------

def _say(line: str) -> None:
    print(line, file=sys.stderr, flush=True)


def _instrument_or_exit() -> None:
    wrong = selftest()
    if wrong:
        raise ReachError('the instrument does not measure what it says it measures:\n  ' + '\n  '.join(wrong))


def _measured(arguments, names: Sequence[str]) -> tuple:
    """(the reach of ``names``, what was measured) in ``arguments.jobs`` processes."""
    on_record = sequences_on_record()
    without = [name for name in names if name not in on_record]
    if without:
        raise ReachError(f'{len(without)} scenarios have no record in {RECORD.name} (the first: {without[0]}): a '
                         'scenario is held to its record while it is measured, and these have none to be held to')
    work = Path(arguments.work) if arguments.work else Path(tempfile.mkdtemp(prefix='mmr-execution-reach-'))
    _say(f'measuring {len(names)} scenarios ({sum(on_record[name] for name in names)} sequences) on '
         f'{arguments.events}, {arguments.jobs} processes at a time; what is measured is kept in {work}'
         + ('' if arguments.work else ' until the run is whole (one that fails keeps it; --work DIR keeps it anyway)'))
    parts: dict = {}
    for found in run_jobs('measure', jobs_of(names), ['--events', arguments.events], arguments.jobs, work, _say):
        parts.update(found)                         # (a scenario is in one job)
    if not arguments.work:
        shutil.rmtree(work, ignore_errors=True)     # (nobody asked for it to be kept, and nothing is left to do)
    return merged(parts, names), exploration(names, parts, arguments.events)


def _summary(found: Sequence[Analysis], reach: Mapping) -> str:
    width = max(len(analysis.function) for analysis in found)
    lines = [f'  {analysis.function:<{width}}  {sum(1 for branch in analysis.branches() if branch in reach):>3} / '
             f'{len(analysis.branches())}' for analysis in found]
    every = [branch for analysis in found for branch in analysis.branches()]
    return '\n'.join(lines + [f'  {"all of them":<{width}}  {sum(1 for branch in every if branch in reach):>3} / '
                              f'{len(every)}', f'  reach digest {reach_digest(reach)}'])


def command_check(arguments) -> int:
    _instrument_or_exit()
    model = harness()
    found, ledger = analyses(), read_ledger()
    wrong = faults(ledger, found)
    if wrong:
        print('the ledger is not a ledger of the source as it stands (nothing was measured):\n  ' + '\n  '.join(wrong))
        return 1
    complete = not arguments.only
    names = arguments.only or [scenario.name for scenario in model.catalogue.scenarios(TIER)]
    unknown = [name for name in names if name not in model.catalogue.SCENARIOS]
    if unknown:
        raise ReachError(f'no scenario is called {unknown}')
    reach, measured = _measured(arguments, names)
    fails = compare(ledger, reach, complete)
    # The ledger is of ONE exploration: its scenarios, its sequences, the digest over their digests, and the event
    # table it ran on. Measured on the OTHER table (the quick look: tier 1's table under tier 2's scenarios) it
    # is held to all of that but the table, and is told at the end which table it was.
    table = ledger['measured'].get('events')
    if complete and measured != {**ledger['measured'], 'events': arguments.events}:
        fails.append('THE EXPLORATION IS NOT THE ONE THE LEDGER SAYS IT WAS TAKEN ON\n'
                     f'      on record: {ledger["measured"]}\n      measured:  {measured}')
    if complete:
        _say(f'playing the {len(probes_of(ledger))} probes of the ledger')
        fails += hold_probes(ledger, arguments.events)
    print(_summary(found, reach))
    if fails:
        print(f'\n{len(fails)} differences between the exploration and its ledger:\n\n  ' + '\n\n  '.join(fails))
        return 1
    if not complete:
        print(f'{len(names)} scenarios take nothing the ledger does not have as reached (a partial measurement: what '
              'they do NOT take says nothing, and no probe was played)')
    elif arguments.events != table:
        print(f'tier {TIER} of the exploration ON THE {arguments.events.upper()} EVENT TABLE comes to the ledger, '
              f'branch for branch and count for count, and each of the ledger\'s {len(probes_of(ledger))} probes '
              f'takes its branch. The ledger is of the {table} table, and so is the gate: this was the quick look')
    else:
        print(f'tier {TIER} of the exploration is its ledger, and each of the ledger\'s {len(probes_of(ledger))} '
              'probes takes its branch')
    return 0


def command_probes(arguments) -> int:
    ledger = read_ledger()
    fails = hold_probes(ledger, arguments.events)
    if fails:
        print(f'{len(fails)} probes do not take their branch:\n\n  ' + '\n\n  '.join(fails))
        return 1
    print(f'each of the ledger\'s {len(probes_of(ledger))} probes takes its branch')
    return 0


def command_record(arguments) -> int:
    _instrument_or_exit()
    model = harness()
    found = analyses()
    names = [scenario.name for scenario in model.catalogue.scenarios(TIER)]
    reach, measured = _measured(arguments, names)
    earlier = read_ledger() if LEDGER.exists() else None
    ledger, notes = build(found, reach, measured, earlier)
    write_ledger(ledger)
    print(_summary(found, reach))
    for note in notes:
        print(f'note: {note}')
    wrong = faults(ledger, found) + hold_probes(ledger, arguments.events)
    if wrong:
        print(f'\nthe ledger was written to {LEDGER}, and is not whole yet ({len(wrong)}):\n  ' + '\n  '.join(wrong))
        return 1
    print(f'the ledger was written to {LEDGER}')
    return 0


def command_static(_arguments) -> int:
    _instrument_or_exit()
    wrong = faults(read_ledger(), analyses())
    if wrong:
        print(f'{len(wrong)} faults:\n  ' + '\n  '.join(wrong))
        return 1
    ledger = read_ledger()
    print(f'the ledger is of the source as it stands: {ledger["reached"]} of {ledger["branches"]} branches reached, '
          f'and a signed line for each of the other {ledger["branches"] - ledger["reached"]}')
    return 0


def command_report(arguments) -> int:
    print(report(read_ledger(), arguments.all))
    return 0


def command_selftest(_arguments) -> int:
    wrong = selftest()
    if wrong:
        print(f'{len(wrong)} faults of the instrument:\n  ' + '\n  '.join(wrong))
        return 1
    print(f'the instrument is what it says: {len(SPECIMEN_CASES)} cases over {len(SPECIMEN_DECISIONS)} functions')
    return 0


def command_sign(arguments) -> int:
    ledger = read_ledger()
    if bool(arguments.lines) == arguments.all:
        raise ReachError('sign LINES.json --by WHO puts lines on branches; sign --all --by WHO signs every line as it '
                         'stands, for whoever has read them all (`report`): one or the other')
    if arguments.all:
        lines = {name: {key: held[key] for key in ('why', 'probe', 'waits') if key in held}
                 for name, _function, _decision, _outcome, held in branches_of(ledger) if not held.get('scenarios')}
    else:
        try:
            lines = json.loads(Path(arguments.lines).read_text())
        except (OSError, ValueError) as error:
            raise ReachError(f'{arguments.lines} cannot be read as lines ({error})') from error
    wrong = sign(ledger, lines, arguments.by)
    if wrong:
        print(f'nothing was signed ({len(wrong)}):\n  ' + '\n  '.join(wrong))
        return 1
    ledger['about'] = ABOUT                         # (what a ledger says of itself is this script's to say)
    write_ledger(ledger)
    missing = [fault for fault in faults(ledger, analyses()) if 'NO LINE' in fault]
    print(f'signed; {len(missing)} branches that did not run have no line yet')
    return 0


def command_suggest(arguments) -> int:
    """Of every branch the ledger has as not reached: what the model can already do that takes
    it. First a caller action of the catalogue, alone in a world of its own (every cell of
    the single-step product is tried: every action, in every world, from every start); failing
    that, a cell of the chokepoint table; failing that, with ``--deep``, ONE SYMBOL MORE after
    a sequence the ledger holds (every caller symbol that applies after the first sequence of
    each branch that ran, and after every beginning of every sequence a line carries); or
    that none does. Each is a probe as it stands: it was played alone, and took the branch.
    Written to ``--out``: {branch: probe, or null}.

    What it tries is what the CATALOGUE can spell. A line that is untrue because of a request
    no symbol makes (a price that is IBKR's unset sentinel, a conId that is no number) is
    found by making that request, and by nothing here."""
    _instrument_or_exit()
    model = harness()
    catalogue = model.catalogue
    ledger = read_ledger()
    wanted = [name for name, _function, _decision, _outcome, held in branches_of(ledger) if not held.get('scenarios')]
    work = Path(arguments.work) if arguments.work else Path(tempfile.mkdtemp(prefix='mmr-execution-reach-'))
    # In the order a person would want them: where nothing is wrong first, then the worlds as they are declared;
    # then the table, beside a database that is current first; then one symbol more.
    worlds = list(catalogue.WORLDS)
    halves = [f'{database}/{token}' for database in ('current', 'restored') for token in catalogue.TOKENS]
    parts = (run_jobs('product', [[world] for world in worlds], [], arguments.jobs, work, _say)
             + run_jobs('table', [[half] for half in halves], [], arguments.jobs, work, _say))
    if arguments.deep:
        held = sequences_held(catalogue, ledger)
        _say(f'one symbol more after each of the {len(held)} sequences the ledger holds')
        parts += run_jobs('deeper', [[json.dumps(prefix, sort_keys=True)] for prefix in held], [], arguments.jobs,
                          work, _say)

    def rank(probe: Mapping) -> tuple:
        """One caller action alone before a cell of the table, and that before a longer sequence: the shortest first."""
        if 'cell' in probe:
            return 1, 0
        size = len(probe['then']) + len(probe.get('given', ()))
        return (0, 0) if size == 1 else (2, size)
    candidates = {name: sorted((each for part in parts for each in part.get(name, [])), key=rank) for name in wanted}
    _say(f'{sum(1 for each in candidates.values() if each)} of {len(wanted)} branches are taken by something that '
         'was tried')
    # Each candidate ran after others in its world. A probe is alone in a world of its own, so each is tried
    # so: the first candidate of every branch, then, for the branches it did not take alone, the next.
    alone: dict = {}                                # a candidate that was played alone -> the branches it took
    suggested: dict = {}
    while len(suggested) < len(wanted):
        batch: dict = {}
        for name in wanted:
            if name in suggested:
                continue
            while candidates[name] and name not in alone.get(json.dumps(candidates[name][0], sort_keys=True), [name]):
                candidates[name].pop(0)             # played alone, and it does not take this branch
            if not candidates[name]:
                suggested[name] = None
            elif json.dumps(candidates[name][0], sort_keys=True) in alone:
                suggested[name] = candidates[name][0]
            else:
                batch[json.dumps(candidates[name][0], sort_keys=True)] = candidates[name][0]
        if batch:
            _say(f'playing {len(batch)} of them alone')
            alone.update(zip(batch, play_probes(list(batch.values()))))
    suggested = {name: suggested[name] for name in wanted}
    Path(arguments.out).write_text(json.dumps(suggested, indent=1) + '\n')
    kinds = [rank(each)[0] if each else None for each in suggested.values()]
    print(f'of the {len(wanted)} branches that no sequence of tier {TIER} takes: {kinds.count(0)} are taken by a '
          f'caller action of the catalogue alone, {kinds.count(1)} more by a cell of the chokepoint table, '
          + (f'{kinds.count(2)} more by one symbol after a sequence the ledger holds, ' if arguments.deep else '')
          + f'and {kinds.count(None)} by none of them: {arguments.out}')
    return 0


def command_measure(arguments) -> int:
    write_part(Path(arguments.out), measure(arguments.names, arguments.events, _say))
    return 0


def command_product(arguments) -> int:
    write_part(Path(arguments.out), product(arguments.names, _say))
    return 0


def command_table(arguments) -> int:
    write_part(Path(arguments.out), table(arguments.names, _say))
    return 0


def command_deeper(arguments) -> int:
    write_part(Path(arguments.out), deeper([json.loads(name) for name in arguments.names], _say))
    return 0


def main(argv: Sequence[str]) -> int:
    parser = argparse.ArgumentParser(description='The reach ledger of the execution model (see the head of this file).')
    commands = parser.add_subparsers(dest='command', required=True)
    for name, function in (('check', command_check), ('record', command_record), ('suggest', command_suggest)):
        each = commands.add_parser(name)
        each.add_argument('--jobs', type=int, default=MOST_JOBS)
        each.add_argument('--work', default='')
        each.add_argument('--events', default='duckdb', choices=('duckdb', 'memory'))
        each.set_defaults(run=function)
        if name == 'check':
            each.add_argument('--only', nargs='+', default=[])
        if name == 'suggest':
            each.add_argument('--out', required=True)
            each.add_argument('--deep', action='store_true')
    for name, function in (('static', command_static), ('selftest', command_selftest)):
        commands.add_parser(name).set_defaults(run=function)
    each = commands.add_parser('probes')
    each.add_argument('--events', default='memory', choices=('duckdb', 'memory'))
    each.set_defaults(run=command_probes)
    each = commands.add_parser('report')
    each.add_argument('--all', action='store_true')
    each.set_defaults(run=command_report)
    each = commands.add_parser('sign')
    each.add_argument('lines', nargs='?', default='')
    each.add_argument('--all', action='store_true')
    each.add_argument('--by', required=True)
    each.set_defaults(run=command_sign)
    for name, function in (('_measure', command_measure), ('_product', command_product), ('_table', command_table),
                           ('_deeper', command_deeper)):
        each = commands.add_parser(name)
        each.add_argument('--out', required=True)
        each.add_argument('--events', default='duckdb', choices=('duckdb', 'memory'))
        each.add_argument('names', nargs='+')
        each.set_defaults(run=function)
    arguments = parser.parse_args(argv)
    try:
        return arguments.run(arguments)
    except ReachError as error:
        print(f'execution_reach: {error}', file=sys.stderr)
        return 2
    except Exception:               # noqa: BLE001 - whatever it was, it is no verdict: it is shown whole
        traceback.print_exc()
        return 2


if __name__ == '__main__':
    # Run as a script: this directory is first on the path, and the model's packages are not on it.
    # (``scripts`` holds files named like nothing the model imports; all the same it comes off.)
    sys.path[:] = [entry for entry in sys.path if Path(entry or '.').resolve() != Path(__file__).resolve().parent]
    sys.path[:0] = [str(REPOSITORY / 'tests'), str(REPOSITORY)]
    import container_runtime_guard          # no process of this starts a container runtime, whatever is run
    container_runtime_guard.install()
    status = main(sys.argv[1:])
    if container_runtime_guard.recorded_calls():
        print('execution_reach: a container runtime was reached:\n'
              + container_runtime_guard.failure_report(container_runtime_guard.recorded_calls()), file=sys.stderr)
        status = 3
    sys.exit(status)
