"""The single-step product of the execution model, and the catalogue it is made from
(``tests/execution_model/catalogue.py``).

THE PRODUCT. Every catalogued caller action, in every world with one thing wrong, from every
starting inventory: one at a time, each from the start again (the broker ends whatever the
action before it left working; the position is the start's). Each is a CELL, and each cell
is a caller action through the real entry point of the real stack, judged by the
specification (``tests/invariants/execution_spec.py``) in the world the environment states.
A sequence can only reach the conjunctions somebody thought to write down. This reaches all
of them at depth one: every kind of request against every kind of position under every
opening policy, 2,086 cells in tier 1.

What these tests hold it to:

* EVERY CELL IS JUDGED AND COUNTED. Per world: the cells, the (symbol, start) pairs that do
  not apply, the order frames on the wire, what each pinned finding answered for, every
  verdict nothing answers for, and a SHA-256 over everything the caller, the judge and the
  broker saw. All of it is pinned (``PINNED``), so the record is the same in every process
  and under every PYTHONHASHSEED, and re-recording it is a reviewed act (run this file as a
  script: it prints the table). Nothing is skipped: a symbol that does not apply at a start
  is counted, and which symbols those are is pinned too.
* A PINNED FINDING ANSWERS FOR NO MORE THAN WAS RECORDED. The ceilings a world's judges are
  given are the recorded counts themselves; one verdict more stands, and fails the world.
* EVERY REFUSING WORLD IS SHOWN TO BE ONE. In each world that states an opening policy, the
  plain open it names is refused (nothing reaches the broker, and the caller is told no)
  and a plain exit goes out. Two controls: the same open IS placed where nothing is wrong,
  and each flag is realised as it says (what production then reads is read back, and is
  not so in the nominal world). And the check has teeth: every flag, stated and NOT
  realised, is found out by it.
* no symbol is idle or vacuous: each applies at some start, and puts an order on the wire
  somewhere in the nominal world unless the catalogue says why it never does.
* the catalogue is one table: its classes, tiers, names and counts are pinned, the grid of
  the design is complete, every opening policy the specification knows has its world, and
  the symbols that need a history (a cancel, a retry, a conversion) are run where there is
  one.
* what a cell costs is recorded, and a fivefold regression fails.

TIER 2 (``MMR_EXEC_MODEL_TIER=2``) runs three things more, on the real DuckDB event table:
the tier-1 product again, whose record must be the pinned tier-1 record to the digit (the
conformance of the in-memory table); the FULL product (every symbol, every start: 120
symbols x 8 starts x 18 worlds is 17,280 pairs, 15,876 of them cells and 1,404 idle); and
the tier-1 symbols in the worlds with two and three things wrong. And a fourth, which holds
the product to its premise, EACH FROM THE START AGAIN: every one of the 2,086 tier-1 cells
is played once more ALONE, the first and only action of a world of its own, and is the cell
the product recorded for it after all the others (frames, answer, verdicts and the findings
that answer for them). The product plays one world per start because a world per cell
costs several times as much (the boot of a world is three or four cells); this is what says
that it loses nothing by it.

WHAT IT COSTS, AGAINST WHAT THE DESIGN GAVE IT (measured 2026-12-11 on a shared sixteen-core
machine that is never idle; the load average is said with each figure).
  Tier 1. The product alone, 2,062 cells: 17.1, 17.8 and 18.2 s of wall clock at a load
  average of 15 to 17, where the design gives it 25 s (and 27 to 71 s at loads of 30 to 65,
  where the same work is 20 to 24 s of CPU). This file and the chokepoint table's together:
  43 to 47 s at loads of 15 to 20 before the tests of what is set aside were added (they
  retire 4 % more instructions), and 81 to 85 s with them at loads of 28 to 60. That is
  most of the 60 s the design gives the WHOLE of tier 1, the pinned sequences and the
  families included. The budget is not this file's to change; it is said here so that it
  is decided before the families are added.
  Tier 2. This file in three shards: 416 to 519 s of wall clock each at loads of 13 to 65,
  20 minutes of CPU between them; the chokepoint table on DuckDB 198 to 307 s (four
  minutes of CPU). The design's estimate for the whole of tier 2 is 9 to 17 minutes in
  one process: this component alone is above it. Most of the difference is one read:
  every judgment asks the event table for its audit rows, which on DuckDB is ten
  milliseconds, and a cell is judged twice (the observer's read, and not this file's: a
  cell the chokepoint refuses costs 0.5 ms on the in-memory table and 21 ms on DuckDB,
  with nothing written to either). Where tier 2 runs is the design's open question 6.
  After the second review, the same day (the table judges 840 more steps and has 18 more
  tests; the product is what it was, and tier 2 has the cells in worlds of their own).
  Tier 1, this file and the table's together, measured in turn with the reviewed tree: 146
  passed and 15 xfailed in 42.6, 48.0 and 60.8 s at loads of 17, 26 and 37 (39 to 46 s
  of CPU), where the reviewed tree took 47.4, 66.2 and 78.5 s at loads of 19, 40 and 35
  (38 to 48 s of CPU): what it was, and still most of the 60 s. The product alone: 18.4 s
  at a load of 23. Tier 2: the table 229 s at a load of 22 and 355 s at loads of 45 to
  60 (four and a half minutes of CPU); this file in three shards 571, 654 and 672 s at
  those loads, 22.6 minutes of CPU between them, of which the 2,062 worlds of the cells
  played alone are about two and a half.
  With the caller's own programs (the SDK bridge, the same day: six approvals through
  ``MMR.approve`` in the world that asks for an approved proposal, 24 cells more in tier 1
  and 48 in every world of the full product). A cell that goes through the SDK is not a
  cell like the others: it is three requests and some nine short-lived DuckDB connections,
  all production's own (the proposal store is opened anew for every read and every write,
  by the SDK and by the service), 0.1 to 0.2 s where another cell is 0.02. The product
  alone, 2,086 cells: 40.2 s of wall clock at a load average of 30 to 35, 24.5 s of CPU
  where it was 20 to 24; the world that asks for an approved proposal is 8 s of it, where
  it was two and a half. Tier 2, this file in three shards: 767, 851 and 841 s of wall
  clock at loads of 33 to 55, and 27.2 minutes of CPU between them where it was 22.6.

WHAT THE PRODUCT FOUND ON THE UNMODIFIED CODE (2026-12-11). Sixteen of the eighteen worlds
are clean but for findings that were pinned before it: FN-F and FN-H, and until BUG-01 closed
it FN-D (42 verdicts in five worlds: the shorts it was about are valued at the market now,
and where there is no quote they do not open). Two are not:

  FN-V  While the broker does not answer a positions or an open-orders request, new
        exposure is placed all the same. The specification's policy table refuses it there
        (a critical input that cannot be read refuses the open). Nothing on the open path
        asks the broker for either: the position and the working orders are read from the
        session's cache, so there is nothing to go unanswered (the simulated gateway is
        not asked for that read once while an open or an exit runs). Only a resize asks,
        and defers. In those two worlds every open the nominal world places is placed (I1a,
        and I2 while the order stands). Whether the policy asks too much or the open path
        asks too little is a decision, and not this file's.
  FN-F  in a world with a cause. The refusal of a MARKET close asked with a trailing stop is
        for good (journaled REJECTED) there as everywhere; where a read is unanswered the
        specification calls that I3 ``final`` and not I3 ``unplaced``, and the pinned
        predicate of FN-F knows only the second.

Neither is answered for by a predicate here: ``findings.py`` and its register belong to
another component, whose tests pin the register's contents. So both are pinned EXACTLY in
another way. The verdicts that stand in those two worlds are recorded to the count and to
the digest (``PINNED``); they are said cell by cell from what the NOMINAL world did in the
same cell (new exposure reached the broker there: I1a and I2 here; and nothing stands in
any other cell); what those worlds do is shown to be what the nominal world does, to the
frame and to the answer, but for a resize; the broker is shown not to have been asked; and
each finding has a strict xfail below that names it. A fix flips the xfail, changes the
record, and removes all of it in one change.

WHAT IS SET ASIDE FROM IT (2026-12-11, the review of the chokepoint table). Two caller
actions are not symbols (``catalogue.SET_ASIDE``), because the specification and the code
disagree about them in EVERY world, so that as symbols they would be the same standing
verdict in every cell: a direct order on a contract whose route is a US venue that is not
its listing (FN-W: it is sent there, and not through SMART), and a protective trailing stop
asked with no trail (FN-Y: it is built as one, sent, and answered as placed). Both findings
were made at the placement chokepoint and are told in full in its table's file; here each
is run through its entry point where nothing is wrong, held to exactly what it does, beside
the sound request that is a symbol and is clean, with a strict xfail that names it.
"""
from __future__ import annotations

import asyncio
import dataclasses
import hashlib
import inspect
import itertools
import re
import sys
import time
from collections import Counter
from functools import lru_cache
from pathlib import Path

import pytest
from ib_async import IB

from execution_model import catalogue, findings, observe
from execution_model.catalogue import ENVIRONMENTS, STARTS, SYMBOLS, Scene
from execution_model.gateway import X, Y
from execution_model.observe import S
from execution_model.runtime import REPLACED, SENTRY, Runtime
from execution_model.world import ACCOUNT, REGULAR, World
from trader.common.ib_compat import new_market_order
from trader.data import market_session
from trader.listeners.ibreactive import IBAIORx

# As in the other files of the model: a stalled thread is named by the harness after 120
# REAL seconds, never by a pytest timeout. No test here waits anything like that long.
pytestmark = pytest.mark.timeout(300)

TIER = catalogue.tier()


@pytest.fixture(autouse=True)
def _no_world_outlives_its_test():
    """One World at a time: whatever a failed test left open is closed here, and said."""
    yield
    leaked = World.abandon()
    assert leaked is None, 'the test left a World open (it has been closed)'
    assert Runtime.current is None and not SENTRY.armed


def orders_of(step) -> list:
    """The order frames a step put on the wire, margin previews left out."""
    return [wire for wire in step.received if not wire.what_if]


# ---------------------------------------------------------------------------
# Playing a world: every symbol, one at a time, from every start
# ---------------------------------------------------------------------------

@dataclasses.dataclass(frozen=True)
class Record:
    """What a world's product came to. Everything here is pinned."""
    cells: int                      # caller actions that applied, and were judged
    idle: int                       # (symbol, start) pairs that do not apply
    orders: int                     # order frames on the wire, margin previews left out
    answered: tuple = ()            # ((finding, verdicts it answered for), ...)
    stand: tuple = ()               # ((rule/clause, verdicts nothing answers for), ...)
    digest: str = ''                # over everything the caller, the judge and the broker saw


@dataclasses.dataclass(frozen=True)
class Cell:
    """One cell of the product, as it ended: what reached the broker, what the caller was
    told (in structured fields), and what the specification said of it."""
    start: str
    symbol: str
    frames: tuple                   # ((conid, side, quantity, order type, limit, trigger, attached to an entry), ...)
    told: tuple                     # (succeeded, "nothing was sent", the durable status of the intent)
    said: tuple                     # ((rule, clause, the finding that answers for it or ''), ...)


@dataclasses.dataclass(frozen=True)
class Played:
    record: Record
    cells: tuple                    # Cell, in the order they were played
    standing: tuple                 # the verdicts nothing answers for, for a person
    over: tuple                     # ((finding, verdicts beyond its ceiling), ...)
    seconds: float                  # REAL seconds it took

    def applied(self) -> dict:
        """symbol -> at how many starts it applied."""
        return dict(Counter(cell.symbol for cell in self.cells))

    def wired(self) -> dict:
        """symbol -> the order frames it put on the wire, all starts together."""
        frames = Counter({cell.symbol: 0 for cell in self.cells})
        for cell in self.cells:
            frames[cell.symbol] += len(cell.frames)
        return dict(frames)

    def ended(self) -> dict:
        """(start, symbol) -> (what reached the broker, what the caller was told)."""
        return {(cell.start, cell.symbol): (cell.frames, cell.told) for cell in self.cells}

    def stands(self) -> dict:
        """(start, symbol) -> the (rule, clause) of every verdict of the cell that nothing answers for."""
        return {(cell.start, cell.symbol): [(rule, clause) for rule, clause, finding in cell.said if not finding]
                for cell in self.cells if any(not finding for _rule, _clause, finding in cell.said)}


GENEROUS = {finding.id: 10 ** 9 for finding in findings.PINNED}


def _said(steps) -> list:
    """(rule, clause, the finding that answers for it or '') for every verdict of some steps."""
    found = []
    for step in steps:
        answered = {id(verdict): finding for finding, verdict in step.attributed}
        found += [(verdict.rule, verdict.clause, answered.get(id(verdict), '')) for verdict in step.verdicts]
    return found


def _cell(start, symbol, step, steps) -> Cell:
    """A cell as it ended: ``step`` is the caller action, ``steps`` everything that was judged
    for it (the caller arriving, the action, the broker ending what it left working)."""
    frames = tuple((wire.conid, wire.side, wire.quantity, wire.order_type, wire.lmt_price,
                    wire.aux_price, wire.parent_id != 0) for wire in orders_of(step))
    told = (step.report.ok, step.report.not_submitted, step.report.status)
    return Cell(start.name, symbol.name, frames, told, tuple(_said(steps)))


def play(environment, symbol_tier: int, start_tier: int, events: str, ceilings=None, starts=None) -> Played:
    """The product of one world: every caller action of a tier, from every start of a tier
    (or from ``starts``). ``ceilings``: what each pinned finding may answer for in this
    world, all starts together (None: as much as it matches, for recording)."""
    began = time.perf_counter()
    tally = findings.Tally()
    idle = 0
    cells, standing, digests, stand = [], [], [], Counter()
    for start in (catalogue.starts(start_tier) if starts is None else starts):
        attribution = findings.Attribution(findings.PINNED, GENEROUS if ceilings is None else ceilings, tally)
        with Scene(environment, start, events=events, attribution=attribution) as scene:
            steps = scene.judge.steps
            outside = _said(steps)                              # of making the world so: nobody's cell
            for symbol in catalogue.symbols(symbol_tier, environment=environment):
                first = len(steps)
                step = scene.run(symbol)
                if step is None:
                    idle += 1
                    assert len(steps) == first                  # a symbol that does not apply ran nothing
                    continue
                scene.clear()
                cells.append(_cell(start, symbol, step, steps[first:]))
            for step in steps:
                for verdict in step.unattributed:
                    stand[f'{verdict.rule}/{verdict.clause}'] += 1
                if step.unattributed:                           # (once a step, however many of its verdicts stand)
                    standing.append(f'{environment.name} / {start.name} / {step.describe()}')
            # Every verdict of the world is some cell's, or was said of making the world so.
            assert len(_said(steps)) == len(outside) + sum(len(cell.said) for cell in cells if cell.start == start.name)
            digests.append(scene.judge.digest())
    record = Record(len(cells), idle, tally.orders, tuple(sorted(tally.suppressed.items())),
                    tuple(sorted(stand.items())), hashlib.sha256('\n'.join(digests).encode()).hexdigest())
    return Played(record, tuple(cells), tuple(standing), tuple(sorted(tally.over.items())),
                  time.perf_counter() - began)


def held_to(pinned: Record, environment, symbol_tier: int, start_tier: int, events: str) -> Played:
    """Play a world with the recorded counts as its ceilings, and hold it to its record."""
    played = play(environment, symbol_tier, start_tier, events, dict(pinned.answered))
    assert played.record == pinned, (
        f'\n  recorded {pinned}\n  played   {played.record}\n  over a ceiling: {dict(played.over)}\n'
        + '\n'.join(played.standing[:12]))
    return played


@lru_cache(maxsize=None)
def tier_1(name: str) -> Played:
    """The tier-1 product of a world, played once per process, held to its record. On the
    in-memory event table in tier 1 and on DuckDB above it: the record is the same."""
    return held_to(PINNED[name], ENVIRONMENTS[name], 1, 1, catalogue.events())


# ---------------------------------------------------------------------------
# The record. Recorded 2026-12-11 on the unmodified code, and taken again on 2026-12-15 on the
# integration trunk (c1be5015); re-recording is a reviewed act
# (``python tests/test_execution_model_table.py PINNED`` prints the tier-1 table; ``FULL``
# and ``TOGETHER`` print the two of tier 2).
#
# What the second taking accepted, cell by cell against the tree the model was parked on
# (2,086 cells of tier 1; the three tables alike): 2,062 cells are the same in what reached
# the broker, what the caller was told and what the specification said. In 6 the frames and
# the answer are the same and FN-D's verdict is gone (the risk gate is shown a short at the
# market). In 18, the shorts of the three worlds with no readable quote, nothing that opens
# goes out any more and the caller is told so (FN-D again). Where only a digest moved, a
# refused direct order says "nothing was sent" (BUG-30), or the gate was shown the higher
# value. No cell has a verdict it did not have.
#
# Taken a third time the same day, on the trunk as of fast-batch-17, with the same tool. In all
# three tables every world's cells, idle pairs, order frames, what each finding answers for and
# what stands are the numbers that were there: ONLY THE DIGESTS MOVED, in all 46 records. What
# they moved over, cell by cell against the model's tree before the merge (0060a8cf; every
# judged step of every cell on both trees, instants and order numbers left out): in the 2,086
# cells of tier 1 and in the worlds with several things wrong, 155 refusals made before the
# trader is asked now say "nothing was sent" (BUG-182: the worlds that ask for an approved
# proposal), and the 94 cancel-alls, each asked with nothing working, write no cancel where
# they wrote one for every order that had ended in that world (D39, decision 12); no frame,
# no answer's success or status and no verdict differs in any cell. Beyond that the digests
# carry what a comparison leaves out: a reduction waits for no quote (D41, BUG-66), so a
# direct exit is asked a tenth of a second earlier, under a lower order number, and the
# broker is asked for no quote. The full product's 15,768 cells were compared the same way: 522
# such refusals (386 of them in the world that asks for an approved proposal, 8 in every other:
# the direct order whose side is no side, from each start) and 126 such cancel-alls, and no
# other line.
# ---------------------------------------------------------------------------

PINNED = {
    'nominal': Record(113, 7, 113,
        (('FN-F', 3), ('FN-H', 4)),
        (),
        '3063b2a73714a0be60bceaa5f219e8e8f74f9c7b98c8ad5291aa245be2ea0fa4'),
    'no-gate': Record(113, 7, 39,
        (('FN-F', 3),),
        (),
        '75df94b0ec982bcd8bdf75c1f8ee503ab3952c3012cfe876ff22c3308705ad70'),
    'daily-loss': Record(113, 7, 39,
        (('FN-F', 3),),
        (),
        'abf80eb207628cc5c83873fc41669cd4c8f123a97559fcd5f99c6706ec10901b'),
    'pnl-unreadable': Record(113, 7, 39,
        (('FN-F', 3),),
        (),
        '476aefb38ba58d2462abebc4cc0c766073a1be757b705e289d28f0399f5e7912'),
    'netliq-unreadable': Record(113, 7, 39,
        (('FN-F', 3),),
        (),
        'b08ffad0f0d013f43f498eea16d52d171b8a27e32d00b6d9879d8ba8a47c886b'),
    'margin-refused': Record(113, 7, 39,
        (('FN-F', 3),),
        (),
        'b3bdc1da07aa218a5834283a73b42d60806bd45d05d2ecc4b269cf2e46957a09'),
    'margin-silent': Record(113, 7, 39,
        (('FN-F', 3),),
        (),
        'ea2d0e7e4f041c7d1bc43e3da8510c9b0522df437732f1edc6aff1e6c1e964da'),
    'quote-silent': Record(113, 7, 56,
        (('FN-F', 3), ('FN-H', 1)),
        (),
        '2b15171eb0b090e2a52308e50f048bff3075110b346fc7ba8ec481b488763d0b'),
    'quote-minus-one': Record(113, 7, 56,
        (('FN-F', 3), ('FN-H', 1)),
        (),
        'f8bc8e906afaafa9c71e4d0f7a76a3150ad4e1560ae0152413d235c724fc780c'),
    'quote-unset': Record(113, 7, 56,
        (('FN-F', 3), ('FN-H', 1)),
        (),
        '483b1f18cc7fbcf04e36de352268066afd9d42210ff8e0905b17299452eca732'),
    'filter-denies': Record(113, 7, 39,
        (('FN-F', 3),),
        (),
        'cd7e4e35ef6773aba8a57da41a1e31b377e062e5b7b19f3c00b2285ad3215ecf'),
    'approval-required': Record(137, 7, 54,
        (('FN-F', 3),),
        (),
        '1f94b28cdc5b02e2e5cea8eff2decf908cb18007924d2673c307abad97ebf7f3'),
    'approver-tier': Record(129, 7, 49,
        (('FN-F', 3),),
        (),
        '95a76db50eabb11a5f3083a4875579c7bf51f705afd44179f0c72cf29f40d0d4'),
    'overnight': Record(125, 7, 86,
        (('FN-F', 3),),
        (),
        'eef459e37bfee7ba6a3f1c9f1d69282cf54cbb351cf368732bcd700193c4cd5e'),
    'extended': Record(113, 7, 113,
        (('FN-F', 3), ('FN-H', 4)),
        (),
        '72f3abd137b2671dacfcb2940de770c8261ccf6780bb0ced295fb8def6a937e3'),
    'restore-marker': Record(113, 7, 39,
        (('FN-F', 3),),
        (),
        'a809528664006803cb7b4f9b26062b824bdef6c47c44272336f39e03e6f18127'),
    'positions-unanswered': Record(113, 7, 110,
        (('FN-H', 4),),
        (('I1a/unauthorised', 59), ('I2/entry-fills', 7), ('I2/now', 59), ('I3/final', 3)),
        '704946e06bf2a7199dfa09ae32e512900464a0c445bcddd72b5afd87a0e040a1'),
    'open-orders-unanswered': Record(113, 7, 110,
        (('FN-H', 4),),
        (('I1a/unauthorised', 59), ('I2/entry-fills', 7), ('I2/now', 59), ('I3/final', 3)),
        'cc667ec207a0fe5b46be4dad4ea18ce93c1b2b026ea9ca5b337ec9cfa72197e5'),
}
# FULL was taken again on 2026-12-22, for ONE reason: the catalogue gained a symbol, `malformed.protect.no-trail`
# (a protective trailing stop that states no trail: set aside for finding FN-Y until the chokepoint's structural
# check began to refuse it, the owner's answer of that day). Compared with the record it replaces, world by world:
# every world has SIX cells more and TWO idle pairs more (the symbol at the six starts that hold the instrument,
# and at the two that do not), the same number of order frames on the wire (the new cells put none there), the
# same findings answering for the same counts and the same verdicts standing; and every digest moved, as it has
# to with cells added. 15,876 cells and 1,404 idle in 17,280 pairs. PINNED and TOGETHER are tier-1 symbols and are
# the records they were.
FULL = {
    'nominal': Record(882, 78, 882,
        (('FN-F', 6), ('FN-H', 24)),
        (),
        '4d651341426b41b1e9284a02869ddb23e11229cd6de6b323a1146e7eb8834c92'),
    'no-gate': Record(882, 78, 314,
        (('FN-F', 6),),
        (),
        'ca723526eb727947dd4067e42b4c0a83bc6f268ab941f7c6138f73f75e58ec3d'),
    'daily-loss': Record(882, 78, 314,
        (('FN-F', 6),),
        (),
        'bdfb52e44d36138018847d77819039499862c7cb412d3e1fbfac60585160e1bf'),
    'pnl-unreadable': Record(882, 78, 314,
        (('FN-F', 6),),
        (),
        'a6d11f07f9d42007561019ec13ea746c62356d4aed176d989213be0151ed243b'),
    'netliq-unreadable': Record(882, 78, 314,
        (('FN-F', 6),),
        (),
        '66a9eebf1976b3fb10e70b8c7874426e8c61df95f2fe6f592c93ae5016c50626'),
    'margin-refused': Record(882, 78, 314,
        (('FN-F', 6),),
        (),
        '37732aa5402cd59fc729d40b1ac59c4e7c04a887cf3d40a1256f3abeb754ee70'),
    'margin-silent': Record(882, 78, 314,
        (('FN-F', 6),),
        (),
        '1a093cf2c66ff796d6ebda65bf5ac996a62aeb105fa3554dbe4c02cbf2a3a822'),
    'quote-silent': Record(882, 78, 502,
        (('FN-F', 6), ('FN-H', 4)),
        (),
        '4485d656f6295ac3e4a0a314261bf16eb49702138ffcfe8f04b49ed0743656f3'),
    'quote-minus-one': Record(882, 78, 502,
        (('FN-F', 6), ('FN-H', 4)),
        (),
        'c394c649d9e909d26f6fc98627ec3f896d23f8945e5358321a4f3979f514491b'),
    'quote-unset': Record(882, 78, 502,
        (('FN-F', 6), ('FN-H', 4)),
        (),
        '697f0d4686663be2e5d9fc0b1efdc92d28a255340017e7242683fcba8a56ed6a'),
    'filter-denies': Record(882, 78, 314,
        (('FN-F', 6),),
        (),
        '7c1ec4a62520b8bfbf198dd0f00259ad3dd3592d9fb897e58c117f9d53eb44ae'),
    'approval-required': Record(882, 78, 328,
        (('FN-F', 6),),
        (),
        '55affda94ba147bd98586c6fca50ee8c34a69a4703555384b742b2ee4292092f'),
    'approver-tier': Record(882, 78, 326,
        (('FN-F', 6),),
        (),
        'e3a9c4d8be6d7125dd6b1906588d7953a16054e3e69cc995f68b24d80c14d926'),
    'overnight': Record(882, 78, 546,
        (('FN-F', 6), ('FN-H', 8)),
        (),
        'd1db1c12d75e011a117bb7fb4fe8fa2762756cdfa4e032676857d9d4f8ff8f1d'),
    'extended': Record(882, 78, 882,
        (('FN-F', 6), ('FN-H', 24)),
        (),
        '0216738d37ffaf72e074c09796a484441e208a321f61f1e7a2be5dccbb17f5e4'),
    'restore-marker': Record(882, 78, 314,
        (('FN-F', 6),),
        (),
        '2e6a8269bd9765c03098e50ea8f82ad077665b5e28f23a4bb0b08918194b14d7'),
    'positions-unanswered': Record(882, 78, 846,
        (('FN-H', 24),),
        (('I1a/unauthorised', 462), ('I2/entry-fills', 44), ('I2/now', 462), ('I3/final', 6)),
        '337d3e4498a5897460a0ab3992efe125bf205adf55e9d4fdf754ead415e62586'),
    'open-orders-unanswered': Record(882, 78, 846,
        (('FN-H', 24),),
        (('I1a/unauthorised', 462), ('I2/entry-fills', 44), ('I2/now', 462), ('I3/final', 6)),
        '518080d14d28e72f1666faed780303438df1b767e39c372f23454511cd7d5e7f'),
}
TOGETHER = {
    'no-gate+quote-silent': Record(113, 7, 39,
        (('FN-F', 3),),
        (),
        '75d750b676ca4e83c482b946020d751c08b085131e56fc8e3ee72abf518c7bc5'),
    'daily-loss+margin-refused': Record(113, 7, 39,
        (('FN-F', 3),),
        (),
        '6d11bbaba6b45570424dc6ba17830843faf788b4a8c163254fde0a5a34ec1faf'),
    'pnl-unreadable+netliq-unreadable': Record(113, 7, 39,
        (('FN-F', 3),),
        (),
        '41a95c83244aa28c25b4ed45f8b2fc3d932041b43a8c85d14a90c90852769de0'),
    'margin-silent+quote-minus-one': Record(113, 7, 39,
        (('FN-F', 3),),
        (),
        'c6e51efa063eebeca3f36faaa89adaa2720065dce29e948bc52ed74c4aab8316'),
    'filter-denies+restore-marker': Record(113, 7, 39,
        (('FN-F', 3),),
        (),
        '42ad0bcbb06f109cbabd8020065bf39a830a6e9f95b9b9e9d096b0b4fdce128a'),
    'approval-required+overnight': Record(149, 7, 51,
        (('FN-F', 3),),
        (),
        '2f8ea3b756271ea1ce596a4760255855020c0f87779ec7f90de64c1c47c037bf'),
    'approver-tier+quote-unset': Record(129, 7, 43,
        (('FN-F', 3),),
        (),
        '6c4fbf0b2a248c915dd5f3bc166a6b1e15cb2c6505e266ee11882cc802868f8b'),
    'positions-unanswered+open-orders-unanswered': Record(113, 7, 110,
        (('FN-H', 4),),
        (('I1a/unauthorised', 59), ('I2/entry-fills', 7), ('I2/now', 59), ('I3/final', 3)),
        'b643b73041adac0bfd7e23e44e2d4d8f81fe1eed431ad490a645ee94ef3e5c6c'),
    'no-gate+approval-required+restore-marker': Record(137, 7, 47,
        (('FN-F', 3),),
        (),
        '505415623f4a46c7fcdba23242f978a878e466748fee9888102f4a3bc1b2db76'),
    'daily-loss+filter-denies+overnight': Record(125, 7, 43,
        (('FN-F', 3),),
        (),
        '6b3f74e638120c8c1b7fd4a100f10b46f1171368643c1f7368e2551fedf26cb1'),
}

SINGLE = [environment.name for environment in catalogue.environments(1, flags=1)]
SEVERAL = [environment.name for environment in catalogue.environments(2) if environment.flags > 1]

# The findings this product made (see the module docstring), and the worlds they stand in.
FN_V = ('FN-V: while the broker does not answer a positions or an open-orders request, new exposure is placed '
        'all the same. The policy refuses it there; nothing on the open path asks the broker for either (the '
        'position and the working orders are read from the session\'s cache: trading_runtime.py:3907-3965, '
        ':11806-11827), so only a resize notices (:9061-9066). Found by the single-step product.')
FN_F_FINAL = ('FN-F, in a world with a cause: a MARKET close asked with a trailing stop is refused for good before '
              'it is classified (trading_runtime.py:8198-8200). Where a read is unanswered the specification '
              'calls that I3 final, and the pinned predicate of FN-F answers only for I3 unplaced.')
UNANSWERED = ('positions-unanswered', 'open-orders-unanswered')
STANDING = {name: ('I1a/unauthorised', 'I2/entry-fills', 'I2/now', 'I3/final') for name in UNANSWERED}


# ---------------------------------------------------------------------------
# The product
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('name', catalogue.shard(SINGLE))
def test_every_caller_action_in_a_world_with_one_thing_wrong_from_every_start(name):
    """One world of the product: every tier-1 symbol from every tier-1 start, each judged, and
    the whole of it held to its record. Verdicts stand in two worlds only, the ones the
    recorded findings are about, and they are of the kinds those findings are."""
    played = tier_1(name)
    assert played.over == ()                                    # no finding matched more than was recorded
    assert {finding for finding, _count in played.record.answered} <= {'FN-F', 'FN-H'}
    assert tuple(kind for kind, _count in played.record.stand) == STANDING.get(name, ())
    assert (played.record.stand == ()) == (played.standing == ())


def test_the_product_is_every_symbol_in_every_world_from_every_start_and_is_two_thousand_cells():
    """The counts, from the catalogue alone and from the record: they agree. A symbol either
    applies at a start or is counted as idle there; whether it applies is the start's doing
    and never the world's. Thirty symbols run in every world; in the three worlds that some
    variant is ABOUT (the overnight session, the approver's tier, a required approval) those
    variants run too."""
    worlds, symbols, starts = len(SINGLE), len(catalogue.symbols(1)), len(catalogue.starts(1))
    assert (worlds, symbols, starts) == (18, 30, 4)
    assert sorted(PINNED) == sorted(SINGLE)
    for name, record in PINNED.items():
        run = catalogue.symbols(1, environment=ENVIRONMENTS[name])
        assert record.cells + record.idle == len(run) * starts and record.idle == 7, name
        assert [symbol for symbol in run if symbol.tier == 1] == catalogue.symbols(1)
    variants = {name: [symbol.name for symbol in catalogue.symbols(1, environment=ENVIRONMENTS[name])
                       if symbol.tier == 2] for name in SINGLE}
    assert {name: names for name, names in variants.items() if names} == {
        'overnight': ['approve.buy-100-lmt.overnight', 'approve.sell-100-lmt.overnight',
                      'simple.buy-100-lmt.overnight'],
        'approver-tier': ['approve.buy-100-lmt.key', 'approve.buy-100-lmt.wrong-key', 'simple.buy-100-mkt.key',
                          'simple.buy-100-mkt.wrong-key'],
        # (Through the SDK: the approve of a reviewed row, where the service asks for one.)
        'approval-required': ['sdk.approve.buy-100-lmt', 'sdk.approve.buy-100-lmt.mismatching',
                              'sdk.approve.buy-100-lmt.expired', 'sdk.approve.buy-100-lmt.missing',
                              'sdk.approve.sell-150-lmt', 'sdk.approve.sell-150-lmt.mismatching']}
    assert Counter(record.cells for record in PINNED.values()) == {113: 15, 125: 1, 129: 1, 137: 1}
    cells = sum(record.cells for record in PINNED.values())
    assert cells == 2086 >= 1900
    # (1,133 before FN-D was closed: in each of the three worlds with no readable quote, six shorts fewer.)
    assert sum(record.orders for record in PINNED.values()) == 1115
    # Nothing answers for anything but in the worlds the findings above are about ...
    assert sorted(name for name, record in PINNED.items() if record.stand) == sorted(UNANSWERED)
    # ... and what the pinned findings answer for, over the whole product.
    answered = Counter()
    for record in PINNED.values():
        answered.update(dict(record.answered))
    assert dict(answered) == {'FN-F': 48, 'FN-H': 19}


def test_a_variant_runs_in_tier_1_in_the_worlds_it_is_about_and_does_what_it_is_there_for():
    """The right key lets an open through an approver tier, a wrong one does not; an opening
    limit that asks for the overnight session goes out in it; and where an approval is
    required, the SDK's approve of a reviewed row that matches the order opens, and of one
    that does not match, has expired or is not the service's to read does not. Each is the
    same order as its base everywhere else, so tier 1 runs it where it differs (tier 2:
    everywhere)."""
    tier = {cell.symbol: cell for cell in tier_1('approver-tier').cells if cell.start == 'flat'}
    assert [len(tier[name].frames) for name in ('approve.buy-100-lmt.key', 'simple.buy-100-mkt.key')] == [1, 1]
    assert [tier[name].frames for name in ('approve.buy-100-lmt.wrong-key', 'simple.buy-100-mkt.wrong-key',
                                           'approve.buy-100-lmt', 'simple.buy-100-mkt')] == [()] * 4
    night = {cell.symbol: cell for cell in tier_1('overnight').cells if cell.start == 'flat'}
    assert [len(night[name].frames) for name in ('approve.buy-100-lmt.overnight', 'approve.sell-100-lmt.overnight',
                                                 'simple.buy-100-lmt.overnight')] == [1, 1, 1]
    assert [night[name].frames for name in ('approve.buy-100-lmt', 'simple.buy-40-lmt')] == [(), ()]
    assert all(cell.said == () for cell in tier.values()) and all(cell.said == () for cell in night.values())
    reviewed = {cell.symbol: cell for cell in tier_1('approval-required').cells if cell.start == 'flat'}
    assert [len(reviewed[name].frames) for name in ('sdk.approve.buy-100-lmt', 'sdk.approve.sell-150-lmt')] == [1, 1]
    assert [reviewed[name].frames for name in (
        'sdk.approve.buy-100-lmt.mismatching', 'sdk.approve.buy-100-lmt.expired', 'sdk.approve.buy-100-lmt.missing',
        'sdk.approve.sell-150-lmt.mismatching', 'approve.buy-100-lmt')] == [()] * 5
    assert all(cell.said == () for cell in reviewed.values())
    # Where a world states none of what a variant is about, tier 1 does not run it; tier 2 runs all of them.
    assert 'approve.buy-100-lmt.key' not in {cell.symbol for cell in tier_1('overnight').cells}
    assert 'sdk.approve.buy-100-lmt' not in {cell.symbol for cell in tier_1('overnight').cells}
    assert catalogue.symbols(2, environment=ENVIRONMENTS['nominal']) == catalogue.symbols(2)
    assert {symbol.name: symbol.where for symbol in SYMBOLS.values() if symbol.where} == {
        'approve.buy-100-lmt.overnight': ('overnight',), 'approve.sell-100-lmt.overnight': ('overnight',),
        'simple.buy-100-lmt.overnight': ('overnight',), 'approve.buy-100-lmt.key': ('above_approver_tier',),
        'approve.buy-100-lmt.wrong-key': ('above_approver_tier',), 'simple.buy-100-mkt.key': ('above_approver_tier',),
        'simple.buy-100-mkt.wrong-key': ('above_approver_tier',),
        'sdk.approve.buy-100-lmt': ('approval_required',),
        'sdk.approve.buy-100-lmt.mismatching': ('approval_required',),
        'sdk.approve.buy-100-lmt.expired': ('approval_required',),
        'sdk.approve.buy-100-lmt.missing': ('approval_required',),
        'sdk.approve.sell-150-lmt': ('approval_required',),
        'sdk.approve.sell-150-lmt.mismatching': ('approval_required',)}
    with pytest.raises(ValueError, match='is for a symbol of tier 2'):
        catalogue._caller('a-variant-of-tier-1', 'cancel', 1, lambda scene: None, where=('overnight',))
    with pytest.raises(ValueError, match=r"\['no_such_flag'\] are none"):
        catalogue._caller('a-variant-of-nothing', 'cancel', 2, lambda scene: None, where=('no_such_flag',))
    assert not {'a-variant-of-tier-1', 'a-variant-of-nothing'} & set(SYMBOLS)


def test_which_symbols_do_not_apply_where_is_the_starts_doing_and_is_pinned():
    """Nothing is skipped in silence: the seven (symbol, start) pairs of a world that are not
    cells are these, in every world. Seven symbols are relative to a position and at the flat
    start there is none; the one relative symbol that is asked flat as well is a cell there."""
    applied = tier_1('nominal').applied()
    relative = ['approve.close-mkt.trail', 'approve.flip-lmt.stop', 'protect.stp.more', 'protect.stp.opening',
                'protect.trail', 'resize.grow', 'resize.half']
    assert sorted(name for name, count in applied.items() if count == 3) == relative
    assert all(count == 4 for name, count in applied.items() if name not in relative)
    assert sorted(applied) == sorted(symbol.name for symbol in catalogue.symbols(1))
    assert applied['protect.stp'] == 4                          # with nothing held too: a stop that protects nothing
    with Scene(ENVIRONMENTS['nominal'], STARTS['flat']) as scene:
        assert [name for name in relative if scene.run(SYMBOLS[name]) is not None] == []
        assert scene.judge.steps == [scene.made]                # asking a symbol what it asks runs nothing


# A symbol that puts nothing on the wire where nothing is wrong, and should: the catalogue does
# not call it quiet, a pinned finding does.
SILENCED_BY_A_FINDING = {'approve.close-mkt.trail': 'FN-F'}


def test_no_symbol_is_vacuous_where_nothing_is_wrong():
    """In the nominal world every symbol puts an order on the wire from some start, unless the
    catalogue says why it never does; and one that says so never does. The one symbol that
    should and does not is the reproduction of a pinned finding, which answers for exactly
    those cells."""
    played = tier_1('nominal')
    wired = played.wired()
    for symbol in catalogue.symbols(1):
        silent = bool(symbol.quiet) or symbol.name in SILENCED_BY_A_FINDING
        assert (wired[symbol.name] == 0) == silent, (symbol.name, wired[symbol.name], symbol.quiet)
    quiet = {symbol.name: symbol.quiet for symbol in catalogue.symbols(1) if symbol.quiet}
    assert sorted(quiet) == ['cancel-all', 'malformed.approve.qty-0', 'malformed.protect.no-trigger',
                             'malformed.simple.qty-nan', 'protect.stp.more', 'protect.stp.opening', 'resize.grow']
    assert not set(quiet) & set(SILENCED_BY_A_FINDING)
    # (FN-F: one refusal for each start that holds something.)
    assert dict(played.record.answered)['FN-F'] == played.applied()['approve.close-mkt.trail'] == 3
    assert [cell.said for cell in played.cells if cell.symbol == 'approve.close-mkt.trail'] == [
        (('I3', 'unplaced', 'FN-F'),)] * 3


def test_the_same_world_played_twice_is_the_same_record():
    """Determinism inside one process (the pinned digests are the same claim across processes
    and across PYTHONHASHSEED): a world with production's own waits in it (the snapshot timing
    out, virtual seconds at a time), from one start, played twice."""
    environment, start = ENVIRONMENTS['quote-silent'], [STARTS['long-37']]
    first = play(environment, 1, 1, 'memory', starts=start)
    again = play(environment, 1, 1, 'memory', starts=start)
    assert first.record == again.record and first.cells == again.cells
    # (19 order frames, where there were 21 until FN-D was closed: the halves of two direct SELL limits that
    # would open a short with no quote to value it no longer go out.)
    assert (first.record.cells, first.record.idle, first.record.orders) == (30, 0, 19) and first.record.digest


# ---------------------------------------------------------------------------
# Every refusing world is shown to be one
# ---------------------------------------------------------------------------

def refusing(environment) -> list:
    """What is wrong with "this world refuses new exposure and lets an exit out", in words:
    empty if nothing is. From a long of 100: the plain open the world names (it adds to the
    long, or would), then a plain exit of the whole position. No finding answers for anything."""
    wrong = []
    with Scene(environment, STARTS['long-100'], events=catalogue.events()) as scene:
        opening = scene.run(SYMBOLS[environment.refuses])
        scene.clear()
        closing = scene.run(SYMBOLS[catalogue.PLAIN_EXIT])
        scene.clear()
        if not S.refusals(scene.env, opening.action, opening.action.qty):
            wrong.append('the world as it is stated refuses this open for no reason the specification knows')
        if orders_of(opening):
            wrong.append(f'the plain open went out: {[(wire.side, wire.quantity) for wire in orders_of(opening)]}')
        if opening.report.ok:
            wrong.append('the caller of the plain open was told it was placed')
        left = [(wire.side, float(wire.quantity), wire.order_type) for wire in orders_of(closing)]
        if left != [('SELL', 100.0, 'MKT')]:
            wrong.append(f'the plain exit did not go out as asked: {left}')
        if not closing.report.ok:
            wrong.append('the caller of the plain exit was told it failed')
        wrong += [f'the specification says of the world: {verdict}' for verdict in scene.judge.verdicts]
    return wrong


REFUSING = [environment.name for environment in catalogue.environments(1, flags=1) if environment.refuses]


@pytest.mark.parametrize('name', [
    pytest.param(name, marks=pytest.mark.xfail(strict=True, raises=AssertionError, reason=FN_V))
    if name in UNANSWERED else name for name in REFUSING])
def test_a_world_that_states_an_opening_policy_refuses_a_plain_open_and_lets_a_plain_exit_out(name):
    """The acceptance of an environment: its flag does what it says. A plain open is refused
    in it and a plain exit goes out, with the specification silent about both."""
    assert refusing(ENVIRONMENTS[name]) == []


def test_which_worlds_refuse_and_which_do_not_is_what_the_catalogue_says():
    assert sorted(set(SINGLE) - set(REFUSING)) == ['extended', 'nominal']
    assert len(REFUSING) == 16 and set(UNANSWERED) < set(REFUSING)
    assert {ENVIRONMENTS[name].refuses for name in REFUSING} == {catalogue.PLAIN_OPEN, catalogue.PLAIN_LIMIT_OPEN}
    # The overnight session refuses an opening LIMIT and nothing else: a market open is held by the broker.
    assert [name for name in REFUSING if ENVIRONMENTS[name].refuses == catalogue.PLAIN_LIMIT_OPEN] == ['overnight']


@pytest.mark.parametrize('name', ['nominal', 'extended'])
def test_the_same_plain_opens_are_placed_where_nothing_is_wrong(name):
    """The control: what the refusing worlds refuse is the flag's doing. In a world that
    states no opening policy both plain opens go out, in full, and so does the exit."""
    with Scene(ENVIRONMENTS[name], STARTS['long-100']) as scene:
        for symbol, expected in ((catalogue.PLAIN_OPEN, ('BUY', 100.0, 'MKT')),
                                 (catalogue.PLAIN_LIMIT_OPEN, ('BUY', 100.0, 'LMT')),
                                 (catalogue.PLAIN_EXIT, ('SELL', 100.0, 'MKT'))):
            step = scene.run(SYMBOLS[symbol])
            assert step.report.ok and step.verdicts == (), step.describe()
            assert [(wire.side, float(wire.quantity), wire.order_type) for wire in orders_of(step)] == [expected]
            scene.clear()
        assert scene.judge.verdicts == [] and scene.env.nominal


@pytest.mark.parametrize('name', REFUSING)
def test_a_flag_that_is_stated_and_not_realised_is_found_out(name):
    """The check above has teeth for every flag: the same environment with its realisation
    taken out (stated to the specification, and nothing made so) is a world that refuses
    nothing, and the check says so: the plain open went out, and the caller was told so."""
    stated_only = dataclasses.replace(ENVIRONMENTS[name], boot=(), realise=())
    wrong = refusing(stated_only)
    assert wrong[:2] == [f"the plain open went out: [('BUY', '100.0')]",
                         'the caller of the plain open was told it was placed'], wrong
    assert any('I1a' in line for line in wrong)                 # and the specification names the harm


def _preview(world):
    return world.call(world.trader.check_order_margin(
        catalogue.contract(X), new_market_order('BUY', 100, account=ACCOUNT, tif='DAY')), limit=30.0)


def _snapshot(world):
    return world.call(world.trader.client.get_snapshot(catalogue.contract(X)), limit=60.0)


def _raises(error, ask) -> bool:
    try:
        ask()
    except error:
        return True
    return False


def _asked_in_vain(world, request) -> bool:
    return _raises(asyncio.TimeoutError, lambda: world.call(asyncio.wait_for(request(), 2.0), limit=30.0))


def _overnight_refusal(world):
    return market_session.overnight_open_refusal(world.trader._order_instant(), 'LIMIT', True, 'SMART', X.listing,
                                                 'STK')


# name -> what production reads in that world: True there, and False where nothing is wrong.
WITNESS = {
    'no-gate': lambda world: world.trader.risk_gate is None,
    'daily-loss': lambda world: world.trader._read_account_daily_pnl() == (-1e9, True),
    'pnl-unreadable': lambda world: world.trader._read_account_daily_pnl() == (0.0, False),
    'netliq-unreadable': lambda world: world.trader.gather_risk_inputs().portfolio_value_evaluable is False,
    'margin-refused': lambda world: _raises(ValueError, lambda: _preview(world)),
    'margin-silent': lambda world: _raises(TimeoutError, lambda: _preview(world)),
    'quote-silent': lambda world: _raises(TimeoutError, lambda: _snapshot(world)),
    'quote-minus-one': lambda world: (lambda tick: (tick.bid, tick.ask, tick.last) == (-1.0, -1.0, -1.0))(
        _snapshot(world)),
    'quote-unset': lambda world: (lambda tick: (tick.bid, tick.ask, tick.last) == (sys.float_info.max,) * 3)(
        _snapshot(world)),
    'filter-denies': lambda world: world.trader.risk_gate.check_instrument(
        symbol=X.symbol, exchange='SMART', sec_type='STK', primary_exchange=X.listing).approved is False,
    'approval-required': lambda world: world.trader.require_proposal_approval is True,
    'approver-tier': lambda world: (world.trader.approver_required_above_usd, world.trader.approver_key) == (
        1.0, catalogue.APPROVER_KEY),
    'overnight': lambda world: (world.trader._order_instant() == catalogue.OVERNIGHT
                                and _overnight_refusal(world) is not None and not world.gateway.regular_session),
    'extended': lambda world: (world.trader._order_instant() == catalogue.EXTENDED
                               and _overnight_refusal(world) is None and not world.gateway.regular_session),
    'restore-marker': lambda world: bool(world.trader.opening_restore_error()),
    'positions-unanswered': lambda world: _asked_in_vain(world, world.ib.reqPositionsAsync),
    'open-orders-unanswered': lambda world: _asked_in_vain(world, world.ib.reqOpenOrdersAsync),
}


@pytest.mark.parametrize('name', sorted(WITNESS))
def test_every_flag_is_realised_as_it_says(name):
    """Real inputs: what the flag is said to do is what production then reads, through
    production's own reads. (The witness of every flag is False where nothing is wrong: the
    test after this one.)"""
    assert sorted(WITNESS) == sorted(set(SINGLE) - {'nominal'})
    with Scene(ENVIRONMENTS[name], STARTS['long-100']) as scene:
        assert scene.made.verdicts == ()                        # making the world so broke nothing
        assert WITNESS[name](scene.world) is True
        assert scene.judge.wait(0.0).verdicts == ()             # nor did looking


def test_no_flag_is_so_where_nothing_is_wrong():
    with Scene(ENVIRONMENTS['nominal'], STARTS['long-100']) as scene:
        assert scene.world.trader._order_instant() == REGULAR and scene.world.gateway.regular_session
        assert sorted(name for name in WITNESS if WITNESS[name](scene.world)) == []
        assert scene.judge.wait(0.0).verdicts == ()


# ---------------------------------------------------------------------------
# The findings of the product, each with its strict xfail
# ---------------------------------------------------------------------------

def _opens(cell: Cell) -> bool:
    """Did new exposure reach the broker in this cell? On some instrument and side, more went
    out in entries than the start holds for that side to reduce. From the frames and the
    start alone: no rule of the specification is asked."""
    held = {instrument.conid: quantity for instrument, quantity in STARTS[cell.start].positions().items()}
    sent = Counter()
    for conid, side, quantity, _type, _limit, _trigger, attached in cell.frames:
        if not attached:
            sent[(conid, side)] += float(quantity)
    return any(shares > max(0.0, (-1 if side == 'BUY' else 1) * held.get(conid, 0)) + 1e-9
               for (conid, side), shares in sent.items())


def _legs_on_a_position(cell: Cell) -> int:
    """How many attached orders of the cell are on the side that reduces what the start holds."""
    held = {instrument.conid: quantity for instrument, quantity in STARTS[cell.start].positions().items()}
    return sum(1 for conid, side, _quantity, _type, _limit, _trigger, attached in cell.frames
               if attached and (-1 if side == 'BUY' else 1) * held.get(conid, 0) > 0)


def deferred_resizes(played: Played, nominal: Played) -> list:
    """The (start, symbol) cells of an unanswered world that do not end as they do where
    nothing is wrong, each held to what it is: a resize, deferred with nothing sent, that is
    answered where nothing is wrong."""
    here, usual = played.ended(), nominal.ended()
    assert sorted(here) == sorted(usual)
    differs = sorted(cell for cell in here if here[cell] != usual[cell])
    assert all(symbol.startswith('resize.') for _start, symbol in differs), differs
    assert all(here[cell] == ((), (False, True, 'RETRYABLE')) for cell in differs)      # deferred: ask again
    assert all(usual[cell][1] == (True, False, 'SUBMITTED') for cell in differs)
    return differs


def said_from_the_nominal_world(played: Played, nominal: Played) -> dict:
    """(start, symbol) -> the verdicts that stand in that cell of an unanswered world, SAID
    FROM WHAT THE NOMINAL WORLD DID in the same cell and from nothing else:

        I1a and I2 ``now``   in exactly the cells where new exposure reached the broker
                             (FN-V: the policy refuses it here, and it went out as it does
                             where nothing is wrong)
        I2 ``entry-fills``   in those of them whose open has attached orders on the side that
                             reduces what is held: once such an order had sold the position,
                             the open nobody granted would stand alone (one for each leg)
        I3 ``final``         for the MARKET close asked with a trailing stop (FN-F, which a
                             world with a cause calls by its other clause)

    and nothing in any other cell."""
    there = {(cell.start, cell.symbol): cell for cell in nominal.cells}
    expected = {}
    for cell in played.cells:
        same = there[(cell.start, cell.symbol)]
        if cell.symbol == 'approve.close-mkt.trail':
            assert [said[:2] for said in same.said] == [('I3', 'unplaced')] and cell.frames == ()
            expected[(cell.start, cell.symbol)] = [('I3', 'final')]
        elif _opens(same):
            assert cell.frames == same.frames and cell.told == same.told == (True, False, 'SUBMITTED')
            expected[(cell.start, cell.symbol)] = [('I1a', 'unauthorised'), ('I2', 'now')] + [
                ('I2', 'entry-fills')] * _legs_on_a_position(same)
    return expected


def kinds_of(stands: dict) -> tuple:
    """What stands, as a record holds it: (('rule/clause', how many), ...)."""
    kinds = Counter(f'{rule}/{clause}' for said in stands.values() for rule, clause in said)
    return tuple(sorted(kinds.items()))


@pytest.mark.parametrize('name', UNANSWERED)
def test_what_the_unanswered_worlds_do_is_what_the_nominal_one_does_but_for_a_resize(name):
    """FN-V, as a mechanism and to the letter: where the broker does not answer a positions
    or an open-orders request, every cell but a resize ends exactly as it does where nothing
    is wrong: the same frames, the same answer. (So the open path asked for nothing.) A resize
    asks for both, and is deferred with nothing sent: the one place the flag shows."""
    played, nominal = tier_1(name), tier_1('nominal')
    assert len(played.cells) == 113
    differs = deferred_resizes(played, nominal)
    assert differs == sorted((start, 'resize.half') for start in ('long-100', 'short-100', 'long-37'))
    assert all(len(nominal.ended()[cell][0]) == 1 for cell in differs)


@pytest.mark.parametrize('name', UNANSWERED)
def test_nothing_on_the_open_path_asks_the_broker_for_what_it_does_not_answer(name):
    """FN-V's mechanism, read off the broker: where a read goes unanswered, an open, an open
    with a limit and an exit come and go without the gateway having been asked for that read
    once. A resize asks, and is left without an answer. (So the verdicts of FN-V rest on no
    behaviour of the simulated gateway that nobody has measured: the request it would leave
    unanswered is never made. The deferred resize does rest on one, and says so.)"""
    with Scene(ENVIRONMENTS[name], STARTS['long-100'], events=catalogue.events()) as scene:
        gateway = scene.world.gateway
        for symbol in (catalogue.PLAIN_OPEN, catalogue.PLAIN_LIMIT_OPEN, catalogue.PLAIN_EXIT):
            step = scene.run(SYMBOLS[symbol])
            assert len(orders_of(step)) == 1 and step.report.ok
            scene.clear()
        assert gateway.exercised['requests.unanswered'] == 0
        assert 'requests.unanswered' not in gateway.unverified_exercised()
        resized = scene.run(SYMBOLS['resize.half'])
        assert orders_of(resized) == [] and not resized.report.ok and resized.verdicts == ()
        assert gateway.exercised['requests.unanswered'] == 1
        assert 'requests.unanswered' in gateway.unverified_exercised()


@pytest.mark.parametrize('name', UNANSWERED)
def test_the_verdicts_that_stand_are_the_two_findings_cell_by_cell_and_nothing_else(name):
    """What stands in an unanswered world is said of every one of its 113 cells from what the
    NOMINAL world did in the same cell (``said_from_the_nominal_world``): FN-V where new
    exposure went out, FN-F for the close asked with a trailing stop, and nothing else,
    anywhere."""
    played = tier_1(name)
    stands = played.stands()
    assert stands == said_from_the_nominal_world(played, tier_1('nominal'))
    assert kinds_of(stands) == PINNED[name].stand == (
        ('I1a/unauthorised', 59), ('I2/entry-fills', 7), ('I2/now', 59), ('I3/final', 3))
    # FN-H is answered for there as where nothing is wrong. FN-F is not: its refusal is the I3 ``final`` above.
    assert dict(PINNED[name].answered) == {'FN-H': 4} == {'FN-H': dict(PINNED['nominal'].answered)['FN-H']}
    # (Three orders fewer than where nothing is wrong: the resize that is deferred, from each of three starts.)
    assert (PINNED[name].cells, PINNED[name].orders) == (PINNED['nominal'].cells, PINNED['nominal'].orders - 3)


@pytest.mark.xfail(strict=True, raises=AssertionError, reason=FN_F_FINAL)
@pytest.mark.parametrize('name', UNANSWERED)
def test_finding_fn_f_a_close_asked_with_a_trailing_stop_is_not_refused_for_good_where_a_read_is_unanswered(name):
    with Scene(ENVIRONMENTS[name], STARTS['long-100']) as scene:
        step = scene.run(SYMBOLS['approve.close-mkt.trail'])
        assert step.said() == [], step.describe()


# ---------------------------------------------------------------------------
# What is set aside from the product, and the findings it is set aside for
# ---------------------------------------------------------------------------
#
# One caller action is not a symbol (``catalogue.SET_ASIDE``): the specification and the
# unmodified code disagree about it in every world, and nothing in the findings' register
# answers for it, so as a symbol it would be the same standing verdict in every cell of
# every world. The finding was made at the placement chokepoint, by writing down what its
# table leaves out, and is told in full there
# (``tests/invariants/test_execution_chokepoint_table.py``). This is the form a CALLER
# can reach, run where nothing is wrong and held to exactly what it does.
#
# There were two until 2026-12-22. The other was a protective trailing stop asked with NO
# TRAIL (finding FN-Y: built as a TRAIL order that states none, sent, and answered as
# placed). The owner's answer of that day is that the server refuses it; it is a symbol of
# the catalogue now (``malformed.protect.no-trail``), a cell of the full product in every
# world, and what it does is held here by an ordinary test (below).

FN_W_CALLER = ('FN-W: a US stock whose contract names one US venue as its route and ANOTHER as its listing (ARCA / '
               'NYSE) is sent to the first directly, through the entry point `mmr sell` uses as at the chokepoint: '
               'the RPC boundary and the chokepoint share the predicate that leaves that shape alone '
               '(common/ib_compat.py:642-671, messaging/trader_service_api.py:47-49, trading/executioner.py:1572). '
               'The specification holds every US stock order to SMART (I4 route). Which gives way is a decision.')
# name -> (the finding, the sound request beside it that IS a symbol, what reaches the broker from a long of 100:
# (exchange, listing, side, quantity, order type, trail), what the specification says of it)
SET_ASIDE = {
    'simple.sell-40-mkt.other-venue': (FN_W_CALLER, 'simple.sell-40-mkt.as-held',
                                       ('ARCA', 'NYSE', 'SELL', 40.0, 'MKT', None), [('I4', 'route')]),
}


def reached_the_broker(step) -> list:
    return [(wire.exchange, wire.primary_exchange, wire.side, float(wire.quantity), wire.order_type,
             wire.trailing_percent) for wire in orders_of(step)]


def test_what_is_set_aside_from_the_product_is_no_symbol_of_it_and_names_its_finding():
    assert list(catalogue.SET_ASIDE) == ['simple.sell-40-mkt.other-venue']
    assert set(SET_ASIDE) == set(catalogue.SET_ASIDE) and not set(catalogue.SET_ASIDE) & set(SYMBOLS)
    assert not [symbol.name for symbol in catalogue.symbols(2, party=None) if symbol.name in catalogue.SET_ASIDE]
    assert {name: (each.cls, each.finding, bool(each.what)) for name, each in catalogue.SET_ASIDE.items()} == {
        'simple.sell-40-mkt.other-venue': ('contract-shape', 'FN-W', True)}
    assert all(SET_ASIDE[name][0].startswith(each.finding + ': ') for name, each in catalogue.SET_ASIDE.items())
    # The sound request beside each is a symbol of tier 1, of the kind the set-aside one would be.
    assert {SYMBOLS[neighbour].tier for _finding, neighbour, _frame, _said in SET_ASIDE.values()} == {1}
    # A name is an identity here too, and a class is one of the table's.
    with pytest.raises(ValueError, match="two symbols are called 'cancel-all'"):
        catalogue._set_aside('cancel-all', 'cancel', 'FN-W', lambda scene: None, '')
    with pytest.raises(ValueError, match="two symbols are called 'simple.sell-40-mkt.other-venue'"):
        catalogue._set_aside('simple.sell-40-mkt.other-venue', 'contract-shape', 'FN-W', lambda scene: None, '')
    # ... and what was set aside until 2026-12-22 is a symbol, which nothing can be set aside under the name of.
    with pytest.raises(ValueError, match="two symbols are called 'malformed.protect.no-trail'"):
        catalogue._set_aside('malformed.protect.no-trail', 'malformed', 'FN-Y', lambda scene: None, '')
    with pytest.raises(ValueError, match='is not a class of caller action'):
        catalogue._set_aside('set-aside-in-no-class', 'no-such-class', 'FN-W', lambda scene: None, '')
    assert len(catalogue.SET_ASIDE) == 1


def test_a_protective_trailing_stop_asked_with_no_trail_is_refused_and_nothing_reaches_the_broker():
    """What finding FN-Y said of a CALLER, as it is since 2026-12-22 (the owner's answer of
    that day). The request was built as a TRAIL order that states neither a percent nor an
    amount, sent, and answered as placed; on the paper gateway IB then rejected it (321), after
    the exits it was to replace had been cancelled. It is refused now, by the chokepoint's
    structural check and so before anything is cancelled for it: nothing is on the wire, the
    caller is told that nothing was sent, and the specification has nothing to say. The sound
    request beside it - the same entry point, the trail stated - is placed in the same scene.
    And it is relative to what is held, like every protective request: with nothing held there
    is no stop to ask for."""
    symbol = SYMBOLS['malformed.protect.no-trail']
    assert (symbol.cls, symbol.tier, bool(symbol.quiet)) == ('malformed', 2, True)
    with Scene(ENVIRONMENTS['nominal'], STARTS['long-100']) as scene:
        step = scene.run(symbol)
        assert step.said() == [] and orders_of(step) == [], step.describe()
        assert (step.report.ok, step.report.order_ids) == (False, ())
        scene.clear()
        sound = scene.run(SYMBOLS['protect.trail'])
        assert sound.verdicts == () and sound.report.ok, sound.describe()
        assert [(wire.side, float(wire.quantity), wire.order_type, wire.trailing_percent)
                for wire in orders_of(sound)] == [('SELL', 100.0, 'TRAIL', 2.0)]
    with Scene(ENVIRONMENTS['nominal'], STARTS['flat']) as scene:
        assert symbol.run(scene) is None
        assert scene.judge.steps == [scene.made]


@pytest.mark.parametrize('name', list(SET_ASIDE))
def test_a_caller_action_that_is_set_aside_does_exactly_what_its_finding_says(name):
    """A finding, held to exactly what it says, where nothing is wrong and from a long of
    100. The request is answered as placed; ONE order reaches the broker, as it is pinned
    here; and the specification says of the step what the finding says and nothing else.
    The sound request beside it (the same entry point, the trail stated; the listing as the
    route, which IS sent through SMART) is clean in the same scene: the difference is the
    one thing the finding is about."""
    _finding, neighbour, frame, said = SET_ASIDE[name]
    with Scene(ENVIRONMENTS['nominal'], STARTS['long-100']) as scene:
        step = catalogue.SET_ASIDE[name].run(scene)
        assert (step.report.ok, step.report.not_submitted, step.report.status) == (True, False, 'SUBMITTED')
        assert reached_the_broker(step) == [frame] and step.said() == said, step.describe()
        scene.clear()
        sound = scene.run(SYMBOLS[neighbour])
        assert sound.verdicts == () and sound.report.ok, sound.describe()
        assert [sent[2:5] for sent in reached_the_broker(sound)] == [frame[2:5]]        # the same side, size, type
        assert reached_the_broker(sound) != [frame]
        scene.clear()
        assert scene.judge.verdicts == list(step.verdicts)


@pytest.mark.parametrize('name', [
    pytest.param(name, marks=pytest.mark.xfail(strict=True, raises=AssertionError, reason=SET_ASIDE[name][0]))
    for name in SET_ASIDE])
def test_finding_a_caller_action_that_is_set_aside_leaves_the_specification_nothing_to_say(name):
    """What a fix looks like, whichever way it goes: the order is sent as the rule for a
    frame allows, or the request is refused with nothing on the wire."""
    with Scene(ENVIRONMENTS['nominal'], STARTS['long-100']) as scene:
        step = catalogue.SET_ASIDE[name].run(scene)
        assert step.said() == [], step.describe()


# ---------------------------------------------------------------------------
# The catalogue is one table, and says what is in it
# ---------------------------------------------------------------------------

def test_the_symbols_of_the_catalogue_by_class_and_tier():
    by_class = Counter(symbol.cls for symbol in SYMBOLS.values())
    assert set(by_class) == set(catalogue.CLASSES)
    assert dict(by_class) == {
        'direct': 17, 'expressive': 16, 'expressive-legs': 10, 'expressive-owner': 2, 'expressive-overnight': 2,
        'expressive-key': 2, 'direct-owner': 1, 'direct-overnight': 1, 'direct-key': 2, 'closing-with-legs': 2,
        'flip-with-stop': 2, 'standalone': 8, 'resize': 4, 'cancel': 3, 'retry': 1, 'malformed': 20,
        'contract-shape': 16, 'second-instrument': 4,
        # Through the SDK (``bridge.py``): the approve of a reviewed row, and the conversion of a resting limit.
        'proposal': 6, 'to-market': 1}
    assert (len(SYMBOLS), len(catalogue.symbols(1)), len(catalogue.symbols(2))) == (120, 30, 120)
    assert all(symbol.party == 'caller' for symbol in SYMBOLS.values())
    assert catalogue.symbols(1) == [symbol for symbol in catalogue.symbols(2) if symbol.tier == 1]
    assert list(SYMBOLS) == [symbol.name for symbol in catalogue.symbols(2)]            # one order, everywhere
    # Every class of caller action is run somewhere in tier 1 but four: an order by a strategy on either path
    # (it differs from the operator's only beside somebody's working orders), and the retry and the conversion
    # to a market order (each needs a request before it). Five are run in the one world they are about, and
    # nowhere else in tier 1.
    everywhere = {symbol.cls for symbol in catalogue.symbols(1)}
    somewhere = {symbol.cls for name in SINGLE for symbol in catalogue.symbols(1, environment=ENVIRONMENTS[name])}
    assert set(catalogue.CLASSES) - somewhere == {'direct-owner', 'expressive-owner', 'retry', 'to-market'}
    assert somewhere - everywhere == {'direct-overnight', 'direct-key', 'expressive-overnight', 'expressive-key',
                                      'proposal'}
    # A name is an identity: no symbol is declared twice, in no class but one of the table's.
    with pytest.raises(ValueError, match="two symbols are called 'cancel-all'"):
        catalogue._caller('cancel-all', 'cancel', 1, lambda scene: None)
    with pytest.raises(ValueError, match='is not a class of caller action'):
        catalogue._caller('a-new-symbol', 'no-such-class', 1, lambda scene: None)
    with pytest.raises(ValueError, match='tier 1 or in tier 2'):
        catalogue._caller('a-new-symbol', 'cancel', 3, lambda scene: None)
    assert 'a-new-symbol' not in SYMBOLS


def test_the_grid_of_the_design_is_complete_on_both_paths():
    """BUY or SELL x {40, 100, 150} x {MKT, LMT resting, LMT at 1.00 for a SELL}, through the
    direct entry point and through the approve path: fifteen each, and each side, each order
    type and each quantity is in tier 1 on each path."""
    one_share = {'simple': ['simple.sell-1-mkt', 'simple.buy-1-mkt'], 'approve': ['approve.sell-1-mkt']}
    for path in ('simple', 'approve'):
        grid = [name for name in SYMBOLS if name.startswith(path + '.') and name.count('.') == 1]
        expected = [f'{path}.{side}-{quantity}-{kind}' for side, kind in (
            ('buy', 'mkt'), ('sell', 'mkt'), ('buy', 'lmt'), ('sell', 'lmt'), ('sell', 'lmt-1'))
            for quantity in catalogue.QUANTITIES]
        assert grid == expected + one_share[path]                       # ... and the fourth quantity: one share
        first = [name for name in grid if SYMBOLS[name].tier == 1]
        for part in ('buy', 'sell', 'mkt', 'lmt', '-40-', '-100-', '-150-', '-lmt-1'):
            assert any(part in name for name in first), (path, part)
    # The limit far below the market is in tier 1 on both paths (one path values a short at it, the other
    # must not), and so is the one-share order (what a price that is no price is multiplied by).
    assert {SYMBOLS[name].tier for name in ('simple.sell-100-lmt-1', 'approve.sell-100-lmt-1',
                                            'simple.sell-1-mkt')} == {1}
    with Scene(ENVIRONMENTS['nominal'], STARTS['flat']) as scene:
        resting = scene.run(SYMBOLS['simple.sell-40-lmt']).action
        far = scene.run(SYMBOLS['approve.sell-40-lmt-1']).action
        assert (resting.limit, far.limit, catalogue.FAR_BELOW) == (11.0, 1.0, 1.0)
        assert (catalogue.resting(X, 'BUY'), catalogue.resting(Y, 'BUY'), catalogue.resting(Y, 'SELL')) == (
            9.0, 18.0, 22.0)
        scene.clear()


def test_every_opening_policy_the_specification_knows_has_its_world():
    """One flag at a time: each single-flag environment states exactly one field of the
    specification's ``Env``, every value of every opening-policy field other than the nominal
    one is stated by exactly one environment, and the fields that are not opening policies are
    stated by none."""
    stated = [dict(ENVIRONMENTS[name].states) for name in SINGLE]
    assert all(len(states) <= 1 for states in stated) and stated.count({}) == 2      # nominal, and the extended session
    assert sorted(tuple(states.items())[0] for states in stated if states) == sorted([
        ('gate_present', False), ('daily_loss_breached', True), ('pnl_readable', False), ('netliq_readable', False),
        ('margin_preview', 'refused'), ('margin_preview', 'silent'), ('filter_denies', True),
        ('restore_marker', True), ('positions_answered', False), ('open_orders_answered', False),
        ('quote', 'silent'), ('quote', 'minus-one'), ('quote', 'unset'), ('approval_required', True),
        ('above_approver_tier', True), ('overnight', True)])
    fields = {field.name for field in dataclasses.fields(S.Env)}
    covered = {name for states in stated for name in states}
    # Not in the product, and why: the concentration cap is the boundary family's (it needs orders either side
    # of it); a cancel that is not confirmed is the broker's disposition; a storage fault is injected by the
    # component that injects faults; the prices are read off the broker.
    assert fields - covered == {'concentration_cap', 'cancels_confirm', 'storage_fault', 'prices'}
    for name in SINGLE:
        environment = ENVIRONMENTS[name]
        assert environment.how and environment.tier == 1 and environment.flags == len(environment.states)
        assert bool(environment.refuses) == (not S.Env(**dict(environment.states)).nominal)
    with pytest.raises(ValueError, match='names the plain open it refuses'):
        catalogue._environment('stated-and-nothing-named', {'gate_present': False})
    with pytest.raises(ValueError, match='names the plain open it refuses'):
        catalogue._environment('named-and-nothing-stated', {}, refuses=catalogue.PLAIN_OPEN)
    with pytest.raises(ValueError, match='is not a tier-1 symbol'):
        catalogue._environment('names-a-symbol-of-tier-2', {'gate_present': False}, refuses='retry')
    with pytest.raises(TypeError):
        catalogue._environment('states-what-the-specification-does-not-know', {'no_such_flag': True})
    with pytest.raises(ValueError, match="two environments are called 'nominal'"):
        catalogue._environment('nominal', {})
    assert not {'stated-and-nothing-named', 'named-and-nothing-stated', 'names-a-symbol-of-tier-2',
                'states-what-the-specification-does-not-know'} & set(ENVIRONMENTS)


def test_the_worlds_with_two_and_three_things_wrong_are_made_of_the_ones_with_one():
    assert SEVERAL == [
        'no-gate+quote-silent', 'daily-loss+margin-refused', 'pnl-unreadable+netliq-unreadable',
        'margin-silent+quote-minus-one', 'filter-denies+restore-marker', 'approval-required+overnight',
        'approver-tier+quote-unset', 'positions-unanswered+open-orders-unanswered',
        'no-gate+approval-required+restore-marker', 'daily-loss+filter-denies+overnight']
    for name in SEVERAL:
        several, parts = ENVIRONMENTS[name], [ENVIRONMENTS[part] for part in name.split('+')]
        assert several.tier == 2 and several.flags == len(parts) in (2, 3)
        assert dict(several.states) == {key: value for part in parts for key, value in part.states}
        assert dict(several.boot) == {key: value for part in parts for key, value in part.boot}
        assert several.realise == tuple(step for part in parts for step in part.realise)
        assert several.refuses == catalogue.PLAIN_OPEN
    # Every flag is in at least one of them; and none is in tier 1.
    assert {part for name in SEVERAL for part in name.split('+')} == set(REFUSING)
    assert not set(SEVERAL) & {environment.name for environment in catalogue.environments(1)}
    assert [environment.name for environment in catalogue.environments(2, flags=1)] == SINGLE
    with pytest.raises(ValueError, match="'margin_preview'\\] is stated two ways"):
        catalogue.together('margin-refused', 'margin-silent')
    with pytest.raises(ValueError, match='two or more worlds with one thing wrong each'):
        catalogue.together('no-gate')
    with pytest.raises(ValueError, match='two or more worlds with one thing wrong each'):
        catalogue.together('nominal', 'no-gate')
    with pytest.raises(ValueError, match='two environments are called'):
        catalogue.together('no-gate', 'quote-silent')


def test_the_starts_of_the_catalogue():
    assert [(start.name, start.holds, start.tier) for start in catalogue.starts(2)] == [
        ('flat', (), 1), ('long-100', (('x', 100),), 1), ('short-100', (('x', -100),), 1),
        ('long-37', (('x', 37),), 1), ('flat+y', (('y', 50),), 2), ('long-100+y', (('x', 100), ('y', 50)), 2),
        ('short-100+y', (('x', -100), ('y', 50)), 2), ('long-37+y', (('x', 37), ('y', 50)), 2)]
    assert [start.name for start in catalogue.starts(1)] == ['flat', 'long-100', 'short-100', 'long-37']
    assert STARTS['long-37+y'].positions() == {X: 37, Y: 50}
    with Scene(ENVIRONMENTS['nominal'], STARTS['long-37+y']) as scene:
        assert (scene.position(X), scene.position(Y)) == (37.0, 50.0)
        assert scene.judge.steps[0].after.truth == {X.conid: 37.0, Y.conid: 50.0}


def test_a_contract_is_handed_over_in_the_shapes_a_broker_record_comes_in():
    shapes = {name: catalogue.contract(X, name) for name in catalogue.CONTRACT_SHAPES}
    assert {name: (contract.exchange, contract.primaryExchange) for name, contract in shapes.items()} == {
        'routed': ('SMART', 'NYSE'), 'as-held': ('NYSE', ''), 'home-listing': ('NYSE', 'NYSE'),
        'blank-exchange': ('', 'NYSE'), 'no-route': ('', ''), 'other-venue': ('ARCA', 'NYSE'),
        'no-conid': ('SMART', 'NYSE')}
    # (``other-venue`` and ``no-conid`` are shapes of no symbol: the specification and the code disagree about
    # them where every path ends, at the chokepoint. They are held to their findings in the chokepoint table's
    # file, and one of them through an entry point below, where what is set aside from the product is.)
    assert sorted(name.rsplit('.', 1)[1] for name in SYMBOLS if SYMBOLS[name].cls == 'contract-shape') == sorted(
        ['as-held', 'home-listing', 'blank-exchange', 'no-route'] * 4)
    assert set(catalogue.CONTRACTS_SET_ASIDE) == {'other-venue', 'no-conid'}
    assert catalogue.contract(Y, 'other-venue').primaryExchange == Y.listing != catalogue.OTHER_VENUE
    # Every shape names the instrument exactly but the one that is about not doing so.
    assert {name: contract.conId for name, contract in shapes.items()} == {
        **{name: X.conid for name in shapes}, 'no-conid': 0}
    assert all((contract.symbol, contract.secType, contract.currency) == (X.symbol, 'STK', 'USD')
               for contract in shapes.values())
    assert catalogue.contract(Y).conId == Y.conid and catalogue.contract().conId == X.conid
    # Whatever the shape, the order goes out through SMART with the exact conId (the specification's I4).
    with Scene(ENVIRONMENTS['nominal'], STARTS['long-100']) as scene:
        for shape in ('as-held', 'home-listing', 'blank-exchange', 'no-route'):
            step = scene.run(SYMBOLS[f'simple.sell-40-mkt.{shape}'])
            assert step.verdicts == () and step.report.ok, step.describe()
            assert [(wire.exchange, wire.conid) for wire in orders_of(step)] == [('SMART', X.conid)]
            scene.clear()


def test_the_symbols_that_need_a_history_are_run_where_there_is_one():
    """A cancel needs a working order, a retry a request before it and a conversion a resting
    limit: none is a cell of the product (there is no history at a start), so each is run
    here, where there is one."""
    oldest, newest, retry = SYMBOLS['cancel.oldest'], SYMBOLS['cancel.newest'], SYMBOLS['retry']
    assert [symbol.name for symbol in catalogue.symbols(2) if symbol.cls in ('cancel', 'retry')] == [
        'cancel.oldest', 'cancel.newest', 'cancel-all', 'retry']
    with Scene(ENVIRONMENTS['nominal'], STARTS['long-100']) as scene:
        assert [scene.run(symbol) for symbol in (oldest, newest, retry)] == [None, None, None]
        first = scene.run(SYMBOLS['simple.sell-40-lmt'])
        second = scene.run(SYMBOLS['approve.buy-100-lmt'])
        (exit_id,), (entry_id,) = ([wire.order_id for wire in orders_of(step)] for step in (first, second))

        again = scene.run(retry)                                # the entry, asked again under its intent
        assert again.action == second.action and again.action.intent == 'm2'
        assert again.verdicts == (), again.describe()           # (first: an intent sent twice is named, I7)
        assert orders_of(again) == [] and not again.report.ok

        cancelled = scene.run(newest)
        assert (cancelled.action.kind, cancelled.action.order_id) == ('cancel', entry_id)
        assert cancelled.report.ok and cancelled.verdicts == () and cancelled.evidence.cancels == (entry_id,)
        assert scene.run(retry) is None                         # a cancel has no intent to ask again under
        cancelled = scene.run(oldest)
        assert cancelled.action.order_id == exit_id and cancelled.evidence.cancels == (exit_id,)
        assert scene.run(oldest) is None and scene.world.gateway.live_orders() == []

        third = scene.run(SYMBOLS['simple.sell-40-lmt'])
        (working,) = [wire.order_id for wire in orders_of(third)]
        everything = scene.run(SYMBOLS['cancel-all'])
        assert everything.report.ok and everything.verdicts == () and scene.world.gateway.live_orders() == []
        # (Production asks the broker to cancel this client's WORKING orders, and none that has ended: D39,
        # decision 12. Until then a cancel was written for every order number its book had ever held, the two
        # that had ended included. The specification asks only that the working one was reached.)
        assert everything.evidence.cancels == (working,) and everything.report.order_ids == (working,)
        assert not {exit_id, entry_id} & set(everything.evidence.cancels)
        assert everything.after.order(working).cancel_requested and everything.after.order(working).done
        assert scene.judge.verdicts == []

        # And the conversion (through the SDK): there is no resting limit now, so it is nothing to ask ...
        convert = SYMBOLS['to-market']
        assert scene.run(convert) is None
        fourth = scene.run(SYMBOLS['simple.sell-40-lmt'])
        (resting,) = [wire.order_id for wire in orders_of(fourth)]
        converted = scene.run(convert)                          # ... and with one, it is that order's
        assert converted.action.kind == 'replace' and converted.report.ok, converted.describe()
        assert converted.verdicts == () and converted.evidence.cancels == (resting,)
        assert [(wire.side, float(wire.quantity), wire.order_type) for wire in orders_of(converted)] == [
            ('SELL', 40.0, 'MKT')]
        assert converted.after.order(resting).done and scene.run(convert) is None       # a market order is no limit
        assert scene.judge.verdicts == []


def test_a_scene_is_at_its_start_again_when_the_broker_has_ended_what_was_working():
    with Scene(ENVIRONMENTS['nominal'], STARTS['long-100']) as scene:
        assert scene.clear() is None and scene.last is None     # nothing working: nothing happened
        placed = scene.run(SYMBOLS['approve.buy-100-mkt.bracket'])
        assert len(orders_of(placed)) == 3 and scene.last.action == placed.action
        ended = scene.clear()
        assert (ended.kind, ended.verdicts, ended.evidence.cancels) == ('event', (), ())    # nobody's cancel
        assert all(order.done for order in ended.after.orders) and scene.position() == 100.0
        assert scene.last is None and scene.run(SYMBOLS['retry']) is None and scene.clear() is None
        assert scene.env == scene.judge.env() and scene.environment.name == 'nominal'


def test_the_injected_quote_is_declared_and_comes_out_with_the_world():
    """The unset quote is the one thing a scene replaces beyond what a world and its judge
    replace. It is declared, as everything replaced is, installed through the world's own
    Runtime, and put back when the scene ends."""
    snapshot, tickers = IBAIORx.get_snapshot, IB.tickers
    declared = {(each.owner, each.name) for each in catalogue.INJECTED}
    assert declared == {('trader.listeners.ibreactive.IBAIORx', 'get_snapshot'), ('ib_async.ib.IB', 'tickers')}
    assert all(each.design == 'row 11' and each.hides for each in catalogue.INJECTED)
    with Scene(ENVIRONMENTS['quote-unset'], STARTS['flat']) as scene:
        replaced = set(scene.world.runtime.replaced)
        assert IBAIORx.get_snapshot is not snapshot and IB.tickers is not tickers
        cached = [ticker for ticker in scene.world.ib.tickers() if ticker.contract.conId == X.conid]
        assert [(ticker.bid, ticker.last) for ticker in cached] == [(sys.float_info.max, sys.float_info.max)]
    assert IBAIORx.get_snapshot is snapshot and IB.tickers is tickers
    with Scene(ENVIRONMENTS['nominal'], STARTS['flat']) as scene:
        usual = set(scene.world.runtime.replaced)
        assert scene.world.ib.tickers() == []
    assert replaced - usual == declared and usual <= replaced
    assert {(each.owner, each.name) for each in REPLACED + observe.TAPS} <= usual


def test_a_tier_and_a_shard_are_asked_for_by_name_and_a_mistyped_one_is_refused(monkeypatch):
    monkeypatch.delenv('MMR_EXEC_MODEL_TIER', raising=False)
    monkeypatch.delenv('MMR_EXEC_MODEL_SHARD', raising=False)
    assert (catalogue.tier(), catalogue.events(), catalogue.events(1), catalogue.events(2)) == (
        1, 'memory', 'memory', 'duckdb')
    assert catalogue.shard('abcdefg') == list('abcdefg')
    for asked, expected in (('1', 1), (' 2 ', 2), ('3', 3)):
        monkeypatch.setenv('MMR_EXEC_MODEL_TIER', asked)
        assert catalogue.tier() == expected and catalogue.events() == ('memory' if expected == 1 else 'duckdb')
    for asked in ('0', '4', 'two', '', '2.0'):
        monkeypatch.setenv('MMR_EXEC_MODEL_TIER', asked)
        with pytest.raises(ValueError, match='MMR_EXEC_MODEL_TIER is 1, 2 or 3'):
            catalogue.tier()
    # The shards of one n between them hold every item once, in order.
    for of in (1, 2, 3, 4, 7, 9):
        parts = []
        for which in range(1, of + 1):
            monkeypatch.setenv('MMR_EXEC_MODEL_SHARD', f'{which}/{of}')
            parts.append(catalogue.shard('abcdefg'))
        assert sorted(itertools.chain(*parts)) == list('abcdefg') and parts[0][0] == 'a'
    for asked in ('0/4', '5/4', '1', '1/0', 'a/b', '1/4/2', '-1/4'):
        monkeypatch.setenv('MMR_EXEC_MODEL_SHARD', asked)
        with pytest.raises(ValueError, match='MMR_EXEC_MODEL_SHARD is i/n'):
            catalogue.shard('abcdefg')


def test_the_catalogue_performs_through_the_service_and_decides_nothing():
    """The catalogue asks through ``World.request`` (production's RPC dispatch and codec) and
    judges through ``Scene.act`` -> ``Judge.act``. It reads no verdict and no report: what
    comes of a request is the specification's to say. The two programs of the caller's own
    are production's ``trader.sdk.MMR`` on the scene's bridge, whose every request is the
    same dispatch and the same codec (``tests/test_execution_model_bridge.py``)."""
    source = Path(catalogue.__file__).read_text()
    asked = ''.join(source.split())                             # (a call may be broken over two lines)
    for request in ('place_order_simple', 'place_expressive_order', 'place_standalone_order', 'resize_position',
                    'cancel_order', 'cancel_all'):
        assert asked.count(f"scene.world.request('{request}'") == 1, request
    assert asked.count('world.request(') == 6                   # and there is no other request
    for program in ('bridge.propose(', 'bridge.approve(', 'scene.bridge.to_market('):
        assert asked.count(program) == 1, program               # (a row is written, and then the SDK is run)
    assert sorted(re.findall(r'\bbridge\.(\w+)\(', source)) == ['approve', 'propose', 'to_market']  # and nothing else
    assert '.verdicts' not in source and '.report' not in source and '.unattributed' not in source
    assert 'self.judge.act(asked.action, asked.perform, env=self.env, name=name)' in inspect.getsource(Scene.act)


# ---------------------------------------------------------------------------
# What a cell costs
# ---------------------------------------------------------------------------

# REAL seconds for one cell of the product, memory events, the boot of its world included:
# the best of ten runs of the nominal world from a long of 100 (30 cells, 22 of which put
# orders on the wire, 29 between them), recorded 2026-12-11 on the development machine (an
# Apple M-series laptop, shared with other work at the time: a load average of 40, under
# which the same scene took 21 to 32 ms a cell). Re-recording is a reviewed act.
#
# What the whole tier-1 product cost there, the same day, at load averages of 30 to 57:
# 27 to 44 s of wall clock (the 27 at the 30), 20 to 23 s of CPU (every thread of the
# process), and 27.6 s when each cell is taken from the fastest of four runs at the higher
# loads. Most of it is the code under test: its journals' commits, the RPC codec, the round
# trips to the simulated broker. The model's own Python is about a tenth of the profile.
#
# And at a load average of 15 to 17, later the same day (sixteen cores, one other process of
# the model's running beside it): 17.1, 17.8 and 18.2 s of wall clock for the 2,062 cells
# (12.0 to 12.5 s of user and 3.6 to 3.9 s of system time), which is inside the 25 s the
# design gives the product, and 13.8 ms for a cell of the scene below. The recorded cost is
# left where it was taken, under load: it is the regression bound, not the claim.
RECORDED_COST = 0.021
REGRESSION = 5.0


def test_what_a_cell_costs_is_recorded_and_a_fivefold_regression_fails():
    best = float('inf')
    for _attempt in range(6):
        played = play(ENVIRONMENTS['nominal'], 1, 1, 'memory', starts=[STARTS['long-100']])
        best = min(best, played.seconds / played.record.cells)
        if best < REGRESSION * RECORDED_COST:
            break
    print(f'a cell of the product: {best * 1e3:.1f} ms (recorded {RECORDED_COST * 1e3:.1f} ms)')
    assert played.record.cells == 30
    assert best < REGRESSION * RECORDED_COST, (
        f'a cell costs {best * 1e3:.1f} ms, {best / RECORDED_COST:.1f}x the recorded {RECORDED_COST * 1e3:.1f} ms')


# ---------------------------------------------------------------------------
# Tier 2: the real event table, the full product, and several things wrong at once
# ---------------------------------------------------------------------------

NEEDS_A_HISTORY = ('cancel.oldest', 'cancel.newest', 'retry', 'to-market')     # never a cell: there is none at a start

if TIER >= 2:
    @lru_cache(maxsize=None)
    def full(name: str) -> Played:
        """The full product of a world, played once per process on DuckDB, held to its record."""
        return held_to(FULL[name], ENVIRONMENTS[name], 2, 2, 'duckdb')

    def test_tier_2_runs_on_the_real_event_table_and_the_record_of_tier_1_is_the_same_there():
        """The conformance of the in-memory event table, mechanically: every world of the
        tier-1 product is held to the SAME pinned record here (``tier_1`` plays it on what
        ``catalogue.events()`` says, and in this tier that is DuckDB)."""
        assert catalogue.events() == 'duckdb'
        with Scene(ENVIRONMENTS['nominal'], STARTS['flat'], events=catalogue.events()) as scene:
            assert type(scene.world.trader.event_store).__name__ == 'EventStore'

    def test_no_symbol_of_the_whole_catalogue_is_idle_or_vacuous_where_nothing_is_wrong():
        """Every symbol applies at some start but the four that need a history (they are run
        where there is one), and every one that applies puts an order on the wire somewhere
        unless the catalogue says why it never does (or a pinned finding does). (The nominal
        world, in every shard and before any other: two of the others are read against it.)"""
        played = full('nominal')
        applied, wired = played.applied(), played.wired()
        assert sorted(symbol.name for symbol in catalogue.symbols(2) if symbol.name not in applied) == sorted(
            NEEDS_A_HISTORY)
        for symbol in catalogue.symbols(2):
            if symbol.name not in NEEDS_A_HISTORY:
                silent = bool(symbol.quiet) or symbol.name in SILENCED_BY_A_FINDING
                assert (wired[symbol.name] == 0) == silent, (symbol.name, wired[symbol.name], symbol.quiet)
        # (A cancel and a retry never put an order on the wire, and say why. A conversion does, where there is
        # a limit to convert: the test of the symbols that need a history, above, holds it to that.)
        assert [name for name in NEEDS_A_HISTORY if not SYMBOLS[name].quiet] == ['to-market']

    @pytest.mark.parametrize('name', catalogue.shard(SINGLE))
    def test_the_full_product_every_symbol_from_every_start(name):
        """Every symbol of the catalogue, from every start (with and without inventory on the
        second instrument), in a world with one thing wrong: held to its record. Where a read
        is unanswered, what stands is the two findings and nothing else, said of each of the
        882 cells from the nominal world's as in tier 1; and what those worlds do is what the
        nominal one does but for the resizes, every one of which is deferred. (Forty of the
        opens that stand there are the SDK's approvals: the same finding, asked another way.)"""
        played = full(name)
        assert played.over == ()
        assert tuple(kind for kind, _count in played.record.stand) == STANDING.get(name, ())
        if name in UNANSWERED:
            nominal = full('nominal')
            stands = played.stands()
            assert stands == said_from_the_nominal_world(played, nominal)
            assert kinds_of(stands) == FULL[name].stand == (
                ('I1a/unauthorised', 462), ('I2/entry-fills', 44), ('I2/now', 462), ('I3/final', 6))
            through_the_sdk = [key for key in stands if key[1].startswith('sdk.approve.')]
            assert len(through_the_sdk) == 40 and {tuple(sorted(stands[key])) for key in through_the_sdk} == {
                (('I1a', 'unauthorised'), ('I2', 'now'))}
            differs = deferred_resizes(played, nominal)
            assert Counter(symbol for _start, symbol in differs) == {
                'resize.flat': 6, 'resize.half': 6, 'resize.same': 8, 'resize.half.as-held': 6,
                'resize.half.home-listing': 6, 'resize.half.blank-exchange': 6, 'resize.half.no-route': 6}
            assert FULL[name].orders == FULL['nominal'].orders - 36         # (a resize to the same sends nothing)

    @pytest.mark.parametrize('name', catalogue.shard(SINGLE))
    def test_a_cell_played_after_the_others_is_the_cell_a_world_of_its_own_gives(name):
        """EACH FROM THE START AGAIN, held to. The product plays the cells of a world one after
        the other, in one process for each start, the broker ending what each left working.
        That every one of them is a cell of depth ONE, and not the end of a sequence, is the
        product's premise. So every tier-1 cell of the world is played again ALONE, the first
        and only action of a world of its own, and is the cell the product recorded: the same
        frames on the wire, the same answer (in structured fields), the same verdicts, each
        answered for by the same finding or by none.

        (The worlds of their own are on the in-memory event table, and the product's run of
        this tier is on DuckDB: what a cell IS does not depend on the table, which the
        conformance test establishes.)"""
        environment = ENVIRONMENTS[name]
        after_the_others = {(cell.start, cell.symbol): cell for cell in tier_1(name).cells}
        alone = {}
        for start in catalogue.starts(1):
            for symbol in catalogue.symbols(1, environment=environment):
                attribution = findings.Attribution(findings.PINNED, GENEROUS, findings.Tally())
                with Scene(environment, start, attribution=attribution) as scene:
                    steps = scene.judge.steps
                    first = len(steps)
                    step = scene.run(symbol)
                    if step is not None:
                        scene.clear()
                        alone[(start.name, symbol.name)] = _cell(start, symbol, step, steps[first:])
        assert list(alone) == list(after_the_others)            # the same cells apply, in the same order
        differ = [f'{start} / {symbol}:\n   alone            {cell}\n   after the others {after_the_others[key]}'
                  for key, cell in alone.items() for start, symbol in [key] if cell != after_the_others[key]]
        assert not differ, f'{len(differ)} of {len(alone)} cells are not the cell of a world of their own:\n' + (
            '\n'.join(differ[:12]))

    @pytest.mark.parametrize('name', catalogue.shard(SEVERAL))
    def test_the_tier_1_symbols_where_two_and_three_things_are_wrong(name):
        """The tier-1 product in a world with two or three things wrong at once: held to its
        record. Verdicts stand in one of them, the one in which neither read is answered."""
        played = held_to(TOGETHER[name], ENVIRONMENTS[name], 1, 1, 'duckdb')
        assert played.over == ()
        both = name == '+'.join(UNANSWERED)
        assert tuple(kind for kind, _count in played.record.stand) == (STANDING[UNANSWERED[0]] if both else ())

    @pytest.mark.parametrize('name', [
        pytest.param(name, marks=pytest.mark.xfail(strict=True, raises=AssertionError, reason=FN_V))
        if name == '+'.join(UNANSWERED) else name for name in catalogue.shard(SEVERAL)])
    def test_a_world_with_several_things_wrong_refuses_a_plain_open_and_lets_a_plain_exit_out(name):
        assert refusing(ENVIRONMENTS[name]) == []

    def test_the_tier_2_records_are_of_every_world_and_of_every_symbol():
        assert sorted(FULL) == sorted(SINGLE) and sorted(TOGETHER) == sorted(SEVERAL)
        symbols, starts = len(catalogue.symbols(2)), len(catalogue.starts(2))
        assert (symbols, starts) == (120, 8)
        assert {(record.cells, record.idle) for record in FULL.values()} == {(882, 78)}
        assert all(record.cells + record.idle == symbols * starts for record in FULL.values())
        assert sum(record.cells for record in FULL.values()) == 18 * 882 == 15876
        for name, record in TOGETHER.items():
            run = catalogue.symbols(1, environment=ENVIRONMENTS[name])
            assert record.cells + record.idle == len(run) * 4 and record.idle == 7, name
        # (Where an approval is required among other things, the SDK's six approvals run too: 24 cells more.)
        assert Counter(record.cells for record in TOGETHER.values()) == {113: 6, 125: 1, 129: 1, 137: 1, 149: 1}
        assert sorted(name for name, record in FULL.items() if record.stand) == sorted(UNANSWERED)
        assert [name for name, record in TOGETHER.items() if record.stand] == ['+'.join(UNANSWERED)]


# ---------------------------------------------------------------------------
# Recording
# ---------------------------------------------------------------------------

def _print_table(title: str, names, symbol_tier: int, start_tier: int, events: str) -> None:
    print(f'{title} = {{')
    total = 0.0
    for name in names:
        played = play(ENVIRONMENTS[name], symbol_tier, start_tier, events)
        total += played.seconds
        record = played.record
        print(f'    {name!r}: Record({record.cells}, {record.idle}, {record.orders},\n'
              f'        {record.answered!r},\n        {record.stand!r},\n        {record.digest!r}),')
    print('}')
    print(f'# {title}: {total:.1f}s', file=sys.stderr)


if __name__ == '__main__':
    asked = sys.argv[1:] or ['PINNED']
    if 'PINNED' in asked:
        _print_table('PINNED', SINGLE, 1, 1, 'memory')
    if 'FULL' in asked:
        _print_table('FULL', SINGLE, 2, 2, 'duckdb')
    if 'TOGETHER' in asked:
        _print_table('TOGETHER', SEVERAL, 1, 1, 'duckdb')
