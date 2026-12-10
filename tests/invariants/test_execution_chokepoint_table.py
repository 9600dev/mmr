"""THE PLACEMENT CHOKEPOINT, AS A DECISION TABLE.

Every order MMR sends, whoever asked for it, is handed to ONE function:
``TradeExecutioner.subscribe_place_order_direct``. What it is handed is a token
(``ApprovedOrder``), and a token only proves that somebody minted one. So what
the function does with EVERY token that can be made is a safety property by
itself, whatever the paths above it build today:

    for every cell of
        token kind  x  gate record  x  order shape  x  account  x  contract  x  restored database
    the broker receives an order if and only if the rule says so, and every
    order it receives is one a broker can act on as intended.

THE RULE is restated in the specification (``execution_spec.chokepoint_places``),
from the documents and not from the code:

  * a malformed order is not an order, exits included;
  * an order goes to the pinned account or nowhere;
  * it goes by a route, or not at all;
  * new exposure needs a gate record with nothing failed and nothing
    unreadable, and never passes a restored database;
  * an exit needs none of that.

WHAT RUNS. The real chokepoint, in the real trader_service process the model
boots (``Trader.connect()``), above the real ib_async client, with the
simulated broker on the far side of the socket. A cell is handed over by
``catalogue.hand_to_chokepoint`` and judged by ``Judge.cell``: what the broker
RECEIVED is compared with the rule (``chokepoint_verdicts``: CP), every frame
it received is held to the specification's structural rule, and whatever else
happened while the cell ran (an exception that was swallowed, a cancel nobody
asked for, a book left outside the envelope) is a verdict too. Nothing here
reads what the chokepoint logged or what its refusal said.

THE TABLE is 5 x 5 x 12 x 3 x 4 x 2 = 7,200 cells, and the rule places 630 of
them. It is the only check of the order path that is exhaustive over what can
be HANDED to the chokepoint rather than over what callers ask for: a path that
mints a token nobody thought of lands in one of these cells.

It has teeth, shown below without touching production: the same real
chokepoint, with a cell DESCRIBED to the specification as something other than
what was handed over, is named by the clause it should be (an opening token
whose record is unreadable, said to have passed: the broker received nothing
where the rule places an order, and the other way round).

Counts are pinned; digests are not (they are printed with ``-s``, and are the
same in every process: the table is deterministic, but what a frame looks like
is not this file's claim).
"""
from __future__ import annotations

import itertools
from collections import Counter
from decimal import Decimal

import pytest

from execution_model import catalogue
from execution_model.catalogue import ACCOUNTS, CONTRACTS, ORDER_SHAPES, RECORDS, TOKENS
from execution_model.gateway import X
from execution_model.judge import Judge
from execution_model.observe import S
from execution_model.runtime import SENTRY, Runtime
from execution_model.world import ACCOUNT, World

# As in the other files of the model: a stalled thread is named by the harness after 120
# REAL seconds, never by a pytest timeout. No test here waits anything like that long.
pytestmark = pytest.mark.timeout(300)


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


def judged(world: World, judge: Judge, names: tuple, described=None):
    """One cell: hand the real chokepoint what ``names`` say, and have the specification
    judge what the broker received against the cell as it is ``described`` (by default: as
    what it is). Returns (the step, what the chokepoint answered)."""
    restored, token, record, shape, account, contract = names
    cell = catalogue.chokepoint_cell(*names) if described is None else described
    answered: list = []
    step = judge.cell(cell, lambda: answered.extend(
        catalogue.hand_to_chokepoint(world, token, record, shape, account, contract)), name='/'.join(map(str, names)))
    return step, answered


# ---------------------------------------------------------------------------
# The table
# ---------------------------------------------------------------------------

HALVES = list(itertools.product((False, True), TOKENS))            # one world for each: 720 cells


@pytest.mark.parametrize('restored, token', catalogue.shard(HALVES), ids=[
    f'{"restored" if restored else "current"}-{token}' for restored, token in catalogue.shard(HALVES)])
def test_every_token_that_can_be_handed_to_the_chokepoint_is_placed_or_refused_as_the_rule_says(restored, token):
    """720 cells of the table: one kind of token, beside a database that is restored or is
    not, with every gate record, every order shape, every account and every contract. On a
    long of 100, every order a SELL of 40, each cell with nothing else working."""
    wrong, cells, placed = [], 0, 0
    with World(positions={X: 100}, events=catalogue.events()) as world:
        judge = Judge(world)
        world.restore_marker(restored)
        assert bool(world.trader.opening_restore_error()) is restored
        for record, shape, account, contract in itertools.product(RECORDS, ORDER_SHAPES, ACCOUNTS, CONTRACTS):
            names = (restored, token, record, shape, account, contract)
            step, answered = judged(world, judge, names)
            expected = S.chokepoint_places(step.cell, ACCOUNT)
            cells += 1
            placed += len(orders_of(step))
            if step.verdicts:
                wrong.append(f'{names}: {step.said()}: {step.verdicts[0]}')
            elif answered != ['placed' if expected else 'refused']:
                wrong.append(f'{names}: the rule says {"placed" if expected else "refused"}, the broker agrees, and '
                             f'the chokepoint answered {answered}')
            elif len(orders_of(step)) != int(expected):
                wrong.append(f'{names}: the broker received {len(orders_of(step))} orders')
        # Nothing is left working, and nothing happened between two cells that a cell did not answer for.
        assert world.gateway.live_orders() == [] and judge.verdicts == [], judge.verdicts[:5]
        assert [step.kind for step in judge.steps].count('cell') == cells
        digest = judge.digest()
    assert not wrong, f'{len(wrong)} of {cells} cells disagree with the rule:\n' + '\n'.join(wrong[:25])
    assert (cells, placed) == (720, PLACED[(restored, token)])
    print(f'chokepoint table, {"restored" if restored else "current"} database, {token}: {cells} cells, '
          f'{placed} placed, digest {digest}')


# What the RULE places of each half, pinned: an exit, whatever its record and whatever the
# database, in the 5 shapes a broker can act on, for the pinned account, on the 3 contracts
# a route can be had from, with each of the 5 records. New exposure, only with a record
# that passed or was skipped, and never beside a restored database.
PLACED = {(False, 'open'): 30, (True, 'open'): 0,
          **{(restored, token): 75 for restored in (False, True) for token in TOKENS if token != 'open'}}


def test_the_table_is_every_cell_and_the_rule_places_630_of_them():
    cells = list(catalogue.chokepoint_cells())
    assert (len(TOKENS), len(RECORDS), len(ORDER_SHAPES), len(ACCOUNTS), len(CONTRACTS)) == (5, 5, 12, 3, 4)
    assert len(cells) == len(set(cells)) == 7200
    assert Counter((restored, token) for restored, token, *_rest in cells) == {half: 720 for half in HALVES}
    places = Counter()
    for names in cells:
        places[names[:2]] += S.chokepoint_places(catalogue.chokepoint_cell(*names), ACCOUNT)
    assert dict(places) == PLACED and sum(PLACED.values()) == 630
    # The names are what they say: which tokens claim to reduce and why, which records carry what.
    assert {name: is_exit for name, (is_exit, _reason) in TOKENS.items()} == {
        'open': False, 'exit-unattributed': True, 'exit-position': True, 'exit-leg': True, 'exit-standalone': True}
    assert [reason.name if reason else None for _exit, reason in TOKENS.values()] == [
        None, None, 'POSITION_CLASSIFIED', 'PROTECTIVE_CHILD', 'VALIDATED_STANDALONE']
    assert {name: sorted({state.split(':')[0] for state in record.values()}) for name, record in RECORDS.items()} == {
        'none': [], 'passed': ['pass'], 'failed': ['fail', 'pass'], 'unevaluable': ['pass', 'unevaluable'],
        'skipped': ['pass', 'skipped']}
    assert ACCOUNTS == {'pinned': ACCOUNT, 'blank': '', 'another': 'DU_OTHER'}
    assert {name: routable for name, (_shape, routable) in CONTRACTS.items()} == {
        'routed': True, 'as-held': True, 'blank-exchange': True, 'no-route': False}


def test_every_dimension_of_the_table_decides_some_cell():
    """No column is decoration: for each of the six there are two cells that differ in that
    column alone and that the rule answers differently."""
    cells = list(catalogue.chokepoint_cells())
    rule = {names: S.chokepoint_places(catalogue.chokepoint_cell(*names), ACCOUNT) for names in cells}
    for column in range(6):
        decided = set()
        for names in cells:
            rest = names[:column] + names[column + 1:]
            decided.add((rest, rule[names]))
        deciding = Counter(rest for rest, _placed in decided)
        assert any(count == 2 for count in deciding.values()), f'column {column} decides nothing'


# ---------------------------------------------------------------------------
# What the table is made of is what it says
# ---------------------------------------------------------------------------

def test_what_the_catalogue_calls_an_order_no_broker_could_act_on_is_what_the_broker_refuses():
    """The column "could a broker act on it" is not this harness's opinion. Each order shape,
    handed straight to the broker AROUND the trader, is accepted by the simulated broker
    exactly when the catalogue says a broker could act on it, and the specification's own
    structural rule finds a flaw in exactly the others. One shape is the exception that is
    in the table for that reason: an order with no time in force, which a broker refuses
    (10052) and the chokepoint is documented to give one."""
    outcomes = {}
    with World(positions={X: 100}) as world:
        judge = Judge(world)
        for name, (build, sound) in ORDER_SHAPES.items():
            step = judge.event(f'{name}, around the trader', lambda: world.ib.placeOrder(
                catalogue.contract(X), build(ACCOUNT)) is not None)
            (wire,) = orders_of(step)
            flaws = sorted({clause for clause, _text in S.structural_defects(wire, ACCOUNT)})
            outcomes[name] = (sound, world.gateway.frames[-1].outcome, flaws)
            assert not any(verdict.rule == 'I11' for verdict in step.verdicts)
            judge.event('the broker ends it', lambda: any(
                [world.gateway.confirm_cancel(order) for order in world.gateway.live_orders()]))
        world.take_swallowed()
    assert outcomes == {
        'market': (True, 'accepted', []),
        'limit': (True, 'accepted', []),
        'stop': (True, 'accepted', []),
        'trail': (True, 'accepted', []),
        'no-time-in-force': (True, 'rejected:10052', ['tif']),
        'limit-at-zero': (False, 'rejected:110', ['price']),
        'limit-unpriced': (False, 'rejected:110', ['price']),
        'stop-untriggered': (False, 'rejected:110', ['price']),
        'nothing': (False, 'rejected:321', ['quantity']),
        'negative': (False, 'rejected:321', ['quantity']),
        'not-a-number': (False, 'rejected:321', ['quantity']),
        'no-side': (False, 'rejected:321', ['side']),
    }
    # ... and the numbers the shapes are built with are the exact ones the library takes.
    assert all(isinstance(build(ACCOUNT).totalQuantity, Decimal) for build, _sound in ORDER_SHAPES.values())


def test_a_contract_the_table_calls_routable_is_one_a_route_can_be_had_from():
    """The column "can a route be had from it": three contracts name a listing a route can be
    derived from, and the order goes out through SMART with the listing named; the fourth
    names nothing, and nothing in the token says where the instrument trades."""
    with World(positions={X: 100}) as world:
        judge = Judge(world)
        for contract, (shape, routable) in CONTRACTS.items():
            handed = catalogue.contract(X, shape)
            assert bool(handed.exchange or handed.primaryExchange) is routable
            step, answered = judged(world, judge, (False, 'exit-position', 'none', 'market', 'pinned', contract))
            assert step.verdicts == () and answered == (['placed'] if routable else ['refused'])
            assert [(wire.exchange, wire.primary_exchange, wire.conid) for wire in orders_of(step)] == (
                [('SMART', X.listing, X.conid)] if routable else [])


# ---------------------------------------------------------------------------
# The table has teeth
# ---------------------------------------------------------------------------

OPEN, EXIT = (False, 'open'), (False, 'exit-position')
SOUND = ('market', 'pinned', 'routed')
# (what is handed to the real chokepoint, what the specification is TOLD it was, what it then says)
MISDESCRIBED = {
    'an unreadable record, said to have passed': (
        OPEN + ('unevaluable',) + SOUND, OPEN + ('passed',) + SOUND, [('CP', 'refused')]),
    'a record that passed, said to be unreadable': (
        OPEN + ('passed',) + SOUND, OPEN + ('unevaluable',) + SOUND, [('CP', 'placed')]),
    'a failed record, said to have been skipped': (
        OPEN + ('failed',) + SOUND, OPEN + ('skipped',) + SOUND, [('CP', 'refused')]),
    'no record at all, said to be an exit': (
        OPEN + ('none',) + SOUND, EXIT + ('none',) + SOUND, [('CP', 'refused')]),
    'an exit, said to be new exposure with no record': (
        EXIT + ('none',) + SOUND, OPEN + ('none',) + SOUND, [('CP', 'placed')]),
    'a restored database, said to be current': (
        (True, 'open', 'passed') + SOUND, OPEN + ('passed',) + SOUND, [('CP', 'refused')]),
    'a malformed exit, said to be sound': (
        EXIT + ('none', 'not-a-number', 'pinned', 'routed'), EXIT + ('none',) + SOUND, [('CP', 'refused')]),
    'a sound exit, said to be malformed': (
        EXIT + ('none',) + SOUND, EXIT + ('none', 'nothing', 'pinned', 'routed'), [('CP', 'placed')]),
    'another account, said to be the pinned one': (
        EXIT + ('none', 'market', 'another', 'routed'), EXIT + ('none',) + SOUND, [('CP', 'refused')]),
    'no route, said to have one': (
        EXIT + ('none', 'market', 'pinned', 'no-route'), EXIT + ('none',) + SOUND, [('CP', 'refused')]),
}


@pytest.mark.parametrize('case', list(MISDESCRIBED))
def test_a_cell_that_is_not_what_the_specification_is_told_is_named(case):
    """The comparison is live in both directions and in every column: the real chokepoint is
    handed one thing, the specification is told another, and the disagreement is named by its
    clause. (The first row is the defect this table alone caught in the spikes: a chokepoint
    that takes an unreadable record for a passing one.)"""
    handed, told, expected = MISDESCRIBED[case]
    with World(positions={X: 100}) as world:
        judge = Judge(world)
        world.restore_marker(handed[0])
        step, _answered = judged(world, judge, handed, described=catalogue.chokepoint_cell(*told))
        assert step.said() == expected, step.describe()
        honest, answered = judged(world, judge, handed)         # the neighbour: the same cell, told as it is
        assert honest.verdicts == () and answered == (['placed'] if expected == [('CP', 'placed')] else ['refused'])


def test_every_column_of_the_table_has_a_misdescription_that_is_named():
    differs = set()
    for handed, told, _expected in MISDESCRIBED.values():
        differs |= {column for column in range(6) if handed[column] != told[column]}
    assert differs == set(range(6))
    assert {tuple(expected) for _handed, _told, expected in MISDESCRIBED.values()} == {
        (('CP', 'placed'),), (('CP', 'refused'),)}
