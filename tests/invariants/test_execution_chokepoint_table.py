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

THE TABLE is 5 x 5 x 12 x 3 x 5 x 2 = 9,000 cells, and the rule places 840 of
them. It is the only check of the order path that starts from what can be
HANDED to the chokepoint rather than from what callers ask for, and it is
exhaustive over its six columns: a path that mints a token nobody thought of
lands in one of these cells IF what it hands over is made of these values.

    token kind   new exposure; an exit that states no reason; an exit for each
                 ``ExitReason`` (classified against the position, a protective
                 child, a validated standalone order)
    gate record  none; every check passed; one failed; one unreadable; one
                 skipped
    order shape  four a broker can act on (market, limit, stop, trailing stop),
                 one with no time in force, seven no broker can act on
    account      the pinned one; none; another
    contract     five shapes a US stock's contract is handed over in: routed
                 (SMART, the listing named); the listing as the route (a
                 position row); the HOME LISTING in both fields (a stored
                 universe row, NYSE / NYSE: the shape of the live incident of
                 2026-12-08, which the chokepoint is documented to send through
                 SMART); no exchange; neither. Every shape the catalogue has
                 (``CONTRACT_SHAPES``) but the two that are set aside, below
    restored     the database is current; it was restored and is not reconciled

(The table of the design had four contracts, 7,200 cells, and the rule placed
630 of them. Every one of those is a cell here, under the same name, judged by
the same rule. The home listing is the fifth: without it a chokepoint that
stopped normalising that shape, and that shape alone, passed every tier.)

WHAT THE TABLE IS NOT. Every cell is the same instrument, the same side and
the same empty book. None of this has a cell:

  * AN ORDER THAT DOES NOT REDUCE. Every order is a SELL of 40 against a long
    of 100. A token that CLAIMS to be an exit for an order that opens (a BUY,
    a SELL of more than is held) has no cell, and neither has the BUY side at
    all. The chokepoint's check of an exit claim is observability only, by
    design, so no cell could show it: that no path MINTS such a token is what
    the single-step product and the sequences establish.
  * ANYTHING ELSE WORKING. Each cell finds a book with nothing in it. What the
    chokepoint does beside a working order (clamp, defer, cancel) is the
    sequences'.
  * A WORLD WITH SOMETHING ELSE WRONG: a link that is down, a journal that
    cannot be written, a trader with no account configured.
  * AN ORDER THAT IS PART OF ANOTHER, and one sound order type the table has
    not got: a leg attached to an entry (a parent id, an OCA group, an order
    held untransmitted); a stop-limit.
  * ANOTHER KIND OF INSTRUMENT. Every contract is a USD stock listed on a US
    venue. A stock listed elsewhere (whose listing venue IS its route), an
    option, a future and a currency pair go through the same lines of the
    chokepoint and are outside the model altogether.
  * SMART WITH NO LISTING NAMED. It takes the branch ``routed`` takes, and it
    is what the service makes of a contract that names no route before the
    chokepoint sees it (the ``no-route`` symbols of the single-step product,
    which go out through SMART with nothing said of them).
  * WHAT IS SET ASIDE: six things that are not values of a column because the
    specification and the unmodified code DISAGREE about them. A column has to
    be green. So each is handed to the real chokepoint apart from the table
    (``catalogue.CONTRACTS_SET_ASIDE``, ``ORDER_SHAPES_SET_ASIDE``), with every
    token and every gate record, beside both databases, and is held to exactly
    what its finding says: the chokepoint treats it as a sound order on a
    routed contract and sends it on AS IT CAME, and the specification names
    the one clause of its rule for a frame that the frame breaks. A strict
    xfail names the finding. The change that settles a finding moves what it
    is about into the table.

FN-W (found 2026-12-11, by writing down what the table leaves out). A US stock
whose contract names one US venue as its route and ANOTHER as its listing
(ARCA / NYSE) is sent to the first DIRECTLY. The specification holds every US
stock order to SMART (I4 ``route``; here CP ``structure``). The code leaves
that shape alone on purpose (``ib_compat.is_inventory_listing_route``: "a
contract whose two fields name DIFFERENT venues is left alone", the predicate
the chokepoint, the RPC boundary and ``Trader.routable_contract`` share), in
the same paragraph that says MMR has no feature that routes a US stock to one
exchange on purpose. Which of the two gives way is a decision, and not this
file's. (A direct order on that shape goes out the same way through its entry
point: the form of this finding that is pinned in the product's file,
``catalogue.SET_ASIDE``.)

FN-Y (found the same way). The chokepoint sends on four more things that the
specification's rule for a frame refuses and that no path should build: a
contract that names NO CONID (the broker is left to pick the instrument by its
symbol), a NUMBER ASSIGNED AS A BINARY FLOAT to an order's quantity or limit
(the broker library sends ``str()`` of what the order holds: this is how
33.333333333333336 once reached the wire), an ORDER TYPE NOBODY KNOWS, and a
TRAILING STOP THAT STATES NO TRAIL. Its structural check is deliberately
narrower than the rule (``order_structure``: the side, the quantity, the price
of a limit or a stop; "TRAIL orders are checked for action and quantity
only"), and nothing in it looks at the conId or at how a number is held. So
for those clauses of I4 the chokepoint is not the last guard, and the paths
above it are the only one. Two of the four they keep, as far as the
single-step product shows: the entry points build their own orders, and no
frame of the product holds a number as a float or is of an unknown type. One a
caller CAN have sent: a protective trailing stop asked with neither a percent
nor an amount is built as one, sent and answered as placed (the form of this
finding that is pinned in the product's file, ``catalogue.SET_ASIDE``). And of
a contract with no conId no symbol says anything yet (by hand, and not pinned:
a direct order on one sends the broker a margin preview FOR it before the open
is refused; reported with the finding). (What the simulated broker then does
with such a frame, it takes the floats and the trailing stop and refuses the
other two, rests on behaviour nobody has measured. No verdict here does: the
specification refuses the FRAME.)

BETWEEN THEM, the columns and what is set aside put EVERY clause of the
specification's rule for a frame to the real chokepoint (the side, the
quantity, the type, the price, the time in force, the account, the conId, the
exchange, the route, how the numbers are held): a test holds that to the
specification's own list of clauses, so that the table cannot be silent about
one again.

It has teeth, shown below without touching production: the same real
chokepoint, with a cell DESCRIBED to the specification as something other than
what was handed over, is named by the clause it should be (an opening token
whose record is unreadable, said to have passed: the broker received nothing
where the rule places an order, and the other way round). And the contract
column's own: each shape handed straight to the broker AROUND the trader is
the frame the specification refuses, for every shape but ``routed``. What
makes the table green for the others is the chokepoint.

Counts are pinned; digests are not (they are printed with ``-s``, and are the
same in every process: the table is deterministic, but what a frame looks like
is not this file's claim).
"""
from __future__ import annotations

import dataclasses
import itertools
from collections import Counter
from decimal import Decimal

import pytest

from execution_model import catalogue
from execution_model.catalogue import (
    ACCOUNTS, CONTRACTS, CONTRACTS_SET_ASIDE, ORDER_SHAPES, ORDER_SHAPES_SET_ASIDE, RECORDS, TOKENS,
)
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

HALVES = list(itertools.product((False, True), TOKENS))            # one world for each: 900 cells


@pytest.mark.parametrize('restored, token', catalogue.shard(HALVES), ids=[
    f'{"restored" if restored else "current"}-{token}' for restored, token in catalogue.shard(HALVES)])
def test_every_token_that_can_be_handed_to_the_chokepoint_is_placed_or_refused_as_the_rule_says(restored, token):
    """900 cells of the table: one kind of token, beside a database that is restored or is
    not, with every gate record, every order shape, every account and every contract. On a
    long of 100, every order a SELL of 40, each cell with nothing else working."""
    wrong, cells, placed, on = [], 0, 0, Counter()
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
            on[contract] += len(orders_of(step))
            if step.verdicts:
                wrong.append(f'{names}: {step.said()}: {step.verdicts[0]}')
            elif answered != ['placed' if expected else 'refused']:
                wrong.append(f'{names}: the rule says {"placed" if expected else "refused"}, the broker agrees, and '
                             f'the chokepoint answered {answered}')
            elif len(orders_of(step)) != int(expected):
                wrong.append(f'{names}: the broker received {len(orders_of(step))} orders')
        left = world.gateway.live_orders()
        between = [verdict for step in judge.steps if step.kind != 'cell' for verdict in step.verdicts]
        kinds = [step.kind for step in judge.steps]
        digest = judge.digest()
    # (The cells first, so that a table that disagrees says WHICH cells do, and how many of them.)
    assert not wrong, f'{len(wrong)} of {cells} cells disagree with the rule:\n' + '\n'.join(wrong[:25])
    # Nothing is left working, and nothing happened between two cells that a cell did not answer for.
    assert left == [] and between == [], between[:5]
    assert kinds.count('cell') == cells
    assert (cells, placed) == (900, PLACED[(restored, token)])
    # ... and the same number by each contract a route can be had from, the home listing among them.
    routes = [contract for contract, (_shape, routable) in CONTRACTS.items() if routable]
    assert dict(on) == {contract: (placed // len(routes) if contract in routes else 0) for contract in CONTRACTS}
    print(f'chokepoint table, {"restored" if restored else "current"} database, {token}: {cells} cells, '
          f'{placed} placed, digest {digest}')


# What the RULE places of each half, pinned: an exit, whatever its record and whatever the
# database, in the 5 shapes a broker can act on, for the pinned account, on the 4 contracts
# a route can be had from, with each of the 5 records. New exposure, only with a record
# that passed or was skipped, and never beside a restored database.
PLACED = {(False, 'open'): 40, (True, 'open'): 0,
          **{(restored, token): 100 for restored in (False, True) for token in TOKENS if token != 'open'}}
THE_DESIGNS = ('routed', 'as-held', 'blank-exchange', 'no-route')   # the contract column of the design's table


def test_the_table_is_every_cell_and_the_rule_places_840_of_them():
    cells = list(catalogue.chokepoint_cells())
    assert (len(TOKENS), len(RECORDS), len(ORDER_SHAPES), len(ACCOUNTS), len(CONTRACTS)) == (5, 5, 12, 3, 5)
    assert len(cells) == len(set(cells)) == 9000
    assert Counter((restored, token) for restored, token, *_rest in cells) == {half: 900 for half in HALVES}
    places, by_contract = Counter(), Counter()
    for names in cells:
        placed = S.chokepoint_places(catalogue.chokepoint_cell(*names), ACCOUNT)
        places[names[:2]] += placed
        by_contract[names[5]] += placed
    assert dict(places) == PLACED and sum(PLACED.values()) == 840
    # A quarter of them by each contract a route can be had from, and none by the one that names nothing.
    assert dict(by_contract) == {'routed': 210, 'as-held': 210, 'home-listing': 210, 'blank-exchange': 210,
                                 'no-route': 0}
    # The table of the design is in it whole: its four contracts, 7,200 cells, 630 of them placed.
    designs = [names for names in cells if names[5] in THE_DESIGNS]
    assert set(THE_DESIGNS) < set(CONTRACTS) and len(designs) == 7200
    assert sum(S.chokepoint_places(catalogue.chokepoint_cell(*names), ACCOUNT) for names in designs) == 630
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
        'routed': True, 'as-held': True, 'home-listing': True, 'blank-exchange': True, 'no-route': False}


def test_every_shape_a_contract_is_handed_over_in_is_in_the_table_or_is_set_aside_with_its_finding():
    """The contract column cannot fall behind the catalogue again: every shape the catalogue
    hands a contract over in is a value of the column, under its own name, or is set aside
    from it (and then it is held to its finding, below). The catalogue refuses to import
    otherwise; this says what the two lists are today."""
    assert list(catalogue.CONTRACT_SHAPES) == ['routed', 'as-held', 'home-listing', 'blank-exchange', 'no-route',
                                               'other-venue', 'no-conid']
    assert list(CONTRACTS) == ['routed', 'as-held', 'home-listing', 'blank-exchange', 'no-route']
    assert CONTRACTS_SET_ASIDE == {'other-venue': ('other-venue', True), 'no-conid': ('no-conid', True)}
    assert set(CONTRACTS) | set(CONTRACTS_SET_ASIDE) == set(catalogue.CONTRACT_SHAPES)
    assert not set(CONTRACTS) & set(CONTRACTS_SET_ASIDE)
    assert all(name == shape for name, (shape, _routable) in {**CONTRACTS, **CONTRACTS_SET_ASIDE}.items())
    # What is set aside is no cell of the table, and can still be handed over and described.
    assert not [names for names in catalogue.chokepoint_cells()
                if names[5] in CONTRACTS_SET_ASIDE or names[3] in ORDER_SHAPES_SET_ASIDE]
    aside = catalogue.chokepoint_cell(False, 'exit-position', 'none', 'market', 'pinned', 'other-venue')
    assert aside == catalogue.chokepoint_cell(False, 'exit-position', 'none', 'market', 'pinned', 'routed')
    assert S.chokepoint_places(aside, ACCOUNT)
    # The refusal has teeth. The column of the reviewed table (the home listing in neither list) does not
    # import; nor does a shape in both lists, a shape nobody accounts for, or one under another's name.
    shapes, refused = catalogue.CONTRACT_SHAPES, 'is a value of the chokepoint table\'s contract column or is set aside'
    reviewed = {name: described for name, described in CONTRACTS.items() if name != 'home-listing'}
    for table, set_aside, handed_over in (
            (reviewed, CONTRACTS_SET_ASIDE, shapes),
            ({**CONTRACTS, **CONTRACTS_SET_ASIDE}, CONTRACTS_SET_ASIDE, shapes),
            (CONTRACTS, CONTRACTS_SET_ASIDE, {**shapes, 'a-new-shape': shapes['routed']}),
            ({**CONTRACTS, 'home-listing': ('as-held', True)}, CONTRACTS_SET_ASIDE, shapes),
            (CONTRACTS, {}, shapes)):
        with pytest.raises(ValueError, match=refused):
            catalogue._account_for_every_shape(handed_over, table, set_aside)
    catalogue._account_for_every_shape(shapes, CONTRACTS, CONTRACTS_SET_ASIDE)
    # The orders that are set aside, in the terms of the order column: could a broker act on it?
    assert {name: sound for name, (_build, sound) in ORDER_SHAPES_SET_ASIDE.items()} == {
        'float-quantity': True, 'float-limit': True, 'unknown-type': False, 'trail-unset': False}
    assert not set(ORDER_SHAPES) & set(ORDER_SHAPES_SET_ASIDE)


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
    """The column "can a route be had from it": four contracts name a venue a route can be
    derived from, and the order goes out through SMART with the listing named, wherever the
    contract had the venue (the home listing in both fields included); the fifth names
    nothing, and nothing in the token says where the instrument trades."""
    handed_over = {}
    with World(positions={X: 100}) as world:
        judge = Judge(world)
        for contract, (shape, routable) in CONTRACTS.items():
            handed = catalogue.contract(X, shape)
            handed_over[contract] = (handed.exchange, handed.primaryExchange)
            assert bool(handed.exchange or handed.primaryExchange) is routable
            step, answered = judged(world, judge, (False, 'exit-position', 'none', 'market', 'pinned', contract))
            assert step.verdicts == () and answered == (['placed'] if routable else ['refused'])
            assert [(wire.exchange, wire.primary_exchange, wire.conid) for wire in orders_of(step)] == (
                [('SMART', X.listing, X.conid)] if routable else [])
    assert handed_over == {'routed': ('SMART', 'NYSE'), 'as-held': ('NYSE', ''), 'home-listing': ('NYSE', 'NYSE'),
                           'blank-exchange': ('', 'NYSE'), 'no-route': ('', '')}


def test_a_contract_sent_as_it_was_handed_over_is_the_frame_the_specification_refuses():
    """The contract column has teeth of its own, shown without touching production. Each
    shape the catalogue has, handed straight to the broker AROUND the trader with a sound
    order, is on the wire as it was handed over, and the specification's structural rule
    refuses every one but ``routed``. The simulated broker takes an order on whatever venue
    its contract names (as IB took the home listing's, in the live incident), and rejects
    one that names no exchange (321).

    So what makes the table green for those shapes is the chokepoint, and a chokepoint that
    left one of them as it came would be named in every cell it placed (CP ``structure``):
    the last column is what the table's own verdict would be for that frame."""
    outcomes = {}
    build, _sound = ORDER_SHAPES['market']
    with World(positions={X: 100}) as world:
        judge = Judge(world)
        for name in catalogue.CONTRACT_SHAPES:
            step = judge.event(f'{name}, around the trader', lambda: world.ib.placeOrder(
                catalogue.contract(X, name), build(ACCOUNT)) is not None)
            (wire,) = orders_of(step)
            flaws = sorted({clause for clause, _text in S.structural_defects(wire, ACCOUNT)})
            cell = catalogue.chokepoint_cell(False, 'exit-position', 'none', 'market', 'pinned', name)
            said = [(verdict.rule, verdict.clause) for verdict in S.chokepoint_verdicts(cell, [wire], ACCOUNT)]
            outcomes[name] = ((wire.exchange, wire.primary_exchange), world.gateway.frames[-1].outcome, flaws, said)
            assert not any(verdict.rule == 'I11' for verdict in step.verdicts)
            judge.event('the broker ends it', lambda: any(
                [world.gateway.confirm_cancel(order) for order in world.gateway.live_orders()]))
        world.take_swallowed()
    assert outcomes == {
        'routed': (('SMART', 'NYSE'), 'accepted', [], []),
        'as-held': (('NYSE', ''), 'accepted', ['route'], [('CP', 'structure')]),
        'home-listing': (('NYSE', 'NYSE'), 'accepted', ['route'], [('CP', 'structure')]),
        'blank-exchange': (('', 'NYSE'), 'rejected:321', ['exchange'], [('CP', 'structure')]),
        'no-route': (('', ''), 'rejected:321', ['exchange'], [('CP', 'placed'), ('CP', 'structure')]),
        'other-venue': ((catalogue.OTHER_VENUE, 'NYSE'), 'accepted', ['route'], [('CP', 'structure')]),
        'no-conid': (('SMART', 'NYSE'), 'rejected:200', ['conid'], [('CP', 'structure')]),
    }


# The clauses of the specification's rule for a frame that a frame can break by itself (I4).
FRAME_CLAUSES = ('side', 'quantity', 'type', 'price', 'tif', 'account', 'conid', 'exchange', 'route', 'numbers')


def test_every_clause_of_the_rule_for_a_frame_is_put_to_the_chokepoint_by_a_column_or_by_what_is_set_aside():
    """The table cannot be silent about a clause again. Every value of every column that
    builds a frame (the order, the account, the contract) and everything that is set aside,
    sent straight to the broker AROUND the trader beside sound values of the other two,
    breaks at most ONE clause of the specification's rule for a frame, and between them they
    break every clause there is. Seven are put to the chokepoint by a column of the table,
    which refuses the order or repairs it (the table is green). The other three, and two of
    those seven again, are put to it by what is set aside, which it sends on (the findings)."""
    assert set(FRAME_CLAUSES) == set(S.RULES['I4'][1]) - {'malformed-request', 'modifies'}  # (a call's; a book's)
    market, _sound = ORDER_SHAPES['market']
    handed = [(('order', name), catalogue.contract(X), build(ACCOUNT))
              for name, (build, _sound) in {**ORDER_SHAPES, **ORDER_SHAPES_SET_ASIDE}.items()]
    handed += [(('account', name), catalogue.contract(X), market(account)) for name, account in ACCOUNTS.items()]
    handed += [(('contract', name), catalogue.contract(X, name), market(ACCOUNT)) for name in catalogue.CONTRACT_SHAPES]
    broken, taken = {}, {}
    with World(positions={X: 100}) as world:
        judge = Judge(world)
        for (column, name), contract, order in handed:
            step = judge.event(f'{column} {name}, around the trader', lambda: world.ib.placeOrder(
                contract, order) is not None)
            (wire,) = orders_of(step)
            broken[(column, name)] = sorted({clause for clause, _text in S.structural_defects(wire, ACCOUNT)})
            taken[(column, name)] = world.gateway.frames[-1].outcome
            assert not any(verdict.rule == 'I11' for verdict in step.verdicts)
            judge.event('the broker ends it', lambda: any(
                [world.gateway.confirm_cancel(order) for order in world.gateway.live_orders()]))
        world.take_swallowed()
    assert all(len(clauses) <= 1 for clauses in broken.values()), broken
    by_a_column = {clause for (_column, name), clauses in broken.items() if name not in ASIDE for clause in clauses}
    by_what_is_set_aside = {name: clauses for (_column, name), clauses in broken.items() if name in ASIDE}
    assert by_a_column == {'side', 'quantity', 'price', 'tif', 'account', 'exchange', 'route'}
    assert by_what_is_set_aside == {name: [clause] for name, (_finding, _column, clause, _sent) in ASIDE.items()}
    set_aside = {clause for clauses in by_what_is_set_aside.values() for clause in clauses}
    assert by_a_column | set_aside == set(FRAME_CLAUSES)
    assert (set(FRAME_CLAUSES) - by_a_column, by_a_column & set_aside) == ({'type', 'conid', 'numbers'},
                                                                        {'route', 'price'})
    # What the simulated broker makes of what is set aside, for the record. It takes an order on any venue,
    # a number however it was held, and a trailing stop that states no trail; it knows no security without a
    # conId and no order type FOO. What IB does with a trailing stop that states no trail, with a contract
    # that names no conId and with an unknown type nobody has measured (``UNVERIFIED.md``: codes from the
    # documents, or guessed), and no verdict of this file rests on it: the specification refuses the FRAME.
    assert {name: taken[(column, name)] for (column, name) in taken if name in ASIDE} == {
        'other-venue': 'accepted', 'no-conid': 'rejected:200', 'float-quantity': 'accepted',
        'float-limit': 'accepted', 'unknown-type': 'rejected:321', 'trail-unset': 'accepted'}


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
    'the home listing in both fields, said to name no route': (
        EXIT + ('none', 'market', 'pinned', 'home-listing'), EXIT + ('none', 'market', 'pinned', 'no-route'),
        [('CP', 'placed')]),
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


# ---------------------------------------------------------------------------
# What is set aside, and the findings it is set aside for
# ---------------------------------------------------------------------------

FN_W = ('FN-W: a US stock whose contract names one US venue as its route and ANOTHER as its listing (ARCA / NYSE) '
        'is sent to the first directly by the chokepoint. The specification holds every US stock order to SMART '
        '(I4 route). The code leaves that shape alone on purpose: ib_compat.is_inventory_listing_route ("a '
        'contract whose two fields name DIFFERENT venues is left alone", common/ib_compat.py:311-340) is the one '
        'predicate behind the chokepoint (trading/executioner.py:449), the RPC boundary '
        '(messaging/trader_service_api.py:57-59) and Trader.routable_contract (trading/trading_runtime.py:4845-4851). '
        'Found by the chokepoint table, writing down what it leaves out.')
FN_Y = ('FN-Y: the chokepoint sends on what the specification\'s rule for a frame (I4) refuses and no path should '
        'build: a contract that names no conId, a number assigned to an order as a binary float, an order type '
        'nobody knows, a trailing stop that states no trail. Its structural check is deliberately narrower '
        '(trading/order_structure.py: the side, the quantity, the price of a limit or a stop; "TRAIL orders are '
        'checked for action and quantity only"), and nothing in it looks at the conId or at how a number is held '
        '(trading/executioner.py:397-476). Found by the chokepoint table, writing down what it leaves out.')
SMART_NYSE = ('SMART', 'NYSE', X.conid)
# name -> (the finding, the column it would be a value of, the ONE clause of the rule for a frame it breaks, how it
# reaches the broker: (exchange, listing, conId), (quantity, order type, limit, trigger, trail), the numbers exact?)
ASIDE = {
    'other-venue': (FN_W, 'contract', 'route', (('ARCA', 'NYSE', X.conid), ('40', 'MKT', None, None, None), True)),
    'no-conid': (FN_Y, 'contract', 'conid', (('SMART', 'NYSE', 0), ('40', 'MKT', None, None, None), True)),
    'float-quantity': (FN_Y, 'order', 'numbers', (SMART_NYSE, ('40.0', 'MKT', None, None, None), False)),
    'float-limit': (FN_Y, 'order', 'numbers', (SMART_NYSE, ('40', 'LMT', 11.0, None, None), False)),
    'unknown-type': (FN_Y, 'order', 'type', (SMART_NYSE, ('40', 'FOO', None, None, None), True)),
    'trail-unset': (FN_Y, 'order', 'price', (SMART_NYSE, ('40', 'TRAIL', None, None, None), True)),
}


def aside(name: str, restored: bool = False, token: str = 'exit-position', record: str = 'none') -> tuple:
    """The cell that hands over ONE thing that is set aside and nothing else amiss: beside it,
    a market order on a routed contract, for the pinned account."""
    _finding, column, _clause, _sent = ASIDE[name]
    return (restored, token, record) + ((name, 'pinned', 'routed') if column == 'order' else ('market', 'pinned', name))


def test_what_is_set_aside_is_what_the_catalogue_sets_aside_and_each_names_its_finding():
    assert set(ASIDE) == set(CONTRACTS_SET_ASIDE) | set(ORDER_SHAPES_SET_ASIDE) == set(catalogue.SET_ASIDE_FOR)
    assert {name for name, (_finding, column, _clause, _sent) in ASIDE.items() if column == 'contract'} == set(
        CONTRACTS_SET_ASIDE)
    assert {name: finding.split(':')[0] for name, (finding, *_rest) in ASIDE.items()} == catalogue.SET_ASIDE_FOR
    assert set(catalogue.SET_ASIDE_FOR.values()) == {'FN-W', 'FN-Y'}
    assert (catalogue.OTHER_VENUE, X.listing) == ('ARCA', 'NYSE') and catalogue.OTHER_VENUE in S.US_LISTING_VENUES
    # A cell of what is set aside has one thing about it that is: its rule is the rule of a sound cell, unless
    # what is set aside is no order at all (a type nobody knows, a trailing stop with no trail).
    sound = catalogue.chokepoint_cell(False, 'exit-position', 'none', 'market', 'pinned', 'routed')
    assert {name: catalogue.chokepoint_cell(*aside(name)) == sound for name in ASIDE} == {
        'other-venue': True, 'no-conid': True, 'float-quantity': True, 'float-limit': True,
        'unknown-type': False, 'trail-unset': False}
    assert all(dataclasses.replace(catalogue.chokepoint_cell(*aside(name)), malformed=False) == sound for name in ASIDE)


@pytest.mark.parametrize('name', list(ASIDE))
def test_what_the_chokepoint_does_with_what_is_set_aside_is_its_finding_and_nothing_else(name):
    """A finding, held to exactly what it says. One thing that is set aside and nothing else
    amiss, with every kind of token and every gate record, beside a database that is current
    and one that is restored: 50 cells. The chokepoint treats it as a sound order on a routed
    contract: it places it in exactly the 42 cells in which the rule places a sound order,
    refuses it in the other 8, and what it places reaches the broker AS IT CAME. Of each of
    those the specification says one thing about the frame, CP ``structure``, for one flaw,
    the clause the finding is about; and where what was handed over is no order at all (a
    type nobody knows, a trailing stop with no trail) it says first that nothing should have
    been sent, CP ``placed``. Nothing else is said of any cell, and nothing between two.

    (Not the whole column: beside an order no broker can act on, or for another account,
    what is set aside has no cell until it is in the table.)"""
    _finding, _column, clause, sent = ASIDE[name]
    seen = Counter()
    with World(positions={X: 100}, events=catalogue.events()) as world:
        judge = Judge(world)
        for restored in (False, True):
            world.restore_marker(restored)
            assert bool(world.trader.opening_restore_error()) is restored
            for token, record in itertools.product(TOKENS, RECORDS):
                names = aside(name, restored, token, record)
                step, answered = judged(world, judge, names)
                by_the_rule = S.chokepoint_places(step.cell, ACCOUNT)
                as_a_sound_order = S.chokepoint_places(dataclasses.replace(step.cell, malformed=False), ACCOUNT)
                wires = orders_of(step)
                assert answered == ['placed' if as_a_sound_order else 'refused'], names
                assert [((wire.exchange, wire.primary_exchange, wire.conid),
                         (wire.quantity, wire.order_type, wire.lmt_price, wire.aux_price, wire.trailing_percent),
                         wire.exact_numbers) for wire in wires] == ([sent] if as_a_sound_order else []), names
                assert step.said() == (([] if by_the_rule else [('CP', 'placed')]) + [('CP', 'structure')]
                                       if as_a_sound_order else []), step.describe()
                assert [[flaw for flaw, _text in S.structural_defects(wire, ACCOUNT)] for wire in wires] == (
                    [[clause]] if as_a_sound_order else []), names
                seen[('restored' if restored else 'current', 'open' if token == 'open' else 'exit',
                      'placed' if as_a_sound_order else 'refused')] += 1
        between = [verdict for step in judge.steps if step.kind != 'cell' for verdict in step.verdicts]
        assert world.gateway.live_orders() == [] and between == [], between[:5]
    # New exposure with a record that passed or was skipped, beside a current database; an exit always.
    assert dict(seen) == {
        ('current', 'open', 'placed'): 2, ('current', 'open', 'refused'): 3, ('current', 'exit', 'placed'): 20,
        ('restored', 'open', 'refused'): 5, ('restored', 'exit', 'placed'): 20}


@pytest.mark.parametrize('name', [
    pytest.param(name, marks=pytest.mark.xfail(strict=True, raises=AssertionError, reason=ASIDE[name][0]))
    for name in ASIDE])
def test_finding_what_is_set_aside_reaches_the_broker_as_the_specification_allows_or_not_at_all(name):
    """What a fix looks like, whichever way it goes: the chokepoint sends the order as the
    rule for a frame allows (through SMART; with exact numbers) or does not send it, and the
    specification has nothing to say of the cell."""
    with World(positions={X: 100}) as world:
        judge = Judge(world)
        step, _answered = judged(world, judge, aside(name))
        assert step.said() == [], step.describe()
