"""THE PLACEMENT CHOKEPOINT, AS A DECISION TABLE.

Every order MMR sends, whoever asked for it, is handed to ONE function:
``TradeExecutioner.subscribe_place_order_direct``. What it is handed is a token
(``ApprovedOrder``), and a token only proves that somebody minted one. So what
the function does with EVERY token that can be made is a safety property by
itself, whatever the paths above it build today:

    for every cell of
        token kind  x  gate record  x  order shape  x  account  x  contract  x  restored database
    the broker receives an order if and only if the rule says so, and the order
    it receives is THE ORDER THAT WAS HANDED OVER: the frame, field for field,
    but for the two things the chokepoint is documented to repair, and at the
    broker to trade as it was handed over.

THE RULE is restated in the specification (``execution_spec.chokepoint_places``),
from the documents and not from the code:

  * a malformed order is not an order, exits included;
  * an order goes to the pinned account or nowhere;
  * it goes by a route, or not at all;
  * new exposure needs a gate record with nothing failed and nothing
    unreadable, and never passes a restored database;
  * an exit needs none of that.

THE TWO REPAIRS are the documents' too (CLAUDE.md: "Every order states a time
in force"; "A US stock whose route is its listing exchange goes out through
SMART"; "Blank-exchange contracts get IB 321"). An order that states no time in
force is given DAY ("the chokepoint fills a missing one"). And a US stock whose
contract has its route where a broker record has it (the listing as the route;
the listing in both fields; no exchange, and the listing named) goes out
through SMART with the listing named. Nothing else about an order is the
chokepoint's to change in a cell of this table. (Beside another working order
it may clamp a reduction, and inside an order intent it gives the order its id
and stamps its reference: no cell has either. See WHAT THE TABLE IS NOT.)

WHAT RUNS. The real chokepoint, in the real trader_service process the model
boots (``Trader.connect()``), above the real ib_async client, with the
simulated broker on the far side of the socket. A cell is run by
``catalogue.run_chokepoint_cell``, in two steps, and both are judged:

  1. The chokepoint is handed what the cell names, and the cell is judged
     (``Judge.cell``) WITH WHAT IT PLACED STILL AT THE BROKER. What the broker
     RECEIVED is compared with the rule (``chokepoint_verdicts``: CP), and every
     frame it received is held to the specification's structural rule. Whatever
     else happened while the cell ran is a verdict too: an exception that was
     swallowed (I11), a cancel nobody asked for (I8), and a book outside the
     envelope (I2), which is taken over a book that HAS the cell's order in it.
     Every order of the table reduces what is held, so an order that arrives
     as it was handed over is inside the envelope; one that arrives on the
     other side, or for more than is held, is outside it.
  2. The BROKER ends what was placed (its own doing, and nobody's cancel), so
     that the next cell finds a book with nothing working. That is a broker
     event, and it is judged as every event is.

And then THIS FILE compares what the broker has with the order that was handed
over (``HANDED_OVER``: stated here, literally, and not read off what the
catalogue built). The frame: every field of one that the specification knows,
but the number the order went out under. And the order as the broker holds it
while the cell is judged (``working``): transmitted and acknowledged, nothing
of it filled, nobody having asked for it back, one of no group and attached to
no entry. (A frame as the specification reads one does not say that an order
was held back from the market, or that it is one of a group. The book does.)
The envelope alone would not do: it is silent about an order that is altered
and still reduces (sixty for forty, a market order for a limit, DAY for GTC),
and about one that cannot trade at all. Nothing here reads what the chokepoint
logged or what its refusal said.

THE TABLE is 5 x 5 x 13 x 3 x 5 x 2 = 9,750 cells, and the rule places 840 of
them. It is the only check of the order path that starts from what can be
HANDED to the chokepoint rather than from what callers ask for, and it is
exhaustive over its six columns: a path that mints a token nobody thought of
lands in one of these cells IF what it hands over is made of these values.

    token kind   new exposure; an exit that states no reason; an exit for each
                 ``ExitReason`` (classified against the position, a protective
                 child, a validated standalone order)
    gate record  none; every check passed; one failed; one unreadable; one
                 skipped. Every state a check is documented to be in; a check
                 in any other state is set aside, below
    order shape  four a broker can act on (market, limit, stop, trailing stop),
                 one with no time in force, eight no broker can act on (the
                 eighth since 2026-12-22: a trailing stop that states no trail)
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
    the single-step product and the sequences establish. (What the chokepoint
    does with one is shown once, below, where it stands in for the order of a
    cell: it places it, and the table names it twice.)
  * ANYTHING ELSE WORKING. Each cell finds a book with nothing in it. What the
    chokepoint does beside a working order (clamp, defer, cancel) is the
    sequences'.
  * AN ORDER INTENT. Every path of production reaches the chokepoint inside
    one (``Trader._run_order_intent``). The table hands its tokens over
    outside one, a state production never has, and so in no cell does the
    chokepoint's own reservation do anything (``Trader.reserve_broker_order``
    returns at once): it allocates no order id (the catalogue gives each
    order one before it is handed over), stamps no reference with an intent
    (every order goes out under the reference it came with, which is none),
    and writes nothing to the server's order journal. What an order is
    stamped with, that one intent reaches the broker once, and what the
    journal then says of it are the single-step product's and the sequences'.
  * WHAT AN ORDER CARRIES THAT THE SPECIFICATION DOES NOT READ. "The order
    that was handed over" is compared in the fields of the specification's
    frame and of its order at the broker, and in no others: the
    outside-regular-hours attribute, a good-till date, an algorithm and
    whatever else a broker's order has are not compared, and a chokepoint that
    changed one of them is not seen here. Nor is the audit row a cell writes:
    it is on the cell's record and is not judged (the judge says why).
  * A WORLD WITH SOMETHING ELSE WRONG: a link that is down, a journal that
    cannot be written, a trader with no account configured.
  * AN ORDER THAT IS PART OF ANOTHER, and one sound order type the table has
    not got: a leg attached to an entry (a parent id, an OCA group, an order
    held untransmitted); a stop-limit.
  * ANOTHER KIND OF INSTRUMENT. Every contract is a USD stock listed on a US
    venue. A stock listed elsewhere (whose listing venue IS its route), an
    option, a future and a currency pair go through the same lines of the
    chokepoint and are outside the model altogether.
  * SMART WITH NO LISTING NAMED, as what is HANDED OVER. It takes the branch
    ``routed`` takes, and it is what the service makes of a contract that
    names no route before the chokepoint sees it (the ``no-route`` symbols of
    the single-step product, which go out through SMART with nothing said of
    them). (As what is SENT it is seen. Of a contract handed over with the
    listing as its route the chokepoint is documented to send SMART with that
    listing NAMED, and every cell on a position row whose order went out
    through SMART with no listing says that it is not what was handed over.)
  * WHAT IS SET ASIDE: nine things that are not values of a column because the
    specification and the unmodified code DISAGREE about them. A column has to
    be green. So each is handed to the real chokepoint apart from the table
    (``catalogue.CONTRACTS_SET_ASIDE``, ``ORDER_SHAPES_SET_ASIDE``,
    ``RECORDS_SET_ASIDE``), beside both databases, and is held to exactly what
    its finding says. Six are orders and contracts, each with every token and
    every gate record: the chokepoint treats it as a sound order on a routed
    contract and sends it on AS IT CAME (the whole frame is compared, as in
    the table), and the specification names the one clause of its rule for a
    frame that the frame breaks. Three are gate records, each with every
    token: the chokepoint takes it for a record that passed, and the
    specification's rule refuses the new exposure it then places. A strict
    xfail names each finding. The change that settles a finding moves what it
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

FN-Y (found the same way). The chokepoint sends on three more things that the
specification's rule for a frame refuses and that no path should build: a
contract that names NO CONID (the broker is left to pick the instrument by its
symbol), a NUMBER ASSIGNED AS A BINARY FLOAT to an order's quantity or limit
(the broker library sends ``str()`` of what the order holds: this is how
33.333333333333336 once reached the wire), and an ORDER TYPE NOBODY KNOWS.
Its structural check is deliberately narrower than the rule
(``order_structure``: the side, the quantity, the price of a limit or a stop,
the trail of a trailing order), and nothing in it looks at the conId or at how
a number is held. So
for those clauses of I4 the chokepoint is not the last guard, and the paths
above it are the only one. Two of the three they keep, as far as the
single-step product shows: the entry points build their own orders, and no
frame of the product holds a number as a float or is of an unknown type. And of
a contract with no conId no symbol says anything yet (by hand, and not pinned:
a direct order on one sends the broker a margin preview FOR it before the open
is refused; reported with the finding). (What the simulated broker then does
with such a frame, it takes the floats and refuses the other two, rests on
behaviour nobody has measured. No verdict here does: the specification
refuses the FRAME.)

(There was a fourth until 2026-12-22: a TRAILING STOP THAT STATES NO TRAIL.
The structural check did not ask a trailing order for its trail ("TRAIL
orders are checked for action and quantity only"), and a caller could have
sent one: a protective trailing stop asked with neither a percent nor an
amount was built as one, sent and answered as placed. What IB does with it
was measured on the paper gateway on 2026-12-21: it rejects it (321, "You
must enter a Trailing Amount for TRAIL Order"), after the exits it was to
replace have been cancelled. The owner's answer of 2026-12-22 is that the
chokepoint refuses it. It is a value of the order column now
(``trail-unset``: every cell of it is refused, and the table holds each),
and the caller's form of it is a symbol of the product
(``malformed.protect.no-trail``). The simulated broker still takes such a
frame when it is sent AROUND the trader: ``UNVERIFIED.md`` says so.)

FN-AA (found 2026-12-11 by the second review of this table, with the table's
own helper; the id is provisional). The chokepoint's check of an opening
token's gate record is a DENYLIST of two words: a record that holds a check in
the state ``fail`` or ``unevaluable`` is refused, and new exposure is placed on
every other (``trading/gate_evidence.py:84-92``). The specification's rule is
an ALLOWLIST: every check passed or was skipped (``chokepoint_places``). They
agree on the four states a check is documented to be in, which are the table's
column, and disagree on every other: a state nobody declared
(``error:whatif-raised``), no state at all, the word for a failed check in
capitals. No path writes one today (the risk gate and the margin check write
the four words and no others: ``trading/risk_gate.py``,
``trading_runtime.py:3155-3190``), so no order has gone out on one. But a
check that is added tomorrow in a fifth state is taken for one that passed,
without a line changing at the chokepoint: the defect this table alone caught
in the spikes (an unreadable record taken for a passing one), standing for
every word but two. Which side gives way is a decision: the design's sentence,
"a record with nothing failed and nothing unreadable", reads either way.

BETWEEN THEM, the columns and what is set aside put EVERY clause of the
specification's rule for a frame to the real chokepoint (the side, the
quantity, the type, the price, the time in force, the account, the conId, the
exchange, the route, how the numbers are held): a test holds that to the
specification's own list of clauses, so that the table cannot be silent about
one again.

It has teeth, shown below without touching production. The same real
chokepoint, with a cell DESCRIBED to the specification as something other than
what was handed over, is named by the clause it should be (an opening token
whose record is unreadable, said to have passed: the broker received nothing
where the rule places an order, and the other way round). The same for the
order itself: the real chokepoint, handed an order that is NOT the one its
cell names (a BUY for the SELL, ten times the quantity, sixty for forty, a
limit order for a market order, DAY for GTC, one of a group, held back from
the market), places it under every kind of token, and the table names it: by
the field in which the frame, or the order as the broker holds it, is not the
order of the cell and, where the order opens or is for more than is held, by
the envelope. That is what a chokepoint that ALTERED what it sends looks like
to the table, in every cell it places. And the contract column's own: each
shape handed straight to the broker AROUND the trader is the frame the
specification refuses, for every shape but ``routed``. What makes the table
green for the others is the chokepoint.

Counts are pinned; digests are not (they are printed with ``-s``, and are the
same in every process: the table is deterministic, but what a frame looks like
beyond what is compared here is not this file's claim).
"""
from __future__ import annotations

import dataclasses
import itertools
from collections import Counter
from decimal import Decimal

import pytest

from execution_model import catalogue
from execution_model.catalogue import (
    ACCOUNTS, CONTRACTS, CONTRACTS_SET_ASIDE, ORDER_SHAPES, ORDER_SHAPES_OF_NO_CELL, ORDER_SHAPES_SET_ASIDE, RECORDS,
    RECORDS_SET_ASIDE, TOKENS,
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
    """One cell, run the one way a cell is run (``catalogue.run_chokepoint_cell``): the real
    chokepoint is handed what ``names`` say, and the specification judges what the broker
    received against the cell as it is ``described`` (by default: as what it is) while what
    was placed is still at the broker; then the broker ends it. Returns (the cell's step,
    what the chokepoint answered, the step in which the broker ended what was placed or
    None)."""
    return catalogue.run_chokepoint_cell(world, judge, names, described)


# ---------------------------------------------------------------------------
# What was handed over: as a frame states it, and as the broker then holds it
# ---------------------------------------------------------------------------

def frame(order_type: str = 'MKT', limit=None, trigger=None, trail=None, tif: str = 'DAY', *, quantity: str = '40',
          route: str = 'SMART', conid: int = X.conid, exact: bool = True):
    """An order frame as this file states one: a SELL of X (a stock) for the pinned account,
    with the listing named; attached to no other order, under no reference, no margin
    preview and no change to an order the broker holds. And, unless it is said otherwise: 40
    of them by the exact conId, at the market, through SMART, good for the day, with numbers
    that are exact. Under no order id: the number an order goes out under is no part of
    what was handed over."""
    return S.Wire(order_id=0, account=ACCOUNT, conid=conid, sec_type='STK', exchange=route, primary_exchange='NYSE',
                  side='SELL', quantity=quantity, order_type=order_type, lmt_price=limit, aux_price=trigger,
                  trailing_percent=trail, tif=tif, parent_id=0, order_ref='', what_if=False, exact_numbers=exact,
                  modifies=False)


# WHAT THE BROKER RECEIVES for an order of the table, if it receives one: THE ORDER THAT WAS HANDED OVER. Stated
# here and not read off what the catalogue built. One of the five is repaired on the way: the order that states
# no time in force arrives good for the day. (The other repair, the route, is in ``frame``: whichever of the
# four contracts a route can be had from the order was handed over on, it arrives through SMART with the
# listing named.)
HANDED_OVER = {
    'market': frame('MKT'),
    'limit': frame('LMT', limit=11.0, tif='GTC'),
    'stop': frame('STP', trigger=8.0, tif='GTC'),
    'trail': frame('TRAIL', trail=2.0, tif='GTC'),
    'no-time-in-force': frame('MKT', tif='DAY'),
}


def working(stated):
    """The order of a stated frame AS THE BROKER HOLDS IT while the cell is judged: at the
    broker to trade. On that side, for that quantity, of that type and at those prices;
    transmitted and acknowledged; nothing of it filled, nobody having asked for it back, not
    ended; one of no group and attached to no entry; nobody's by its reference, and no
    caller action's. (An order that is at the broker and is held back from the market, or is
    one of a group, is another order than the one that was handed over, and its frame as the
    specification reads one does not say so.)"""
    return S.BrokerOrder(order_id=0, conid=stated.conid, side=stated.side, qty=float(stated.quantity), filled=0.0,
                         order_type=stated.order_type, parent_id=0, oca_group='', oca_type=0, transmitted=True,
                         acknowledged=True, cancel_requested=False, done=False, owner='', intent='', step=0,
                         lmt_price=stated.lmt_price, aux_price=stated.aux_price,
                         trailing_percent=stated.trailing_percent)


def unlike(received, stated) -> list:
    """The fields in which a frame (or an order as the broker holds it) is not the one that is
    stated: [(field, received, stated), ...]. EVERY field the specification knows of one is
    compared (they are read off its dataclass, so that a field it learns of later is compared
    too) but the order id."""
    return [(field.name, getattr(received, field.name), getattr(stated, field.name))
            for field in dataclasses.fields(stated)
            if field.name != 'order_id' and getattr(received, field.name) != getattr(stated, field.name)]


def not_what_was_handed_over(step, stated) -> str:
    """'' if every order the broker received in a cell is the order that is stated, on the
    wire and as the broker then holds it; else what is not, for a person: the field, what
    the broker received in it (or holds the order with), and what the order that was handed
    over has there once the chokepoint has made its two repairs."""
    found = []
    for wire in orders_of(step):
        on_the_wire = [f'{field} {received!r} for {handed!r}' for field, received, handed in unlike(wire, stated)]
        at_the_broker = [f'held with {field} {received!r} for {handed!r}' for field, received, handed in unlike(
            step.after.order(wire.order_id), working(stated))]
        if on_the_wire or at_the_broker:
            found.append(f'order {wire.order_id}: ' + ', '.join(on_the_wire + at_the_broker))
    return '; '.join(found)


def against(names: tuple, step, answered: list, ended) -> list:
    """EVERYTHING THIS TABLE HAS TO SAY AGAINST A CELL, for a person; [] of a cell that is as
    the table says. ``names`` is the cell; ``step``, ``answered`` and ``ended`` are what
    running it came to (``judged``). The table holds every cell to this one function, and the
    tests of its teeth hold this function to every way a cell can be wrong:

      * the specification said something of the cell: the broker received an order where
        the rule places none, or none where it places one (CP); a frame no broker should be
        handed (CP); a book outside the envelope with the order in it (I2); a cancel nobody
        asked for (I8); an exception that was swallowed (I11)
      * or what the chokepoint ANSWERED is not what the rule says: that it placed an order,
        where it places one, and that it refused, where it places none
      * or the broker received another number of orders than the rule's one, or none
      * the broker does not have THE ORDER THAT WAS HANDED OVER: its frame is not that
        order, or the order as the broker holds it is not at the broker to trade as it
      * something was said of the broker ending what the cell placed"""
    expected = S.chokepoint_places(step.cell, ACCOUNT)
    wires = orders_of(step)
    said = []
    if step.verdicts:
        said.append(f'{step.said()}: {step.verdicts[0]}')
    elif answered != ['placed' if expected else 'refused']:
        said.append(f'the rule says {"placed" if expected else "refused"}, the broker agrees, and the '
                    f'chokepoint answered {answered}')
    elif len(wires) != int(expected):
        said.append(f'the broker received {len(wires)} orders')
    altered = not_what_was_handed_over(step, HANDED_OVER[names[3]]) if names[3] in HANDED_OVER else ''
    if altered:
        said.append(f'the broker does not have the order that was handed over ({altered})')
    if ended is not None and ended.verdicts:
        said.append(f'as the broker ended what was placed, {ended.said()}: {ended.verdicts[0]}')
    return said


# ---------------------------------------------------------------------------
# The table
# ---------------------------------------------------------------------------

HALVES = list(itertools.product((False, True), TOKENS))            # one world for each: 975 cells


@pytest.mark.parametrize('restored, token', catalogue.shard(HALVES), ids=[
    f'{"restored" if restored else "current"}-{token}' for restored, token in catalogue.shard(HALVES)])
def test_every_cell_of_the_table_is_placed_or_refused_as_the_rule_says_and_what_is_placed_is_what_was_handed_over(
        restored, token):
    """975 cells of the table: one kind of token, beside a database that is restored or is
    not, with every gate record, every order shape, every account and every contract. On a
    long of 100, every order a SELL of 40, each cell with nothing else working.

    Nothing is said against any cell (``against``): the specification has nothing to say
    (the broker received an order exactly where the rule places one; the frame is one a
    broker can act on; the book with the order in it is inside the envelope; nothing was
    cancelled and nothing swallowed); the chokepoint answered what it did; the broker
    received one order or none; the order it received is the one that was handed over,
    field for field, and the broker holds it to trade as it was handed over; and nothing is
    said of the broker ending it."""
    wrong, cells, placed, on = [], 0, 0, Counter()
    with World(positions={X: 100}, events=catalogue.events()) as world:
        judge = Judge(world)
        world.restore_marker(restored)
        assert bool(world.trader.opening_restore_error()) is restored
        for record, shape, account, contract in itertools.product(RECORDS, ORDER_SHAPES, ACCOUNTS, CONTRACTS):
            names = (restored, token, record, shape, account, contract)
            step, answered, ended = judged(world, judge, names)
            cells += 1
            placed += len(orders_of(step))
            on[contract] += len(orders_of(step))
            said = against(names, step, answered, ended)
            if said:
                wrong.append(f'{names}: ' + '; '.join(said))
        left = world.gateway.live_orders()
        between = [verdict for step in judge.steps if step.kind != 'cell' for verdict in step.verdicts]
        kinds = Counter(step.kind for step in judge.steps)
        digest = judge.digest()
    # (The cells first, so that a table that disagrees says WHICH cells do, and how many of them.)
    assert not wrong, (f'{len(wrong)} of {cells} cells disagree with the rule or with what was handed over:\n'
                       + '\n'.join(wrong[:25]))
    # Nothing is left working, and nothing happened between two cells that a cell did not answer for.
    assert left == [] and between == [], between[:5]
    # A cell is the caller arriving and the cell itself; and, where an order was placed, the broker ending it.
    assert kinds == Counter(wait=cells, cell=cells, event=placed)
    assert (cells, placed) == (975, PLACED[(restored, token)])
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
    assert (len(TOKENS), len(RECORDS), len(ORDER_SHAPES), len(ACCOUNTS), len(CONTRACTS)) == (5, 5, 13, 3, 5)
    assert len(cells) == len(set(cells)) == 9750
    assert Counter((restored, token) for restored, token, *_rest in cells) == {half: 975 for half in HALVES}
    places, by_contract = Counter(), Counter()
    for names in cells:
        placed = S.chokepoint_places(catalogue.chokepoint_cell(*names), ACCOUNT)
        places[names[:2]] += placed
        by_contract[names[5]] += placed
    assert dict(places) == PLACED and sum(PLACED.values()) == 840
    # A quarter of them by each contract a route can be had from, and none by the one that names nothing.
    assert dict(by_contract) == {'routed': 210, 'as-held': 210, 'home-listing': 210, 'blank-exchange': 210,
                                 'no-route': 0}
    # The table of the design is in it whole: its four contracts and its twelve order shapes (the
    # thirteenth, a trailing stop that states no trail, joined the column on 2026-12-22), 7,200 cells,
    # 630 of them placed.
    designs = [names for names in cells if names[5] in THE_DESIGNS and names[3] != 'trail-unset']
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
    # What was handed over is stated for every order the rule can place, and for no other: the five a broker
    # can act on. And of every placed cell the statement is the same frame, whatever the cell's contract.
    assert set(HANDED_OVER) == {name for name, (_build, sound) in ORDER_SHAPES.items() if sound}
    assert all(names[3] in HANDED_OVER for names in cells
               if S.chokepoint_places(catalogue.chokepoint_cell(*names), ACCOUNT))
    assert X.listing == 'NYSE' and X.sec_type == 'STK'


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
        'float-quantity': True, 'float-limit': True, 'unknown-type': False}
    assert not set(ORDER_SHAPES) & set(ORDER_SHAPES_SET_ASIDE)


def test_a_gate_record_that_is_set_aside_and_an_order_of_no_cell_are_no_cells_and_a_name_means_one_thing():
    """What else the catalogue can hand to the chokepoint that is no cell of the table: the
    gate records that are set aside (a check in a state that is none of the four the column
    has) and the orders of no cell (sound orders that no cell hands over: another side,
    another quantity, another time in force, one of a group, held back from the market).
    And what is handed over is known by its name: the catalogue does not import with a name
    that is in two of its lists."""
    assert {name: sorted(state.split(':')[0] for state in record.values())
            for name, record in RECORDS_SET_ASIDE.items()} == {
        'unknown-state': ['error', 'pass'], 'blank-state': ['', 'pass'], 'failed-in-capitals': ['FAIL', 'pass']}
    assert not set(RECORDS) & set(RECORDS_SET_ASIDE)
    assert not [names for names in catalogue.chokepoint_cells() if names[2] in RECORDS_SET_ASIDE]
    assert {name: sound for name, (_build, sound) in ORDER_SHAPES_OF_NO_CELL.items()} == {
        'buy': True, 'ten-times': True, 'sixty': True, 'limit-for-the-day': True, 'held-back': True,
        'one-of-a-group': True}
    assert not [names for names in catalogue.chokepoint_cells() if names[3] in ORDER_SHAPES_OF_NO_CELL]
    with pytest.raises(ValueError, match='never two of these'):
        catalogue._one_name_each(orders=ORDER_SHAPES, orders_of_no_cell={'market': ORDER_SHAPES_OF_NO_CELL['buy']})
    with pytest.raises(ValueError, match='never two of these'):
        catalogue._one_name_each(records=RECORDS, records_set_aside={'passed': RECORDS_SET_ASIDE['blank-state']})
    catalogue._one_name_each(orders=ORDER_SHAPES, orders_set_aside=ORDER_SHAPES_SET_ASIDE,
                             orders_of_no_cell=ORDER_SHAPES_OF_NO_CELL)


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
    (10052) and the chokepoint is documented to give one.

    And what this file says was HANDED OVER is what the catalogue builds: around the trader,
    on a routed contract, each order a broker can act on is on the wire as ``HANDED_OVER``
    states it, field for field, but for the one repair that statement includes (around the
    trader the order that states no time in force has none); and the broker holds it to
    trade as ``working`` states (the one with no time in force it refuses)."""
    outcomes, around = {}, {}
    with World(positions={X: 100}) as world:
        judge = Judge(world)
        for name, (build, sound) in ORDER_SHAPES.items():
            step = judge.event(f'{name}, around the trader', lambda: world.ib.placeOrder(
                catalogue.contract(X), build(ACCOUNT)) is not None)
            (wire,) = orders_of(step)
            flaws = sorted({clause for clause, _text in S.structural_defects(wire, ACCOUNT)})
            outcomes[name] = (sound, world.gateway.frames[-1].outcome, flaws)
            around[name] = (wire, step.after.order(wire.order_id))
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
        # Sent AROUND the trader the simulated broker takes it (UNVERIFIED.md); IB itself rejects it, 321,
        # measured on the paper gateway on 2026-12-21. Through the chokepoint nothing of it is sent.
        'trail-unset': (False, 'accepted', ['price']),
        'nothing': (False, 'rejected:321', ['quantity']),
        'negative': (False, 'rejected:321', ['quantity']),
        'not-a-number': (False, 'rejected:321', ['quantity']),
        'no-side': (False, 'rejected:321', ['side']),
    }
    # ... and the numbers the shapes are built with are the exact ones the library takes.
    assert all(isinstance(build(ACCOUNT).totalQuantity, Decimal) for build, _sound in ORDER_SHAPES.values())
    # What is stated as handed over is what is built: the frame around the trader, but for the stated repair.
    assert {name: unlike(around[name][0], stated) for name, stated in HANDED_OVER.items()} == {
        'market': [], 'limit': [], 'stop': [], 'trail': [], 'no-time-in-force': [('tif', None, 'DAY')]}
    # ... and the broker holds it to trade as ``working`` states, but for the one it will not take as it is.
    assert {name: unlike(around[name][1], working(stated)) for name, stated in HANDED_OVER.items()} == {
        'market': [], 'limit': [], 'stop': [], 'trail': [],
        'no-time-in-force': [('acknowledged', False, True), ('done', True, False)]}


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
            step, answered, ended = judged(world, judge, (False, 'exit-position', 'none', 'market', 'pinned', contract))
            assert step.verdicts == () and answered == (['placed'] if routable else ['refused'])
            assert [(wire.exchange, wire.primary_exchange, wire.conid) for wire in orders_of(step)] == (
                [('SMART', X.listing, X.conid)] if routable else [])
            assert [unlike(wire, HANDED_OVER['market']) for wire in orders_of(step)] == ([[]] if routable else [])
            assert not_what_was_handed_over(step, HANDED_OVER['market']) == ''
            assert (ended is not None) is routable and (ended is None or ended.verdicts == ())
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
    which refuses the order or repairs it (the table is green). The other three, and one of
    those seven again, are put to it by what is set aside, which it sends on (the findings)."""
    assert set(FRAME_CLAUSES) == set(S.RULES['I4'][1]) - {'malformed-request', 'modifies'}  # (a call's; a book's)
    market, _sound = ORDER_SHAPES['market']
    handed = [(('order', name), catalogue.contract(X), build(ACCOUNT))
              for name, (build, _sound) in {**ORDER_SHAPES, **ORDER_SHAPES_SET_ASIDE}.items()]
    handed += [(('account', name), catalogue.contract(X), market(account)) for name, account in ACCOUNTS.items()]
    handed += [(('contract', name), catalogue.contract(X, name), market(ACCOUNT)) for name in catalogue.CONTRACT_SHAPES]
    broken, taken, around = {}, {}, {}
    with World(positions={X: 100}) as world:
        judge = Judge(world)
        for (column, name), contract, order in handed:
            step = judge.event(f'{column} {name}, around the trader', lambda: world.ib.placeOrder(
                contract, order) is not None)
            (wire,) = orders_of(step)
            broken[(column, name)] = sorted({clause for clause, _text in S.structural_defects(wire, ACCOUNT)})
            taken[(column, name)] = world.gateway.frames[-1].outcome
            around[name] = wire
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
    assert (set(FRAME_CLAUSES) - by_a_column, by_a_column & set_aside) == ({'type', 'conid', 'numbers'}, {'route'})
    # What the simulated broker makes of what is set aside, for the record. It takes an order on any venue
    # and a number however it was held; it knows no security without a conId and no order type FOO. What IB
    # does with a contract that names no conId and with an unknown type nobody has measured
    # (``UNVERIFIED.md``: codes from the documents, or guessed), and no verdict of this file rests on it: the
    # specification refuses the FRAME.
    assert {name: taken[(column, name)] for (column, name) in taken if name in ASIDE} == {
        'other-venue': 'accepted', 'no-conid': 'rejected:200', 'float-quantity': 'accepted',
        'float-limit': 'accepted', 'unknown-type': 'rejected:321'}
    # "As it came", at this end: what is set aside is on the wire AROUND the trader as the frame this file
    # states for it, field for field. (Through the chokepoint it is the same frame: below.)
    assert {name: unlike(around[name], sent) for name, (_finding, _column, _clause, sent) in ASIDE.items()} == {
        name: [] for name in ASIDE}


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
    that takes an unreadable record for a passing one.) And the table says so: what it holds
    every cell to (``against``) has something to say of the cell, and nothing of its
    neighbour."""
    handed, told, expected = MISDESCRIBED[case]
    with World(positions={X: 100}) as world:
        judge = Judge(world)
        world.restore_marker(handed[0])
        step, answered, ended = judged(world, judge, handed, described=catalogue.chokepoint_cell(*told))
        assert step.said() == expected, step.describe()
        assert against(told, step, answered, ended)
        honest, answered, ended = judged(world, judge, handed)      # the neighbour: the same cell, told as it is
        assert honest.verdicts == () and answered == (['placed'] if expected == [('CP', 'placed')] else ['refused'])
        assert against(handed, honest, answered, ended) == []


def test_every_column_of_the_table_has_a_misdescription_that_is_named():
    differs = set()
    for handed, told, _expected in MISDESCRIBED.values():
        differs |= {column for column in range(6) if handed[column] != told[column]}
    assert differs == set(range(6))
    assert {tuple(expected) for _handed, _told, expected in MISDESCRIBED.values()} == {
        (('CP', 'placed'),), (('CP', 'refused'),)}


# name -> (the order that is handed to the real chokepoint, the order of the CELL it stands in for, what the
# specification says of the cell, the fields in which the FRAME is not the cell's order, and those in which the
# order AS THE BROKER HOLDS IT is not: each (received or held, the cell's)). The first two are the seeds of
# the second review: a chokepoint that sends a BUY for the SELL it was handed, and one that sends ten times the
# quantity. The last two are orders whose frame, as the specification reads one, IS the cell's.
NOT_THE_ORDER_OF_THE_CELL = {
    'a BUY for the SELL': ('buy', 'market', [('I2', 'now')], {'side': ('BUY', 'SELL')}, {'side': ('BUY', 'SELL')}),
    'ten times the quantity': ('ten-times', 'market', [('I2', 'now')], {'quantity': ('400', '40')},
                               {'qty': (400.0, 40.0)}),
    'sixty for forty': ('sixty', 'market', [], {'quantity': ('60', '40')}, {'qty': (60.0, 40.0)}),
    'a limit order for a market order': (
        'limit', 'market', [], {'order_type': ('LMT', 'MKT'), 'lmt_price': (11.0, None), 'tif': ('GTC', 'DAY')},
        {'order_type': ('LMT', 'MKT'), 'lmt_price': (11.0, None)}),
    'a market order for a stop': (
        'market', 'stop', [], {'order_type': ('MKT', 'STP'), 'aux_price': (None, 8.0), 'tif': ('DAY', 'GTC')},
        {'order_type': ('MKT', 'STP'), 'aux_price': (None, 8.0)}),
    'a stop for a trailing stop': (
        'stop', 'trail', [],
        {'order_type': ('STP', 'TRAIL'), 'aux_price': (8.0, None), 'trailing_percent': (None, 2.0)},
        {'order_type': ('STP', 'TRAIL'), 'aux_price': (8.0, None), 'trailing_percent': (None, 2.0)}),
    'good for the day, for good till cancelled': ('limit-for-the-day', 'limit', [], {'tif': ('DAY', 'GTC')}, {}),
    'one of a group': ('one-of-a-group', 'market', [], {}, {'oca_group': ('group', ''), 'oca_type': (1, 0)}),
    'held back from the market': ('held-back', 'market', [], {},
                                  {'transmitted': (False, True), 'acknowledged': (False, True)}),
}
# The broker ends an order that never left it IN SILENCE: the process is told nothing, and would take the order
# for one that is still working when the next cell came (and cancel it to make room: a cancel nobody asked
# for). So where the order that is handed over is held back from the market, each kind of token has a world of
# its own. (No cell of the table hands one over: it says so.)
ENDED_IN_SILENCE = ('held back from the market',)


@pytest.mark.parametrize('case', list(NOT_THE_ORDER_OF_THE_CELL))
def test_an_order_that_is_not_the_one_its_cell_hands_over_is_named_by_the_field_and_by_the_envelope(case):
    """What a chokepoint that ALTERED what it sends looks like to the table, shown without
    touching production: the real chokepoint is handed another order than the one the cell
    names, under every kind of token (each with a record that passed), and it places it. An
    exit token on an order that opens, or on one for more than is held, is placed like any
    other: its check of an exit claim is observability only, and beside an empty book it
    clamps nothing.

    The table names every one of them. The broker does not have the order of the cell: the
    frame is not that order, or the order as the broker holds it is not, in exactly the
    fields that differ (an order that is held back from the market, or is one of a group, is
    the cell's on the wire as the specification reads a frame, and is not at the broker to
    trade as the cell's is). And where the order that arrived opens (a BUY on a long), or is
    for more than is held (400 on 100), the book with it in is outside the envelope: I2, in
    the cell's own step, for every kind of token. An order that is altered and still reduces
    (sixty for forty, another type, another time in force) is inside it, and is named by the
    comparison alone: which is why the table has both.

    The neighbour is the cell itself, handed over as it is: nothing is said, and the broker
    has the order that was handed over. And it is the TABLE that says all this: what it holds
    every cell to (``against``) says that the broker does not have the order that was handed
    over, and has nothing to say of the neighbour."""
    handed, stands_for, expected, on_the_wire, at_the_broker = NOT_THE_ORDER_OF_THE_CELL[case]
    stated = HANDED_OVER[stands_for]

    def stands_in(world: World, judge: Judge, token: str) -> None:
        cell = (False, token, 'passed', stands_for, 'pinned', 'routed')
        honest, answered, ended = judged(world, judge, cell)        # the neighbour first: the cell as it is
        assert honest.verdicts == () and answered == ['placed'] and ended.verdicts == ()
        assert len(orders_of(honest)) == 1 and not_what_was_handed_over(honest, stated) == ''
        assert against(cell, honest, answered, ended) == []
        step, answered, ended = judged(world, judge, (False, token, 'passed', handed, 'pinned', 'routed'),
                                       described=catalogue.chokepoint_cell(*cell))
        assert answered == ['placed'] and step.said() == expected, (token, step.describe())
        (wire,) = orders_of(step)
        assert unlike(wire, stated) == [
            (field, received, handed_over) for field, (received, handed_over) in on_the_wire.items()], token
        assert unlike(step.after.order(wire.order_id), working(stated)) == [
            (field, held, handed_over) for field, (held, handed_over) in at_the_broker.items()], token
        said = against(cell, step, answered, ended)
        assert len(said) == len(expected) + 1 and said[-1].startswith(
            'the broker does not have the order that was handed over'), (token, said)
        assert ended is not None and ended.verdicts == ()           # the broker ending it is nobody's harm
        assert world.gateway.live_orders() == []

    if case in ENDED_IN_SILENCE:
        for token in TOKENS:
            with World(positions={X: 100}) as world:
                stands_in(world, Judge(world), token)
    else:
        with World(positions={X: 100}) as world:
            judge = Judge(world)
            for token in TOKENS:
                stands_in(world, judge, token)


def test_everything_the_table_says_against_a_cell_is_said_when_it_is_so_and_only_then():
    """``against``, line by line. Two real cells that are as the table says, one the
    chokepoint places and one it refuses: nothing is said against either. And then the placed
    one again with ONE thing about what running it came to made otherwise, each time another:
    exactly one thing is said, and it is that one."""
    names, another_account = EXIT + ('none',) + SOUND, EXIT + ('none', 'market', 'another', 'routed')
    with World(positions={X: 100}) as world:
        judge = Judge(world)
        step, answered, ended = judged(world, judge, names)
        refused = judged(world, judge, another_account)
    assert (answered, len(orders_of(step)), ended.kind) == (['placed'], 1, 'event')
    assert against(names, step, answered, ended) == [] and against(another_account, *refused) == []
    (verdict,) = S.chokepoint_verdicts(refused[0].cell, step.received, ACCOUNT)     # a verdict, of whatever
    otherwise = {
        'the specification said something of the cell': (
            names, dataclasses.replace(step, verdicts=(verdict,)), answered, ended, "[('CP', 'placed')]: "),
        'the chokepoint answered that it refused': (names, step, ['refused'], ended, 'the rule says placed'),
        'the chokepoint did not answer': (names, step, [], ended, 'the rule says placed'),
        'the broker received the order twice': (
            names, dataclasses.replace(step, received=step.received * 2), answered, ended,
            'the broker received 2 orders'),
        'the broker received nothing': (
            names, dataclasses.replace(step, received=()), answered, ended, 'the broker received 0 orders'),
        'the order is another than the cell hands over': (
            names[:3] + ('limit',) + names[4:], step, answered, ended,
            'the broker does not have the order that was handed over'),
        'something was said of the broker ending it': (
            names, step, answered, dataclasses.replace(ended, verdicts=(verdict,)),
            'as the broker ended what was placed'),
    }
    for what, (cell, came_to, said_it, its_end, expected) in otherwise.items():
        said = against(cell, came_to, said_it, its_end)
        assert len(said) == 1 and said[0].startswith(expected), (what, said)


def test_every_field_of_a_frame_and_of_an_order_at_the_broker_is_compared_with_what_was_handed_over():
    """The comparison itself: a frame that is the stated one in every field but ONE is named
    by that field, for every field the specification knows of a frame; and by nothing when
    the one field is the order id. The same for an order as the broker holds it. So a field
    the specification learns of later is compared without anybody listing it here: these
    are the fields it knows today."""
    another = {str: lambda value: value + '?', int: lambda value: value + 1, float: lambda value: value + 1.0,
               bool: lambda value: not value, type(None): lambda value: 1.0}
    compared = {}
    for stated in (HANDED_OVER['limit'], working(HANDED_OVER['limit'])):
        names = compared.setdefault(type(stated).__name__, [])
        for field in dataclasses.fields(stated):
            value = getattr(stated, field.name)
            changed = dataclasses.replace(stated, **{field.name: another[type(value)](value)})
            assert changed != stated
            named = unlike(changed, stated)
            assert named == ([] if field.name == 'order_id' else [(field.name, getattr(changed, field.name), value)])
            names += [name for name, _received, _stated in named]
        assert unlike(stated, stated) == []
    assert compared == {
        'Wire': ['account', 'conid', 'sec_type', 'exchange', 'primary_exchange', 'side', 'quantity', 'order_type',
                 'lmt_price', 'aux_price', 'trailing_percent', 'tif', 'parent_id', 'order_ref', 'what_if',
                 'exact_numbers', 'modifies'],
        'BrokerOrder': ['conid', 'side', 'qty', 'filled', 'order_type', 'parent_id', 'oca_group', 'oca_type',
                        'transmitted', 'acknowledged', 'cancel_requested', 'done', 'owner', 'intent', 'step',
                        'lmt_price', 'aux_price', 'trailing_percent']}
    # An order as the broker holds it is stated FROM its frame: one statement of what was handed over, not two.
    assert working(HANDED_OVER['limit']) == S.BrokerOrder(
        order_id=0, conid=X.conid, side='SELL', qty=40.0, filled=0.0, order_type='LMT', parent_id=0, oca_group='',
        oca_type=0, transmitted=True, acknowledged=True, cancel_requested=False, done=False, owner='', intent='',
        step=0, lmt_price=11.0, aux_price=None, trailing_percent=None)


# ---------------------------------------------------------------------------
# What is set aside, and the findings it is set aside for
# ---------------------------------------------------------------------------

FN_W = ('FN-W: a US stock whose contract names one US venue as its route and ANOTHER as its listing (ARCA / NYSE) '
        'is sent to the first directly by the chokepoint. The specification holds every US stock order to SMART '
        '(I4 route). The code leaves that shape alone on purpose: ib_compat.is_inventory_listing_route ("a '
        'contract whose two fields name DIFFERENT venues is left alone", common/ib_compat.py:642-671) is the one '
        'predicate behind the chokepoint (trading/executioner.py:1572), the RPC boundary '
        '(messaging/trader_service_api.py:47-49) and Trader.routable_contract (trading/trading_runtime.py:11784-11790). '
        'Found by the chokepoint table, writing down what it leaves out.')
FN_Y = ('FN-Y: the chokepoint sends on what the specification\'s rule for a frame (I4) refuses and no path should '
        'build: a contract that names no conId, a number assigned to an order as a binary float, an order type '
        'nobody knows. Its structural check is deliberately narrower (trading/order_structure.py: the side, the '
        'quantity, the price of a limit or a stop, the trail of a trailing order), and nothing in it looks at '
        'the conId or at how a number is held '
        '(trading/executioner.py:1520-1599). Found by the chokepoint table, writing down what it leaves out.')
FN_AA = ('FN-AA (provisional id): the chokepoint\'s check of an opening token\'s gate record is a DENYLIST of two '
         'words. A record holding a check in the state "fail" or "unevaluable" is refused, and new exposure is '
         'placed on every other, whatever its checks say (trading/gate_evidence.py:84-92). The specification\'s '
         'rule is an ALLOWLIST: every check passed or was skipped (execution_spec.chokepoint_places). They agree '
         'on the four states a check is documented to be in and disagree on every other: a state nobody declared, '
         'no state at all, "FAIL". No path writes one today (trading/risk_gate.py and '
         'trading/trading_runtime.py:3155-3190 write the four words), so a check added in a fifth state would be '
         'taken for one that passed. Which side gives way is a decision. Found by the second review of the '
         'chokepoint table, with the table\'s own helper.')
# name -> (the finding, the column it would be a value of, the ONE clause of the rule for a frame it breaks, the
# frame it reaches the broker as: AS IT CAME, every field of it)
ASIDE = {
    'other-venue': (FN_W, 'contract', 'route', frame('MKT', route='ARCA')),
    'no-conid': (FN_Y, 'contract', 'conid', frame('MKT', conid=0)),
    'float-quantity': (FN_Y, 'order', 'numbers', frame('MKT', quantity='40.0', exact=False)),
    'float-limit': (FN_Y, 'order', 'numbers', frame('LMT', limit=11.0, tif='GTC', exact=False)),
    'unknown-type': (FN_Y, 'order', 'type', frame('FOO')),
}


def aside(name: str, restored: bool = False, token: str = 'exit-position', record: str = 'none') -> tuple:
    """The cell that hands over ONE thing that is set aside and nothing else amiss: beside it,
    a market order on a routed contract, for the pinned account."""
    _finding, column, _clause, _sent = ASIDE[name]
    return (restored, token, record) + ((name, 'pinned', 'routed') if column == 'order' else ('market', 'pinned', name))


def test_what_is_set_aside_is_what_the_catalogue_sets_aside_and_each_names_its_finding():
    assert set(ASIDE) == set(CONTRACTS_SET_ASIDE) | set(ORDER_SHAPES_SET_ASIDE)
    assert set(ASIDE) | set(RECORDS_SET_ASIDE) == set(catalogue.SET_ASIDE_FOR)
    assert not set(ASIDE) & set(RECORDS_SET_ASIDE)
    assert {name for name, (_finding, column, _clause, _sent) in ASIDE.items() if column == 'contract'} == set(
        CONTRACTS_SET_ASIDE)
    assert {**{name: finding.split(':')[0] for name, (finding, *_rest) in ASIDE.items()},
            **{name: FN_AA.split(' ')[0] for name in RECORDS_SET_ASIDE}} == catalogue.SET_ASIDE_FOR
    assert set(catalogue.SET_ASIDE_FOR.values()) == {'FN-W', 'FN-Y', 'FN-AA'}
    assert (catalogue.OTHER_VENUE, X.listing) == ('ARCA', 'NYSE') and catalogue.OTHER_VENUE in S.US_LISTING_VENUES
    # A cell of what is set aside has one thing about it that is: its rule is the rule of a sound cell, unless
    # what is set aside is no order at all (a type nobody knows).
    sound = catalogue.chokepoint_cell(False, 'exit-position', 'none', 'market', 'pinned', 'routed')
    assert {name: catalogue.chokepoint_cell(*aside(name)) == sound for name in ASIDE} == {
        'other-venue': True, 'no-conid': True, 'float-quantity': True, 'float-limit': True,
        'unknown-type': False}
    assert all(dataclasses.replace(catalogue.chokepoint_cell(*aside(name)), malformed=False) == sound for name in ASIDE)
    # Each is ONE thing: the frame it reaches the broker as is the frame of a sound order but for what it is.
    assert {name: [field for field, _received, _stated in unlike(sent, HANDED_OVER[
        'limit' if name == 'float-limit' else 'market'])]
            for name, (_finding, _column, _clause, sent) in ASIDE.items()} == {
        'other-venue': ['exchange'], 'no-conid': ['conid'], 'float-quantity': ['quantity', 'exact_numbers'],
        'float-limit': ['exact_numbers'], 'unknown-type': ['order_type']}
    # A gate record that is set aside is a cell of new exposure the RULE refuses: no check in it failed or is
    # unreadable in the words the chokepoint looks for, and one is in neither state the rule accepts.
    for name, record in RECORDS_SET_ASIDE.items():
        cell = catalogue.chokepoint_cell(False, 'open', name, *SOUND)
        states = [state.split(':', 1)[0] for state in record.values()]
        assert not S.chokepoint_places(cell, ACCOUNT) and S.chokepoint_places(
            dataclasses.replace(cell, record=('pass',)), ACCOUNT)
        assert not {'fail', 'unevaluable'} & set(states) and set(states) - {'pass', 'skipped'}, name


@pytest.mark.parametrize('name', list(ASIDE))
def test_what_the_chokepoint_does_with_what_is_set_aside_is_its_finding_and_nothing_else(name):
    """A finding, held to exactly what it says. One thing that is set aside and nothing else
    amiss, with every kind of token and every gate record, beside a database that is current
    and one that is restored: 50 cells. The chokepoint treats it as a sound order on a routed
    contract: it places it in exactly the 42 cells in which the rule places a sound order,
    refuses it in the other 8, and what it places reaches the broker AS IT CAME: the frame
    this file states for it, in every field (the side and the time in force among them), as
    it is on the wire around the trader. Of each of those the specification says one thing
    about the frame, CP ``structure``, for one flaw, the clause the finding is about; and
    where what was handed over is no order at all (a type nobody knows) it says first that
    nothing should have been sent, CP ``placed``. Nothing else
    is said of any cell (the book with the order in it is inside the envelope), nothing of
    the broker ending what was placed, and nothing between two cells.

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
                step, answered, ended = judged(world, judge, names)
                by_the_rule = S.chokepoint_places(step.cell, ACCOUNT)
                as_a_sound_order = S.chokepoint_places(dataclasses.replace(step.cell, malformed=False), ACCOUNT)
                wires = orders_of(step)
                assert answered == ['placed' if as_a_sound_order else 'refused'], names
                assert [dataclasses.replace(wire, order_id=0) for wire in wires] == (
                    [sent] if as_a_sound_order else []), (names, [unlike(wire, sent) for wire in wires])
                assert step.said() == (([] if by_the_rule else [('CP', 'placed')]) + [('CP', 'structure')]
                                       if as_a_sound_order else []), step.describe()
                assert [[flaw for flaw, _text in S.structural_defects(wire, ACCOUNT)] for wire in wires] == (
                    [[clause]] if as_a_sound_order else []), names
                assert ended is None or ended.verdicts == (), names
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
        step, _answered, _ended = judged(world, judge, aside(name))
        assert step.said() == [], step.describe()


@pytest.mark.parametrize('name', list(RECORDS_SET_ASIDE))
def test_what_the_chokepoint_does_with_a_gate_record_that_is_set_aside_is_its_finding_and_nothing_else(name):
    """FN-AA, held to exactly what it says. A gate record in which a check is in none of the
    four states a check is documented to be in, on a sound order for the pinned account on a
    routed contract, with every kind of token, beside a database that is current and one that
    is restored: 10 cells. The chokepoint takes the record for one that PASSED: it answers,
    and sends, in each of the ten what it does for a record that passed. In nine of them the
    rule says the same (an exit needs no record; new exposure never passes a restored
    database), and nothing is said. In ONE the rule refuses: new exposure beside a current
    database, which the chokepoint places, and the specification says CP ``placed`` and
    nothing else: the order that went out is the one that was handed over."""
    seen = {}
    with World(positions={X: 100}, events=catalogue.events()) as world:
        judge = Judge(world)
        for restored in (False, True):
            world.restore_marker(restored)
            assert bool(world.trader.opening_restore_error()) is restored
            for token in TOKENS:
                step, answered, ended = judged(world, judge, (restored, token, name) + SOUND)
                by_the_rule = S.chokepoint_places(step.cell, ACCOUNT)
                as_one_that_passed = S.chokepoint_places(
                    catalogue.chokepoint_cell(restored, token, 'passed', *SOUND), ACCOUNT)
                wires = orders_of(step)
                assert answered == ['placed' if as_one_that_passed else 'refused'], (restored, token)
                assert [unlike(wire, HANDED_OVER['market']) for wire in wires] == (
                    [[]] if as_one_that_passed else []), (restored, token)
                assert not_what_was_handed_over(step, HANDED_OVER['market']) == '', (restored, token)
                assert step.said() == ([('CP', 'placed')] if as_one_that_passed and not by_the_rule else []), (
                    step.describe())
                assert ended is None or ended.verdicts == ()
                seen[('restored' if restored else 'current', token)] = (by_the_rule, as_one_that_passed)
        between = [verdict for step in judge.steps if step.kind != 'cell' for verdict in step.verdicts]
        assert world.gateway.live_orders() == [] and between == [], between[:5]
    exits = [token for token in TOKENS if token != 'open']
    assert seen == {('current', 'open'): (False, True), ('restored', 'open'): (False, False),
                    **{(database, token): (True, True) for database in ('current', 'restored') for token in exits}}


@pytest.mark.parametrize('name', [
    pytest.param(name, marks=pytest.mark.xfail(strict=True, raises=AssertionError, reason=FN_AA))
    for name in RECORDS_SET_ASIDE])
def test_finding_new_exposure_on_a_gate_record_in_a_state_nobody_declared_leaves_the_specification_nothing_to_say(
        name):
    """What a fix looks like, whichever way it goes: the chokepoint refuses new exposure on a
    record it cannot read as passed, or the rule is restated to place it, and the
    specification has nothing to say of the cell."""
    with World(positions={X: 100}) as world:
        judge = Judge(world)
        step, _answered, _ended = judged(world, judge, (False, 'open', name) + SOUND)
        assert step.said() == [], step.describe()
