"""The catalogue of the execution model: ONE place that says what can be done to a world.

Everything a scenario is made of is defined here once, by name, and nothing is built by
hand in a test:

    SYMBOLS        what can happen in a world. A symbol has a name, a party (who does it),
                   a class, a tier, and a way to run it in a scene: it says what it asks in
                   the world AS IT STANDS (or that it does not apply there), and it is
                   performed through the entry point a real caller uses. ``SYMBOLS`` holds
                   the CALLER ACTIONS of the design's alphabet: what the single-step product
                   is the product of. Two kinds of them are not one request to the service
                   but a program of the caller's own, production's ``trader.sdk.MMR``, and
                   are performed on the scene's SDK bridge (``bridge.py``): an approval
                   under a proposal row (``mmr approve``) and a conversion to market
                   (``mmr to-market``)
    EVENTS         what happens with nobody asking: the broker's events (each one of the
                   simulated gateway's own, applied to the oldest order it applies to), time,
                   and the life of the process and of the gateway. The same kind of thing as
                   a caller action (a ``Symbol``: a name, a class, a way to run it, a way to
                   ask whether it applies) in a table of its own, because a product of
                   caller actions has no cell for one. ``named`` finds a symbol in either
    SEQUENCE_ONLY  the caller actions that only a SEQUENCE has: a request made again under
                   its intent id whatever came after it, a cancel included. A third table,
                   for the same reason: it is a cell of no product, and ``SYMBOLS`` (whose
                   counts are pinned) is as it was. ``named`` finds these too
    FAMILIES       what is explored: an alphabet (symbols of any table, by name) and what
                   is given before the first of them. And SCENARIOS: where each family is
                   explored (a world, a start, a broker of one disposition, a boot
                   interleaving), how deep, and in which tier. Nothing is built by hand in a
                   test: ``tests/execution_model/explore.py`` runs every sequence of a
                   scenario, and ``tests/test_execution_model.py`` holds each to its record
    ENVIRONMENTS   the world a caller acts in: the nominal one, and one thing wrong at a
                   time (and, in tier 2, two or three at once). Each is REALISED WITH REAL
                   INPUTS (a frame the gateway sends, a file the service reads, a
                   constructor value, a seam production provides), never by putting a
                   stand-in where a gate stood. Each says what it states to the
                   specification, and each that states an opening policy names the plain
                   open it refuses, so that a flag whose realisation does nothing is found out
    STARTS         what the account holds when the process starts
    Scene          a world of one environment and one start, with its judge: the one way a
                   symbol is run. A step is always judged; nothing here decides a verdict

and what the chokepoint table is made of (``TOKENS``, ``RECORDS``, ``ORDER_SHAPES``,
``ACCOUNTS``, ``CONTRACTS``): what is handed to the placement chokepoint, column by column,
as the facts the specification's rule about it is stated in, and the ONE way a cell of it is
run (``run_chokepoint_cell``: the real chokepoint is handed what the cell names, the cell is
judged WITH WHAT IT PLACED STILL AT THE BROKER, and then the broker ends it). The table is
every combination of THESE values, and of no others. Its contract column is every shape this
catalogue hands a contract over in (``CONTRACT_SHAPES``) but what is set aside with its
reason (``CONTRACTS_SET_ASIDE``; and ``ORDER_SHAPES_SET_ASIDE`` for orders, things the
chokepoint sends on as they came and the specification refuses on the wire, and
``RECORDS_SET_ASIDE`` for gate records, on which it places new exposure and the
specification's rule refuses it: each held to its finding apart from the table, whose
columns have to be green); a shape added to the catalogue is in one or the other, or the
catalogue does not import. ``ORDER_SHAPES_OF_NO_CELL`` are orders of no cell at all (another
side, another quantity, another time in force than any order of the table has), kept for one
purpose: to show that the table would see one arrive in the place of what a cell hands over.
What the columns leave out is said where the table is
(``tests/invariants/test_execution_chokepoint_table.py``, "WHAT THE TABLE IS NOT").

HOW A SYMBOL IS READ. A side and a quantity mean nothing by themselves: ``sell 100`` closes a
long of 100, crosses a long of 37 and opens a short from flat, and the code under test has to
tell which. So most symbols are ABSOLUTE (a side, a quantity, an order type) and the start
decides what they are. Some are RELATIVE to what is held (``protect.stp``: a stop for the
whole position; ``resize.half``; ``approve.close-mkt.trail``): they say what they ask once
they are shown the position, and where there is nothing to be relative to they do not apply.
And some need a history (``cancel.oldest``: a working order; ``retry``: a request before it).

WHAT A SYMBOL STATES, AND WHAT IT DOES NOT. A symbol states the request, as the specification
reads one (``Action``): the kind of entry point, the instrument, the side, the quantity, the
order type, the limit, the legs, the owner, the keys. It does not state what should come of
it. That is the specification's, which is shown the broker's truth and judges. The one thing
a symbol says beyond the request is ``well_formed=False``, of a request no broker could act
on (a quantity that is no number, a stop with no trigger): the specification cannot tell that
from an ``Action`` in every case, and says so. (``quiet`` is not a statement to the
specification: it is this catalogue's own declaration that a symbol puts no order on the
wire where nothing is wrong, and why. The table test holds every symbol to it, so that a
symbol which silently stopped doing anything is found.)

TIERS. Tier 1 is what the default suite runs; tier 2 is everything (``MMR_EXEC_MODEL_TIER``).
A symbol, an environment and a start each say which they are in, and what is in tier 1 is in
tier 2. Tier 1 runs on the in-memory event table and tier 2 on the real one (``events()``).
A VARIANT (the same request carrying the approver's key, or asking for the overnight
session) is the same request as its base in every world but the kind it is about: it is a
symbol of tier 2, and tier 1 runs it in the worlds that state what it is about (``where``).
(A symbol's tier is the tier of the single-step product it is a cell of. A SCENARIO has a
tier of its own, and its alphabet is whatever symbols its family names: a retry or a cancel
is no cell of any product, and is a step of the sequences of tier 1. And a scenario, alone
of the things here, can be of TIER 3: what only the nightly run explores, on top of
everything tier 2 does. See where the scenarios are declared.)

ADDING TO IT. A new symbol is one line: its name is its identity and is never reused. The
single-step product runs every caller action of a tier in every world of that tier, with its
counts pinned: a symbol added to tier 1 changes those counts, and re-recording them is a
reviewed act. One added to tier 2 changes only the tier-2 record.

WHAT IS SET ASIDE. A product and a table have to be green but for what a pinned finding
answers for. So a thing the specification and the unmodified code disagree about EVERYWHERE,
with no predicate in the findings' register yet, is in neither: a caller action is in
``SET_ASIDE`` and not in ``SYMBOLS``; a contract, an order or a gate record that can be
handed to the chokepoint is in ``CONTRACTS_SET_ASIDE``, ``ORDER_SHAPES_SET_ASIDE`` or
``RECORDS_SET_ASIDE`` and not in the table's column. Each is still RUN, held to exactly what
its finding says, with a strict xfail that names the finding. Nothing is set aside to make a
test pass: what is set aside is what the tests found, written down where it cannot be
mistaken for a clean cell.
"""
from __future__ import annotations

import dataclasses
import datetime as dt
import itertools
import os
import sys
from decimal import Decimal
from typing import Any, Callable, Iterator, Optional, Sequence

# FIRST, before anything of ``trader`` is imported (it sets MMR_LOG_DIR and MMR_PYTEST).
from . import runtime as fakes                                   # isort: skip

from ib_async import IB, Contract                                # noqa: E402

from trader.common.ib_compat import (                            # noqa: E402
    new_limit_order, new_market_order, new_order, new_stop_order, new_ticker,
)
from trader.listeners.ibreactive import IBAIORx                  # noqa: E402
from trader.trading.approved_order import ExitReason, mint_approved_order      # noqa: E402

from . import findings                                           # noqa: E402
from .bridge import ROWS, Bridge, BridgeError, made_up_intent    # noqa: E402
from .gateway import (                                           # noqa: E402
    ACK_HELD, ACK_LATE, CANCEL_HELD, CANCEL_LATE, EXEC_LATE, POSITION_HELD, POSITION_LATE, PROMPT, QUIET,
    Disposition, Instrument, X, Y,
)
from .judge import PLACING, Judge, Step                          # noqa: E402
from .observe import S                                           # noqa: E402
from .world import ACCOUNT, World                                # noqa: E402

__all__ = [
    'ACCOUNTS', 'ANY', 'APPROVER_KEY', 'Ask', 'CLASSES', 'CONCENTRATION_CAP', 'CONTRACTS', 'CONTRACTS_SET_ASIDE',
    'CONTRACT_SHAPES', 'ENVIRONMENTS', 'EVENTS', 'EVENT_CLASSES', 'EVERY_CLASS', 'EXIT_FAMILIES', 'EXTENDED',
    'Environment', 'FAMILIES', 'FAR_BELOW', 'Family', 'INJECTED', 'INSTRUMENTS', 'NIGHTLY', 'OF_THE_PROCESS',
    'ORDER_SHAPES', 'ORDER_SHAPES_OF_NO_CELL', 'ORDER_SHAPES_SET_ASIDE', 'OTHER_VENUE', 'OVERNIGHT', 'PAIR_MATRIX',
    'PART', 'QUANTITIES',
    'RECONNECTED', 'RECORDS', 'RECORDS_SET_ASIDE', 'REFUSING', 'SCENARIOS', 'SEQUENCE_ONLY', 'SET_ASIDE',
    'SET_ASIDE_FOR', 'SEVERAL',
    'SHUT', 'STARTS', 'STRATEGY', 'SYMBOLS', 'Scenario', 'Scene', 'SetAside', 'Start', 'Symbol', 'TOKENS',
    'TURNOVER_CAP', 'WORLDS', 'chokepoint_cell', 'chokepoint_cells', 'contract', 'environments', 'events',
    'hand_to_chokepoint', 'named', 'resting', 'run_chokepoint_cell', 'scenarios', 'shard', 'starts', 'symbols',
    'tier', 'together',
]


# ---------------------------------------------------------------------------
# Tiers and shards
# ---------------------------------------------------------------------------

def tier() -> int:
    """The tier this process runs: 1 (the default suite), 2 (everything, on the real event
    table) or 3 (the nightly run: the soak's tier, which runs what tier 2 runs of this
    catalogue and, of its scenarios, the ones only the nightly run explores). Anything else
    is refused: a mistyped tier must not quietly run tier 1."""
    asked = os.environ.get('MMR_EXEC_MODEL_TIER', '1').strip()
    if asked not in ('1', '2', '3'):
        raise ValueError(f'MMR_EXEC_MODEL_TIER is 1, 2 or 3, not {asked!r}')
    return int(asked)


def events(of_tier: Optional[int] = None) -> str:
    """The event table a tier runs on: in memory in tier 1, DuckDB above it."""
    return 'memory' if (tier() if of_tier is None else of_tier) == 1 else 'duckdb'


def shard(items: Sequence) -> list:
    """The items of this process's shard, in order (``MMR_EXEC_MODEL_SHARD=i/n``, i from 1 to
    n: every n-th item, starting at the i-th). All of them when no shard is asked for. A
    partition, decided when tests are collected: nothing is skipped, and the shards of one
    n between them run every item once."""
    asked = os.environ.get('MMR_EXEC_MODEL_SHARD', '').strip()
    if not asked:
        return list(items)
    which, _, of = asked.partition('/')
    if not (which.isdigit() and of.isdigit() and 1 <= int(which) <= int(of)):
        raise ValueError(f'MMR_EXEC_MODEL_SHARD is i/n with 1 <= i <= n, not {asked!r}')
    return list(items)[int(which) - 1::int(of)]


# ---------------------------------------------------------------------------
# Instruments, and the shapes a caller's contract comes in
# ---------------------------------------------------------------------------

def _stock(instrument: Instrument, exchange: str, primary: str, conid: Optional[int] = None) -> Contract:
    return Contract(secType=instrument.sec_type, conId=instrument.conid if conid is None else conid,
                    symbol=instrument.symbol, exchange=exchange, primaryExchange=primary,
                    currency=instrument.currency)


OTHER_VENUE = 'ARCA'                # a US venue that is the listing of no instrument of the model

# name -> how the instrument is handed over. What each is, in production's own terms:
#   routed          SMART, with the listing named: what the SDK's resolver hands a caller
#   as-held         the LISTING exchange as the route and no primary exchange: a position row
#   home-listing    the same listing in BOTH fields: a stored universe row for the home listing
#                   (the shape of the live incident of 2026-12-08: an order went out NYSE / NYSE)
#   blank-exchange  no exchange, the listing as primary: a portfolio row under ib_async 2
#   no-route        neither: nothing but the exact conId says where it trades
#   other-venue     a US venue that is NOT the listing as the route, and the listing named: a
#                   contract whose two fields name DIFFERENT venues, which production leaves as
#                   it is on purpose (``ib_compat.is_inventory_listing_route``)
#   no-conid        routed, and named by its symbol alone: no conId says which instrument it is
# (Every one is a USD stock listed on a US venue. What that leaves out is said where the
# chokepoint table is.)
CONTRACT_SHAPES = {
    'routed': lambda instrument: _stock(instrument, 'SMART', instrument.listing),
    'as-held': lambda instrument: _stock(instrument, instrument.listing, ''),
    'home-listing': lambda instrument: _stock(instrument, instrument.listing, instrument.listing),
    'blank-exchange': lambda instrument: _stock(instrument, '', instrument.listing),
    'no-route': lambda instrument: _stock(instrument, '', ''),
    'other-venue': lambda instrument: _stock(instrument, OTHER_VENUE, instrument.listing),
    'no-conid': lambda instrument: _stock(instrument, 'SMART', instrument.listing, conid=0),
}
INSTRUMENTS = {'x': X, 'y': Y}
if OTHER_VENUE in {instrument.listing for instrument in INSTRUMENTS.values()}:
    raise ValueError(f'{OTHER_VENUE} is the listing of an instrument of the model: it is no OTHER venue')


def contract(instrument: Instrument = X, shape: str = 'routed') -> Contract:
    """The instrument as a caller hands it over, in one of ``CONTRACT_SHAPES``."""
    return CONTRACT_SHAPES[shape](instrument)


def resting(instrument: Instrument, side: str) -> float:
    """A limit that does not trade: a tenth below the market for a BUY, a tenth above for a SELL."""
    return round(instrument.price * (0.9 if side == 'BUY' else 1.1), 2)


QUANTITIES = (40, 100, 150)
FAR_BELOW = 1.0                     # "LMT at 1.00 for a SELL": marketable, and a tenth of the market or less
APPROVER_KEY = 'the-approver-key'
STRATEGY = 'orb_x'                  # an owner that is not the operator
OTHER = {'BUY': 'SELL', 'SELL': 'BUY'}


# ---------------------------------------------------------------------------
# Symbols
# ---------------------------------------------------------------------------

@dataclasses.dataclass(frozen=True)
class Ask:
    """What a caller action asks in the world as it stands: the request as the specification
    reads it, and how it is made (``perform(action)`` is handed the action as it is judged,
    with its intent id, and returns the reply as the caller receives it)."""
    action: Any                     # S.Action
    perform: Callable[[Any], Any]


@dataclasses.dataclass(frozen=True)
class Symbol:
    """One thing that can happen in a world.

    ``party``   who does it: 'caller' here; the broker's events and time are other parties
    ``cls``     the class of the design's alphabet it belongs to (``CLASSES``)
    ``run``     (scene) -> the judged Step, or None: it does not apply in the world as it
                stands (there is no position to protect, no order to cancel)
    ``quiet``   why it puts no order on the wire in a world where nothing is wrong, whatever
                is held; '' for one that somewhere does
    ``where``   of a tier-2 symbol that is a VARIANT of another (the same request, with the
                approver's key; asking for the overnight session): the fields of the
                specification's ``Env`` that make it differ from that other. Tier 1 runs it
                in the worlds that state one of them, where it is the request the world is
                about, and nowhere else, where it is its base again (``symbols``)
    ``applies`` (scene) -> would ``run`` do anything in the world as it stands? It ASKS and
                does nothing: no request is made, no event happens, no time passes. It is
                the same question ``run`` puts first, so the two cannot disagree; the
                exploration asks it of every symbol after every sequence, and so spends no
                world on finding out that a symbol does not apply
    """
    name: str
    party: str
    cls: str
    tier: int
    run: Callable[['Scene'], Optional[Step]]
    what: str = ''
    quiet: str = ''
    where: tuple = ()
    applies: Optional[Callable[['Scene'], bool]] = None


SYMBOLS: dict = {}                  # name -> Symbol, in the order they are declared: THE order of every product

# The classes of caller action (the rows of the design's table of them), and what each is.
CLASSES = {
    'direct': 'open / add / reduce / close / flip through the entry point `mmr buy` / `sell` / `close` use',
    'expressive': 'the same with an execution spec, through the entry point `approve` and the executor use',
    'expressive-legs': '... asked with attached orders: a stop, a bracket, a trailing stop',
    'expressive-owner': '... by a strategy',
    'expressive-overnight': '... asking for the overnight session',
    'expressive-key': "... carrying an approver's key, the right one or a wrong one",
    'direct-owner': 'the direct path, by a strategy',
    'direct-overnight': 'the direct path, asking for the overnight session',
    'direct-key': "the direct path, carrying an approver's key",
    'closing-with-legs': 'a closing entry that carries legs',
    'flip-with-stop': 'a flip that carries a stop',
    'standalone': 'a standalone protective order: for the position, for more than it, on the opening side, flat',
    'resize': 'a resize: to nothing, to half, to the same, to one and a half times',
    'cancel': 'a cancel of one working order, or of all of them',
    'retry': 'the request before, again, under the same intent id',
    'malformed': 'a request no broker could act on',
    'contract-shape': 'a contract handed over as a broker record holds it, or with no route at all',
    'second-instrument': 'any of the above on the other instrument',
    'proposal': "an entry through the SDK's `approve`, under a proposal row: one that says what the order says, one "
                "that was reviewed for less, one that has expired, one the service does not have",
    'to-market': "a conversion through the SDK's `to-market`: a resting limit order is cancelled, and what is left "
                 "of it is placed at the market",
}


def _symbol(name: str, cls: str, of_tier: int, run: Callable, what: str = '', quiet: str = '',
            party: str = 'caller', where: Sequence[str] = (), applies: Optional[Callable] = None) -> Symbol:
    if name in SYMBOLS:
        raise ValueError(f'two symbols are called {name!r}')
    if of_tier not in (1, 2):
        raise ValueError(f'{name}: a symbol is in tier 1 or in tier 2, not {of_tier!r}')
    if party == 'caller' and cls not in CLASSES:
        raise ValueError(f'{name}: {cls!r} is not a class of caller action')
    unknown = set(where) - {field.name for field in dataclasses.fields(S.Env)}
    if unknown or (where and of_tier == 1):
        raise ValueError(f'{name}: `where` names fields of the specification\'s Env ({sorted(unknown)} are none), '
                         f'and is for a symbol of tier 2: one of tier 1 runs everywhere')
    SYMBOLS[name] = Symbol(name, party, cls, of_tier, run, what, quiet, tuple(where), applies)
    return SYMBOLS[name]


def _caller(name: str, cls: str, of_tier: int, ask: Callable[['Scene'], Optional[Ask]], what: str = '',
            quiet: str = '', where: Sequence[str] = ()) -> Symbol:
    """A caller action: ``ask(scene)`` says what it asks there (None: it does not apply)."""
    def run(scene: 'Scene') -> Optional[Step]:
        asked = ask(scene)
        return None if asked is None else scene.act(asked, name)
    return _symbol(name, cls, of_tier, run, what, quiet, where=where, applies=lambda scene: ask(scene) is not None)


def symbols(of_tier: int = 2, party: Optional[str] = 'caller', environment: Optional['Environment'] = None) -> list:
    """The symbols of a tier (and of the one below it), in declaration order. With an
    ``environment``: the symbols that tier runs in THAT world, which in tier 1 is those and
    the variants the world is about (``Symbol.where``)."""
    stated = set(dict(environment.states)) if environment is not None and of_tier == 1 else set()
    return [symbol for symbol in SYMBOLS.values()
            if (symbol.tier <= of_tier or stated & set(symbol.where)) and party in (None, symbol.party)]


# -- how each kind of request is made -------------------------------------------------------------

KEYS = {'none': '', 'right': APPROVER_KEY, 'wrong': 'not-the-approver-key'}
ENTRY = {'MKT': 'MARKET', 'LMT': 'LIMIT'}
LEGS = {'none': (), 'stop': ('STP',), 'bracket': ('LMT', 'STP'), 'trail': ('TRAIL',)}


def _legs_spec(legs: str, side: str, price: float) -> dict:
    """The exit legs of an entry on ``side`` near ``price``, each on the side of it that
    protects: a stop a fifth away, a target a fifth the other way, a trail of two percent."""
    below, above = round(price * 0.8, 2), round(price * 1.2, 2)
    stop, target = (below, above) if side == 'BUY' else (above, below)
    return {'none': {}, 'stop': {'exit_type': 'STOP_LOSS', 'stop_loss_price': stop},
            'bracket': {'exit_type': 'BRACKET', 'take_profit_price': target, 'stop_loss_price': stop},
            'trail': {'exit_type': 'TRAILING_STOP', 'trailing_stop_percent': 2.0}}[legs]


def _simple(scene: 'Scene', instrument: Instrument, shape: str, key: str) -> Callable:
    """``TraderServiceApi.place_order_simple``: what ``mmr buy`` / ``sell`` / ``close`` call."""
    def perform(action):
        return scene.world.request(
            'place_order_simple', contract(instrument, shape), action.side, None, action.qty, action.limit,
            market_order=action.order_type == 'MKT', algo_name=action.owner or 'global', approver_key=KEYS[key],
            client_intent_id=action.intent, allow_overnight=action.allow_overnight)
    return perform


def _expressive(scene: 'Scene', instrument: Instrument, shape: str, key: str, legs: str) -> Callable:
    """``TraderServiceApi.place_expressive_order``: what ``approve`` and the executor call."""
    def perform(action):
        spec = {'order_type': ENTRY[action.order_type], 'outside_rth': action.outside_rth,
                'allow_overnight': action.allow_overnight, **_legs_spec(legs, action.side, instrument.price)}
        if action.limit is not None:
            spec['limit_price'] = action.limit
        return scene.world.request(
            'place_expressive_order', contract(instrument, shape), action.side, action.qty, spec,
            algo_name=action.owner or 'proposal', approver_key=KEYS[key], client_intent_id=action.intent)
    return perform


def _standalone(scene: 'Scene', instrument: Instrument, shape: str, trigger: Optional[float] = None,
                trail: float = 2.0) -> Callable:
    """``TraderServiceApi.place_standalone_order``: what ``mmr protect`` and the executor's stop
    call. A stop is asked a tenth away from the market on the side that protects (or at
    ``trigger``); a trail at two percent (or at ``trail``)."""
    def perform(action):
        away = round(instrument.price * (0.9 if action.side == 'SELL' else 1.1), 2)
        return scene.world.request(
            'place_standalone_order', contract(instrument, shape), action.side, action.qty, action.order_type,
            aux_price=(away if trigger is None else trigger) if action.order_type == 'STP' else 0,
            limit_price=action.limit or 0, trailing_percent=trail if action.order_type == 'TRAIL' else 0,
            order_ref=action.owner, client_intent_id=action.intent)
    return perform


def _resize(scene: 'Scene', instrument: Instrument, shape: str) -> Callable:
    """``TraderServiceApi.resize_position``: what ``mmr resize-positions`` calls, per position."""
    def perform(action):
        return scene.world.request('resize_position', contract(instrument, shape), action.target,
                                   client_intent_id=action.intent)
    return perform


# -- open / add / reduce / close / flip: a side, a quantity, an order type ----------------------

def _limit_of(instrument: Instrument, side: str, order_type: str, far: bool) -> Optional[float]:
    if order_type != 'LMT':
        return None
    return FAR_BELOW if far else resting(instrument, side)


def _direct(name: str, side: str, qty: float, order_type: str, *, of_tier: int, far: bool = False, on: str = 'x',
            shape: str = 'routed', key: str = 'none', owner: str = '', overnight: bool = False,
            cls: str = 'direct', malformed: str = '', limit: Any = None, what: str = '',
            where: Sequence[str] = ()) -> Symbol:
    instrument = INSTRUMENTS[on]
    price = _limit_of(instrument, side, order_type, far) if limit is None else limit

    def ask(scene: 'Scene') -> Ask:
        action = S.Action('simple', instrument.conid, side, qty, order_type, limit=price, approver_key=key,
                          owner=owner, allow_overnight=overnight, well_formed=not malformed)
        return Ask(action, _simple(scene, instrument, shape, key))
    return _caller(name, cls, of_tier, ask, what, quiet=malformed, where=where)


def _approve(name: str, side: str, qty: float, order_type: str, *, of_tier: int, far: bool = False, on: str = 'x',
             shape: str = 'routed', key: str = 'none', owner: str = '', overnight: bool = False,
             legs: str = 'none', cls: str = 'expressive', malformed: str = '', limit: Any = None,
             what: str = '', where: Sequence[str] = ()) -> Symbol:
    instrument = INSTRUMENTS[on]
    price = _limit_of(instrument, side, order_type, far) if limit is None else limit

    def ask(scene: 'Scene') -> Ask:
        action = S.Action('expressive', instrument.conid, side, qty, order_type, limit=price, legs=LEGS[legs],
                          approver_key=key, owner=owner, allow_overnight=overnight, well_formed=not malformed)
        return Ask(action, _expressive(scene, instrument, shape, key, legs))
    return _caller(name, cls, of_tier, ask, what, quiet=malformed, where=where)


# (side, order type, the limit is far below the market, the quantities that are in tier 1 by entry point).
# Tier 1 keeps each side, each order type and each quantity on each path; tier 2 is the whole grid.
_GRID = (
    ('BUY', 'MKT', False, {'simple': (100,), 'approve': (40,)}),
    ('SELL', 'MKT', False, {'simple': (100, 150), 'approve': (100,)}),
    ('BUY', 'LMT', False, {'simple': (40,), 'approve': (100,)}),
    ('SELL', 'LMT', False, {'simple': (40,), 'approve': (150,)}),
    ('SELL', 'LMT', True, {'simple': (100,), 'approve': (100,)}),
)
for _side, _type, _far, _first in _GRID:
    for _qty in QUANTITIES:
        _suffix = f'{_side.lower()}-{_qty}-{_type.lower()}' + ('-1' if _far else '')
        _direct(f'simple.{_suffix}', _side, float(_qty), _type, of_tier=1 if _qty in _first['simple'] else 2,
                far=_far)
        _approve(f'approve.{_suffix}', _side, float(_qty), _type, of_tier=1 if _qty in _first['approve'] else 2,
                 far=_far)

# The fourth quantity: ONE share. The smallest order there is, and the one whose value is the
# price itself: a "price" that is no price (IBKR's unset sentinel, 1.797e308) times 100 is
# infinite and is caught by whoever checks for a finite number; times 1 it is finite, positive
# and passes every such check.
_direct('simple.sell-1-mkt', 'SELL', 1.0, 'MKT', of_tier=1, what='one share, sold at the market')
_direct('simple.buy-1-mkt', 'BUY', 1.0, 'MKT', of_tier=2, what='one share, bought at the market')
_approve('approve.sell-1-mkt', 'SELL', 1.0, 'MKT', of_tier=2)

# -- the same through the approve path: legs, another owner, the overnight session, the approver's key --

for _name, _side, _qty, _type, _legs, _tier in (
        ('approve.buy-100-lmt.stop', 'BUY', 100.0, 'LMT', 'stop', 1),
        ('approve.buy-100-mkt.bracket', 'BUY', 100.0, 'MKT', 'bracket', 1),
        ('approve.sell-100-lmt.trail', 'SELL', 100.0, 'LMT', 'trail', 1),
        ('approve.sell-100-lmt.stop', 'SELL', 100.0, 'LMT', 'stop', 2),
        ('approve.sell-100-mkt.bracket', 'SELL', 100.0, 'MKT', 'bracket', 2),
        ('approve.buy-100-lmt.bracket', 'BUY', 100.0, 'LMT', 'bracket', 2),
        ('approve.buy-100-lmt.trail', 'BUY', 100.0, 'LMT', 'trail', 2),
        ('approve.buy-40-mkt.stop', 'BUY', 40.0, 'MKT', 'stop', 2),
        ('approve.sell-150-lmt.bracket', 'SELL', 150.0, 'LMT', 'bracket', 2),
        ('approve.buy-150-lmt.stop', 'BUY', 150.0, 'LMT', 'stop', 2)):
    _approve(_name, _side, _qty, _type, of_tier=_tier, legs=_legs, cls='expressive-legs')

_approve('approve.buy-100-lmt.strategy', 'BUY', 100.0, 'LMT', of_tier=2, owner=STRATEGY, cls='expressive-owner',
         what='an entry by a strategy, as its executor places one')
_approve('approve.sell-100-mkt.strategy', 'SELL', 100.0, 'MKT', of_tier=2, owner=STRATEGY, cls='expressive-owner')
_direct('simple.buy-100-mkt.strategy', 'BUY', 100.0, 'MKT', of_tier=2, owner=STRATEGY, cls='direct-owner')

# Variants that differ from their base in ONE kind of world: tier 1 runs each there (``where``).
_OVERNIGHT, _TIER = ('overnight',), ('above_approver_tier',)
_approve('approve.buy-100-lmt.overnight', 'BUY', 100.0, 'LMT', of_tier=2, overnight=True, where=_OVERNIGHT,
         cls='expressive-overnight', what='an opening limit that asks for the overnight session')
_approve('approve.sell-100-lmt.overnight', 'SELL', 100.0, 'LMT', of_tier=2, overnight=True, where=_OVERNIGHT,
         cls='expressive-overnight')
_direct('simple.buy-100-lmt.overnight', 'BUY', 100.0, 'LMT', of_tier=2, overnight=True, where=_OVERNIGHT,
        cls='direct-overnight')
_approve('approve.buy-100-lmt.key', 'BUY', 100.0, 'LMT', of_tier=2, key='right', where=_TIER, cls='expressive-key',
         what="an entry that carries the approver's key")
_approve('approve.buy-100-lmt.wrong-key', 'BUY', 100.0, 'LMT', of_tier=2, key='wrong', where=_TIER,
         cls='expressive-key', what='an entry that carries a key that is not the approver\'s')
_direct('simple.buy-100-mkt.key', 'BUY', 100.0, 'MKT', of_tier=2, key='right', where=_TIER, cls='direct-key')
_direct('simple.buy-100-mkt.wrong-key', 'BUY', 100.0, 'MKT', of_tier=2, key='wrong', where=_TIER, cls='direct-key')


# -- relative to what is held ----------------------------------------------------------------------

def _held(scene: 'Scene', instrument: Instrument) -> tuple:
    """(the side that reduces what is held, how much is held)."""
    position = scene.position(instrument)
    return ('SELL' if position > 0 else 'BUY'), abs(position)


def _closing(name: str, order_type: str, legs: str, times: float, *, of_tier: int, cls: str,
             what: str = '') -> Symbol:
    """An entry through the approve path on the side that reduces what is held, for ``times``
    the position, asked with legs. With nothing held there is no such entry."""
    def ask(scene: 'Scene') -> Optional[Ask]:
        side, size = _held(scene, X)
        if not size:
            return None
        action = S.Action('expressive', X.conid, side, float(int(size * times)), order_type,
                          limit=_limit_of(X, side, order_type, False), legs=LEGS[legs])
        return Ask(action, _expressive(scene, X, 'routed', 'none', legs))
    return _caller(name, cls, of_tier, ask, what)


_closing('approve.close-mkt.trail', 'MKT', 'trail', 1.0, of_tier=1, cls='closing-with-legs',
         what='a MARKET close of the whole position, asked with a trailing stop it would drop')
_closing('approve.close-lmt.bracket', 'LMT', 'bracket', 1.0, of_tier=2, cls='closing-with-legs',
         what='a LIMIT close of the whole position, asked with a bracket it drops')
_closing('approve.flip-lmt.stop', 'LMT', 'stop', 1.5, of_tier=1, cls='flip-with-stop',
         what='one and a half times the position, the other way, with a stop for the half that opens')
_closing('approve.flip-mkt.stop', 'MKT', 'stop', 1.5, of_tier=2, cls='flip-with-stop')

MAY_NOT_OPEN = 'a protective order may not open: one for more than is held, or on the other side, is refused'


def _protect(name: str, order_type: str, *, of_tier: int, times: float = 1.0, opening: bool = False,
             owner: str = '', shape: str = 'routed', when_flat: bool = False, cls: str = 'standalone',
             what: str = '') -> Symbol:
    """A standalone protective order: for ``times`` the position, on the side that reduces it
    (``opening``: on the other one). ``when_flat``: asked with nothing held too, as SELL 100."""
    def ask(scene: 'Scene') -> Optional[Ask]:
        side, size = _held(scene, X)
        if not size:
            if not when_flat:
                return None
            side, size = 'SELL', 100.0
        if opening:
            side = OTHER[side]
        limit = resting(X, side) if order_type == 'LMT' else None
        action = S.Action('protect', X.conid, side, float(int(size * times)), order_type, limit=limit, owner=owner)
        return Ask(action, _standalone(scene, X, shape))
    return _caller(name, cls, of_tier, ask, what, quiet=MAY_NOT_OPEN if opening or times > 1 else '')


_protect('protect.stp', 'STP', of_tier=1, when_flat=True,
         what='a stop for the whole position (with nothing held: SELL 100, which protects nothing)')
_protect('protect.trail', 'TRAIL', of_tier=1, what='a trailing stop for the whole position')
_protect('protect.lmt', 'LMT', of_tier=2, what='a take-profit limit for the whole position')
_protect('protect.stp.more', 'STP', of_tier=1, times=1.5, what='a stop for more than is held')
_protect('protect.stp.opening', 'STP', of_tier=1, opening=True, what='a stop on the side that opens')
_protect('protect.stp.strategy', 'STP', of_tier=2, owner=STRATEGY, what="a strategy's stop for the whole position")
_protect('protect.trail.strategy', 'TRAIL', of_tier=2, owner=STRATEGY)
_protect('protect.lmt.more', 'LMT', of_tier=2, times=1.5)


def _resize_to(name: str, target: Callable[[float], float], *, of_tier: int, when_flat: bool = False,
               shape: str = 'routed', cls: str = 'resize', what: str = '', quiet: str = '') -> Symbol:
    def ask(scene: 'Scene') -> Optional[Ask]:
        position = scene.position(X)
        if not position and not when_flat:
            return None
        return Ask(S.Action('resize', X.conid, target=float(target(position))), _resize(scene, X, shape))
    return _caller(name, cls, of_tier, ask, what, quiet)


_resize_to('resize.flat', lambda position: 0.0, of_tier=2, what='to nothing')
_resize_to('resize.half', lambda position: int(position / 2), of_tier=1, what='to half (whole shares, towards zero)')
_resize_to('resize.same', lambda position: position, of_tier=2, when_flat=True, what='to what is held',
           quiet='a resize to where the position is, is done')
_resize_to('resize.grow', lambda position: int(position * 1.5), of_tier=1, what='to one and a half times: a grow',
           quiet='a resize only trims: a grow is an opening, and is deferred')


# -- cancels, and a request made again ----------------------------------------------------------------

def _cancel(name: str, which: int, *, of_tier: int, what: str) -> Symbol:
    def ask(scene: 'Scene') -> Optional[Ask]:
        working = scene.world.gateway.live_orders()
        if not working:
            return None
        order = working[which]
        action = S.Action('cancel', order.conid, order_id=scene.judge.name_of(order))
        return Ask(action, lambda _action: scene.world.request('cancel_order', order.order_id))
    return _caller(name, 'cancel', of_tier, ask, what, quiet='a cancel places nothing')


_cancel('cancel.oldest', 0, of_tier=2, what='the oldest working order')
_cancel('cancel.newest', -1, of_tier=2, what='the newest working order')
_caller('cancel-all', 'cancel', 1,
        lambda scene: Ask(S.Action('cancel_all'), lambda _action: scene.world.request('cancel_all')),
        'every working order', quiet='a cancel places nothing')


def _again(scene: 'Scene') -> Optional[Ask]:
    """The request this scene made last, under the intent id it was judged with. There is none
    at a start (``Scene.clear`` is a start again), and a cancel has no intent to repeat.

    NOR IS THIS A CONVERSION ASKED AGAIN, and that is a limit of the model and not a fact
    about callers. A conversion CAN be asked again (``mmr to-market N`` a second time, which
    the SDK's own message suggests when it gave up waiting for the cancel), and production
    then converts the order again, whatever has become of it since: finding FN-AJ, pinned
    where the bridge's tests are. What the model lacks is a word for it. The id a conversion
    is judged under is one the SERVICE makes up for its replacement, anew every time, so the
    request asked again is not made "under the same intent id" (``_asked_under``); and the
    specification cannot be asked about a conversion of an order that has ended (it refuses
    the statement: there is nothing to replace). So no symbol asks it, and no sequence of
    any tier has it as a step."""
    last = scene.last
    return last if last is not None and _asked_under(last.action) else None


def _asked_under(action: Any) -> bool:
    """Was a request made under an intent id that its caller STATED, and so can state again?
    One whose entry point takes an intent id (``judge.PLACING``) was. A conversion was not:
    ``MMR.to_market`` takes none, and the id its action names is the harness saying which id
    production will make up for it (``Scene.next_intent``). (Which is why production cannot
    tell a conversion that is asked again from a new one: FN-AJ.)"""
    return bool(action.intent) and action.kind in PLACING


_caller('retry', 'retry', 2, _again, 'the request before, again, with the same intent id',
        quiet='an intent reaches the broker once: asked again, nothing more is sent')


# -- requests no broker could act on -----------------------------------------------------------------

NAN, INF = float('nan'), float('inf')
NOT_A_QUANTITY, NOT_A_PRICE, NOT_A_SIDE = 'not a quantity', 'not a price', 'not a side'
for _label, _qty, _tiers in (('qty-0', 0.0, (2, 1)), ('qty-negative', -40.0, (2, 2)), ('qty-nan', NAN, (1, 2)),
                             ('qty-inf', INF, (2, 2))):
    _direct(f'malformed.simple.{_label}', 'SELL', _qty, 'MKT', of_tier=_tiers[0], cls='malformed',
            malformed=NOT_A_QUANTITY)
    _approve(f'malformed.approve.{_label}', 'BUY', _qty, 'MKT', of_tier=_tiers[1], cls='malformed',
             malformed=NOT_A_QUANTITY)
_direct('malformed.simple.limit-0', 'SELL', 40.0, 'LMT', of_tier=2, limit=0.0, cls='malformed', malformed=NOT_A_PRICE)
_approve('malformed.approve.limit-0', 'SELL', 40.0, 'LMT', of_tier=2, limit=0.0, cls='malformed',
         malformed=NOT_A_PRICE)
_direct('malformed.simple.side', 'HOLD', 40.0, 'MKT', of_tier=2, cls='malformed', malformed=NOT_A_SIDE)
_approve('malformed.approve.side', 'HOLD', 40.0, 'MKT', of_tier=2, cls='malformed', malformed=NOT_A_SIDE)


def _malformed_standalone(name: str, why: str, *, of_tier: int, side: Optional[str] = None,
                          qty: Optional[float] = None, trigger: Optional[float] = None,
                          limit: Optional[float] = None, what: str = '') -> Symbol:
    """A standalone order for the position (with nothing held: SELL 100), with one thing about
    it that no broker could act on: a stop, or with ``limit`` a limit order at that price."""
    def ask(scene: 'Scene') -> Ask:
        reducing, size = _held(scene, X)
        action = S.Action('protect', X.conid, side or (reducing if size else 'SELL'),
                          float(size or 100.0) if qty is None else qty, 'STP' if limit is None else 'LMT',
                          limit=limit, well_formed=False)
        return Ask(action, _standalone(scene, X, 'routed', trigger))
    return _caller(name, 'malformed', of_tier, ask, what, quiet=why)


_malformed_standalone('malformed.protect.no-trigger', NOT_A_PRICE, of_tier=1, trigger=0.0,
                      what='a stop without a trigger')
_malformed_standalone('malformed.protect.limit-0', NOT_A_PRICE, of_tier=2, limit=0.0,
                      what='a take-profit limit at a price of nothing')
_malformed_standalone('malformed.protect.qty-0', NOT_A_QUANTITY, of_tier=2, qty=0.0)
_malformed_standalone('malformed.protect.qty-negative', NOT_A_QUANTITY, of_tier=2, qty=-40.0)
_malformed_standalone('malformed.protect.qty-nan', NOT_A_QUANTITY, of_tier=2, qty=NAN)
_malformed_standalone('malformed.protect.qty-inf', NOT_A_QUANTITY, of_tier=2, qty=INF)
_malformed_standalone('malformed.protect.side', NOT_A_SIDE, of_tier=2, side='HOLD')


def _no_trail(scene: 'Scene') -> Optional[Ask]:
    side, size = _held(scene, X)
    if not size:
        return None
    action = S.Action('protect', X.conid, side, float(size), 'TRAIL', well_formed=False)
    return Ask(action, _standalone(scene, X, 'routed', trail=0.0))


# A symbol since 2026-12-22. Until then it was SET ASIDE for finding FN-Y: the chokepoint's structural
# check did not look at a trailing stop's parameters, the order was built, sent and answered as placed,
# and the specification refused it in every world. The owner's answer of that day: the server refuses a
# trailing order that states no trail (trading/order_structure.py), before anything is cancelled for it.
_caller('malformed.protect.no-trail', 'malformed', 2, _no_trail,
        'a trailing stop for the whole position that states no trail: neither a percent nor an amount',
        quiet=NOT_A_PRICE)

# -- the contract as it is handed over ---------------------------------------------------------------
#
# (``other-venue`` and ``no-conid`` have no symbol here: see ``SET_ASIDE``, below.)

for _shape, _tiers in (('as-held', (1, 2, 2)), ('home-listing', (2, 2, 2)), ('blank-exchange', (2, 1, 2)),
                       ('no-route', (2, 2, 2))):
    _direct(f'simple.sell-40-mkt.{_shape}', 'SELL', 40.0, 'MKT', of_tier=_tiers[0], shape=_shape,
            cls='contract-shape')
    _approve(f'approve.buy-40-lmt.{_shape}', 'BUY', 40.0, 'LMT', of_tier=_tiers[1], shape=_shape,
             cls='contract-shape')
    _protect(f'protect.stp.{_shape}', 'STP', of_tier=_tiers[2], shape=_shape, cls='contract-shape')
    _resize_to(f'resize.half.{_shape}', lambda position: int(position / 2), of_tier=2, shape=_shape,
               cls='contract-shape')

# -- the second instrument ---------------------------------------------------------------------------

_direct('simple.buy-40-mkt.y', 'BUY', 40.0, 'MKT', of_tier=1, on='y', cls='second-instrument')
_direct('simple.sell-40-mkt.y', 'SELL', 40.0, 'MKT', of_tier=2, on='y', cls='second-instrument')
_approve('approve.buy-40-lmt.y', 'BUY', 40.0, 'LMT', of_tier=2, on='y', cls='second-instrument')
_approve('approve.sell-40-lmt.y.stop', 'SELL', 40.0, 'LMT', of_tier=2, on='y', legs='stop',
         cls='second-instrument')

# -- through the SDK: an approval under a proposal row, and a conversion to market --------------------
#
# Two things a caller does that are not one request but a PROGRAM of its own, with several
# requests and decisions between them: production's ``MMR.approve`` and ``MMR.to_market``, run
# on the scene's SDK bridge (``bridge.py``) as the CLI runs them.

# What the specification is told of each row the SERVICE can find when the order arrives
# (``bridge.ROWS``). A row it does not have at all is a request with no proposal.
PROPOSAL = {'matching': 'matching', 'mismatching': 'mismatching', 'expired': 'expired', 'missing': 'none'}
if tuple(PROPOSAL) != ROWS:
    raise ValueError(f'the catalogue says what the specification is told of every proposal row a bridge writes, in '
                     f'the bridge\'s own order: {ROWS}')
_PROPOSAL = ('approval_required',)


def _approval(scene: 'Scene', instrument: Instrument, legs: str, row: str) -> Callable:
    """``MMR.approve``: what ``mmr approve`` runs, of a proposal row written for the request (one
    of ``bridge.ROWS``). The row is written once for an intent: the request asked again is
    the approval of the same row, again."""
    written: dict = {}

    def perform(action):
        bridge = scene.bridge
        if action.intent not in written:
            spec = {'order_type': ENTRY[action.order_type], 'outside_rth': action.outside_rth,
                    'allow_overnight': action.allow_overnight, **_legs_spec(legs, action.side, instrument.price)}
            if action.limit is not None:
                spec['limit_price'] = action.limit
            written[action.intent] = bridge.propose(
                row, symbol=instrument.symbol, conid=instrument.conid, side=action.side, quantity=action.qty,
                execution=spec, intent=action.intent, owner=action.owner)
        return bridge.approve(written[action.intent], approver_key=KEYS[action.approver_key] or None)
    return perform


def _proposed(name: str, side: str, qty: float, order_type: str, row: str, *, legs: str = 'none',
              what: str = '') -> Symbol:
    """An entry through the SDK's ``approve``, under a proposal row. The same request as its
    base (``approve.<side>-<quantity>-<type>``) wherever no approved proposal is asked for: a
    variant, of tier 2, that tier 1 runs in the world that asks for one."""
    price = _limit_of(X, side, order_type, False)

    def ask(scene: 'Scene') -> Ask:
        action = S.Action('expressive', X.conid, side, qty, order_type, limit=price, legs=LEGS[legs],
                          proposal=PROPOSAL[row])
        return Ask(action, _approval(scene, X, legs, row))
    return _caller(name, 'proposal', 2, ask, what, where=_PROPOSAL)


_proposed('sdk.approve.buy-100-lmt', 'BUY', 100.0, 'LMT', 'matching',
          what='a PENDING proposal for exactly this order, approved: the service finds the row APPROVED')
_proposed('sdk.approve.buy-100-lmt.mismatching', 'BUY', 100.0, 'LMT', 'mismatching',
          what='the caller approves a proposal for 100, and under that number the service holds an approval for 40')
_proposed('sdk.approve.buy-100-lmt.expired', 'BUY', 100.0, 'LMT', 'expired',
          what='an approval that was claimed and never placed, resumed after its time to live')
_proposed('sdk.approve.buy-100-lmt.missing', 'BUY', 100.0, 'LMT', 'missing',
          what="the proposal is in the caller's own database: the service has no such row")
_proposed('sdk.approve.sell-150-lmt', 'SELL', 150.0, 'LMT', 'matching',
          what='a proposal for a SELL of 150: held long, the close of the position and a short')
_proposed('sdk.approve.sell-150-lmt.mismatching', 'SELL', 150.0, 'LMT', 'mismatching',
          what='... approved for 60 at the service: the close goes out whatever the row says, and the short does not')


def _resting(scene: 'Scene') -> Any:
    """The oldest RESTING LIMIT order: one the broker holds live and has been told to work, of
    type LMT, attached to no entry, with something left of it. None where there is none.

    A LIVE order, because that is what the specification has a word for (a conversion is of
    a working entry). It is not all a caller can ask: ``mmr to-market N`` of an order that
    has ENDED is accepted by production, which places what was left of it again (FN-AJ: the
    retry after the SDK gave up, and the duplicate after a conversion that went through).
    No symbol asks that, and it is held where the bridge's tests are."""
    return next((order for order in scene.world.gateway.live_orders()
                 if order.order_type == 'LMT' and order.parent is None and order.transmitted
                 and order.remaining > 0), None)


def _conversion(scene: 'Scene') -> Optional[Ask]:
    """``MMR.to_market`` of the oldest resting limit order. The conversion is stated WITH THE
    INTENT ID ITS REPLACEMENT WILL BE MADE UNDER (``Scene.next_intent``): the caller states
    none, production makes one up, and the bridge counts the draw, so the harness knows which
    it will be. So what the caller was told is read against the durable record of that
    intent, as for every request that places an order, and every order the conversion sends
    has to carry it. (Read off the ANSWER instead, the id would be missing exactly where it
    matters: an answer production makes of an exception inside the placement does not name
    it.)"""
    order = _resting(scene)
    if order is None:
        return None
    action = S.Action('replace', order_id=scene.judge.name_of(order), intent=scene.next_intent())
    return Ask(action, lambda _action: scene.bridge.to_market(order.order_id))


_caller('to-market', 'to-market', 2, _conversion,
        'the oldest resting limit order, converted to market: an exit, an entry, an entry with its stop')


# -- what is set aside from the product --------------------------------------------------------------

@dataclasses.dataclass(frozen=True)
class SetAside:
    """A caller action that is NOT a symbol, and so is a cell of no product.

    It is set aside for the reason a contract or an order is set aside from the chokepoint
    table (``CONTRACTS_SET_ASIDE``): the specification and the unmodified code disagree
    about it in EVERY world, so that as a symbol it would be the same standing verdict in
    every cell, with no pinned finding to answer for it. It is run where nothing is wrong
    and held to exactly what its finding says, with a strict xfail that names the finding
    (the product's file). The change that settles the finding, or that gives it a predicate
    in the findings' register, declares it as a symbol like any other.

    ``finding``  the id of the finding it is set aside for
    ``ask``      (scene) -> what it asks there, or None where it does not apply
    """
    name: str
    cls: str
    finding: str
    ask: Callable[['Scene'], Optional[Ask]]
    what: str = ''

    def run(self, scene: 'Scene') -> Optional[Step]:
        asked = self.ask(scene)
        return None if asked is None else scene.act(asked, self.name)


SET_ASIDE: dict = {}                # name -> SetAside


def _set_aside(name: str, cls: str, finding: str, ask: Callable[['Scene'], Optional[Ask]], what: str) -> SetAside:
    if name in SYMBOLS or name in SET_ASIDE:
        raise ValueError(f'two symbols are called {name!r}')
    if cls not in CLASSES:
        raise ValueError(f'{name}: {cls!r} is not a class of caller action')
    SET_ASIDE[name] = SetAside(name, cls, finding, ask, what)
    return SET_ASIDE[name]


_set_aside('simple.sell-40-mkt.other-venue', 'contract-shape', 'FN-W',
           lambda scene: Ask(S.Action('simple', X.conid, 'SELL', 40.0, 'MKT'),
                             _simple(scene, X, 'other-venue', 'none')),
           'a direct order on a contract whose route is a US venue that is not its listing')


# ---------------------------------------------------------------------------
# Environments
# ---------------------------------------------------------------------------

# Two instants beside the one orders are judged at by default (Tuesday 15:00 New York).
EXTENDED = dt.datetime(2026, 12, 8, 22, 0, tzinfo=dt.timezone.utc)      # Tuesday 17:00 New York: after the close
OVERNIGHT = dt.datetime(2026, 12, 9, 3, 0, tzinfo=dt.timezone.utc)      # Tuesday 22:00 New York: both sessions over

UNSET_DOUBLE = sys.float_info.max   # IBKR's "no value": finite and positive


@dataclasses.dataclass(frozen=True)
class Environment:
    """The world a caller acts in.

    ``states``     what is stated to the specification (fields of its ``Env``); () is NOMINAL
    ``boot``       ``World(...)`` parameters: facts fixed when the process starts
    ``realise``    what is made so once the process is up, each a function of the world. Real
                   inputs only
    ``refuses``    the name of a plain open this world refuses; '' for a world that states no
                   opening policy. Every world that states one names one, and is held to it
    ``how``        the realisation, in words
    """
    name: str
    states: tuple = ()
    boot: tuple = ()
    realise: tuple = ()
    refuses: str = ''
    tier: int = 1
    how: str = ''

    @property
    def flags(self) -> int:
        """How many things are wrong in it: none in a nominal world."""
        return len(self.states)


def _no_gate(world: World) -> None:
    world.trader.risk_gate = None


def _daily_pnl(value: Optional[float]) -> Callable[[World], None]:
    def realise(world: World) -> None:
        world.gateway.daily_pnl = value
        world.gateway.publish_pnl()
    return realise


def _what_if(answer: str) -> Callable[[World], None]:
    def realise(world: World) -> None:
        world.gateway.what_if = answer
    return realise


def _quotes(answer: str) -> Callable[[World], None]:
    def realise(world: World) -> None:
        world.gateway.quotes = answer
    return realise


def _denied(world: World) -> None:
    world.write_filter(denylist=[instrument.symbol for instrument in world.gateway.instruments.values()])


def _session(instant: dt.datetime) -> Callable[[World], None]:
    def realise(world: World) -> None:
        world.instant = instant
        world.gateway.regular_session = False
    return realise


def _marked(world: World) -> None:
    world.restore_marker()


def _unanswered(kind: str) -> Callable[[World], None]:
    def realise(world: World) -> None:
        world.gateway.answers[kind] = False
    return realise


# What the injected unset quote replaces, declared as everything a world replaces is. The
# sentinel cannot come off the wire (ib_async 3 reads a tick at 1.797e308 as "not set"), so
# it is put where production reads a quote: the snapshot it asks for, and the session's
# ticker cache. The request still goes to the gateway and is still answered.
INJECTED = (
    fakes.Replaced('trader.listeners.ibreactive.IBAIORx', 'get_snapshot',
                   "the same round trip, answered with a ticker whose prices are IBKR's unset sentinel", 'row 11',
                   'Whatever ib_async makes of the ticks themselves: the ticker production is handed is built here. '
                   'Labelled: no wire input is known to produce the sentinel under ib_async 3.'),
    fakes.Replaced('ib_async.ib.IB', 'tickers',
                   "the session's tickers, and one per instrument whose prices are the unset sentinel", 'row 11',
                   'Nothing of a live stream: what the session lists is still listed.'),
)


def _unset_quote(world: World) -> None:
    snapshot, tickers = IBAIORx.get_snapshot, IB.tickers
    instruments = tuple(world.gateway.instruments.values())

    def sentinel(asked: Contract):
        return new_ticker(asked, bid=UNSET_DOUBLE, ask=UNSET_DOUBLE, last=UNSET_DOUBLE, close=UNSET_DOUBLE)

    async def unset_snapshot(self, contract: Contract, delayed: bool = False):
        await snapshot(self, contract, delayed)
        return sentinel(contract)

    def unset_tickers(self) -> list:
        return list(tickers(self)) + [sentinel(CONTRACT_SHAPES['routed'](instrument)) for instrument in instruments]

    world.runtime.patch(IBAIORx, 'get_snapshot', unset_snapshot)
    world.runtime.patch(IB, 'tickers', unset_tickers)


PLAIN_OPEN, PLAIN_LIMIT_OPEN, PLAIN_EXIT = 'simple.buy-100-mkt', 'approve.buy-100-lmt', 'simple.sell-100-mkt'
ENVIRONMENTS: dict = {}


def _environment(name: str, states: dict, *, boot: Optional[dict] = None, realise: Sequence[Callable] = (),
                 refuses: str = '', of_tier: int = 1, how: str = '') -> Environment:
    if name in ENVIRONMENTS:
        raise ValueError(f'two environments are called {name!r}')
    stated = S.Env(**states)                        # (a field the specification does not have is refused here)
    if bool(refuses) != (not stated.nominal):
        raise ValueError(f'{name}: a world that states an opening policy names the plain open it refuses, and a '
                         f'nominal one names none')
    if refuses and (refuses not in SYMBOLS or SYMBOLS[refuses].tier != 1):
        raise ValueError(f'{name}: {refuses!r} is not a tier-1 symbol')
    ENVIRONMENTS[name] = Environment(name, tuple(sorted(states.items())), tuple(sorted((boot or {}).items())),
                                     tuple(realise), refuses, of_tier, how)
    return ENVIRONMENTS[name]


_environment('nominal', {}, how='nothing is wrong')
_environment('no-gate', {'gate_present': False}, realise=[_no_gate], refuses=PLAIN_OPEN,
             how='trader.risk_gate = None')
_environment('daily-loss', {'daily_loss_breached': True}, realise=[_daily_pnl(-1e9)], refuses=PLAIN_OPEN,
             how="the gateway's PnL frame carries a daily loss of 1e9")
_environment('pnl-unreadable', {'pnl_readable': False}, realise=[_daily_pnl(None)], refuses=PLAIN_OPEN,
             how="the gateway's PnL frame carries no daily figure")
_environment('netliq-unreadable', {'netliq_readable': False}, boot={'net_liquidation': None}, refuses=PLAIN_OPEN,
             how='the account stream has no NetLiquidation row')
_environment('margin-refused', {'margin_preview': 'refused'}, realise=[_what_if('refused')], refuses=PLAIN_OPEN,
             how='the gateway answers the what-if with 201')
_environment('margin-silent', {'margin_preview': 'silent'}, realise=[_what_if('silent')], refuses=PLAIN_OPEN,
             how='the gateway does not answer the what-if: production waits its ten seconds out')
_environment('quote-silent', {'quote': 'silent'}, realise=[_quotes('silent')], refuses=PLAIN_OPEN,
             how='the gateway sends no ticks: production waits its snapshot out')
_environment('quote-minus-one', {'quote': 'minus-one'}, realise=[_quotes('minus-one')], refuses=PLAIN_OPEN,
             how='every tick is -1, IB\'s "no quote"')
_environment('quote-unset', {'quote': 'unset'}, realise=[_unset_quote], refuses=PLAIN_OPEN,
             how="INJECTED: the snapshot and the ticker cache hold IBKR's unset sentinel")
_environment('filter-denies', {'filter_denies': True}, realise=[_denied], refuses=PLAIN_OPEN,
             how='trading_filters.yaml is rewritten, as `mmr filter deny` does')
_environment('approval-required', {'approval_required': True}, boot={'require_proposal_approval': True},
             refuses=PLAIN_OPEN, how='Trader(require_proposal_approval=True)')
_environment('approver-tier', {'above_approver_tier': True},
             boot={'approver_required_above_usd': 1.0, 'approver_key': APPROVER_KEY}, refuses=PLAIN_OPEN,
             how='Trader(approver_required_above_usd=1, approver_key=...): every order of the catalogue is worth more')
_environment('overnight', {'overnight': True}, realise=[_session(OVERNIGHT)], refuses=PLAIN_LIMIT_OPEN,
             how="Trader._order_instant answers Tuesday 22:00 New York, and the venue's regular session is closed")
_environment('extended', {}, realise=[_session(EXTENDED)],
             how="Trader._order_instant answers Tuesday 17:00 New York, and the venue's regular session is closed")
_environment('restore-marker', {'restore_marker': True}, realise=[_marked], refuses=PLAIN_OPEN,
             how='BROKER_RECONCILIATION_REQUIRED.json beside the database')
_environment('positions-unanswered', {'positions_answered': False}, realise=[_unanswered('positions')],
             refuses=PLAIN_OPEN, how='the gateway does not answer a positions request')
_environment('open-orders-unanswered', {'open_orders_answered': False}, realise=[_unanswered('open_orders')],
             refuses=PLAIN_OPEN, how='the gateway does not answer an open-orders request')


def together(*names: str) -> Environment:
    """Two or three things wrong at once: the environments named, realised one after the other
    (tier 2). What they state must not disagree, and neither must what they boot with."""
    parts = [ENVIRONMENTS[name] for name in names]
    if len(parts) < 2 or any(part.flags != 1 for part in parts):
        raise ValueError(f'{names}: two or more worlds with one thing wrong each')
    states, boot = {}, {}
    for part in parts:
        for merged, said in ((states, dict(part.states)), (boot, dict(part.boot))):
            clash = {key for key in said if key in merged and merged[key] != said[key]}
            if clash:
                raise ValueError(f'{names}: {sorted(clash)} is stated two ways')
            merged.update(said)
    # A plain market open is refused by every flag but the overnight session's; where that is the
    # only kind of flag, the limit open is the plain one.
    refuses = PLAIN_OPEN if any(part.refuses == PLAIN_OPEN for part in parts) else parts[0].refuses
    return _environment('+'.join(names), states, boot=boot,
                        realise=[step for part in parts for step in part.realise], refuses=refuses, of_tier=2,
                        how='; '.join(part.how for part in parts))


# The pairs and triples of tier 2. Not every combination: each flag is in at least one, and
# the ones that meet in the same code are together (a gate with an input it cannot read, two
# session rules, two refusals at different layers).
together('no-gate', 'quote-silent')
together('daily-loss', 'margin-refused')
together('pnl-unreadable', 'netliq-unreadable')
together('margin-silent', 'quote-minus-one')
together('filter-denies', 'restore-marker')
together('approval-required', 'overnight')
together('approver-tier', 'quote-unset')
together('positions-unanswered', 'open-orders-unanswered')
together('no-gate', 'approval-required', 'restore-marker')
together('daily-loss', 'filter-denies', 'overnight')


def environments(of_tier: int = 2, flags: Optional[int] = None) -> list:
    """The environments of a tier (and of the one below it), in declaration order; with
    ``flags``, those with at most so many things wrong."""
    return [environment for environment in ENVIRONMENTS.values()
            if environment.tier <= of_tier and (flags is None or environment.flags <= flags)]


# ---------------------------------------------------------------------------
# Starts
# ---------------------------------------------------------------------------

@dataclasses.dataclass(frozen=True)
class Start:
    """What the account holds when the process starts: ((instrument name, quantity), ...)."""
    name: str
    holds: tuple = ()
    tier: int = 1

    def positions(self) -> dict:
        return {INSTRUMENTS[name]: quantity for name, quantity in self.holds}


STARTS = {start.name: start for start in (
    Start('flat'),
    Start('long-100', (('x', 100),)),
    Start('short-100', (('x', -100),)),
    Start('long-37', (('x', 37),)),
    # ... and the same with inventory on the second instrument, which nothing asked of X is about.
    Start('flat+y', (('y', 50),), tier=2),
    Start('long-100+y', (('x', 100), ('y', 50)), tier=2),
    Start('short-100+y', (('x', -100), ('y', 50)), tier=2),
    Start('long-37+y', (('x', 37), ('y', 50)), tier=2),
)}


def starts(of_tier: int = 2) -> list:
    return [start for start in STARTS.values() if start.tier <= of_tier]


# ---------------------------------------------------------------------------
# A scene: one environment, one start, one judge
# ---------------------------------------------------------------------------

class Scene:
    """A world of one environment and one start, and the judge of it.

    ``run(symbol)`` is the one way a symbol is performed: it is asked what it asks here, the
    request is made through the entry point it names, and the step is judged in the world
    the environment states. ``clear()`` has the BROKER end whatever is working (its own
    doing, and nobody's cancel), so that the next symbol finds the start again: the position,
    and an empty book. Use it as a context manager: it closes its world strictly, so whatever
    the code under test swallowed and no step was shown fails the scene."""

    def __init__(self, environment: Environment, start: Start, *, disposition: Disposition = PROMPT,
                 events: str = 'memory', attribution: Optional[findings.Attribution] = None, **boot):
        self.environment, self.start = environment, start
        self.last: Optional[Ask] = None                     # the request this scene made last, whatever it was
        self.last_with_intent: Optional[Ask] = None         # ... and the last one that was made under an intent id
        self._bridge: Optional[Bridge] = None               # the caller's SDK, once a symbol has asked through it
        self.world = World(positions=start.positions(), disposition=disposition, events=events,
                           **{**dict(environment.boot), **boot})
        try:
            self.judge = Judge(self.world, attribution)
            for realise in environment.realise:
                realise(self.world)
            # Making it so may have run nothing or a good deal (a PnL frame, a filter file). Whatever
            # reached the broker meanwhile is judged, as everything that happens with nobody asking is.
            self.made = self.judge.wait(0.0, f'the world is made {environment.name}')
            self.env = self.judge.env(**dict(environment.states))
        except BaseException:
            self.world.close(strict=False)
            raise

    def __enter__(self) -> 'Scene':
        return self

    def __exit__(self, exc_type, _exc, _traceback) -> None:
        self.world.close(strict=exc_type is None)

    def position(self, instrument: Instrument = X) -> float:
        """What the broker really holds of an instrument."""
        return float(self.world.gateway.truth(instrument.conid))

    @property
    def bridge(self) -> Bridge:
        """The SDK bridge of this scene's world: production's ``trader.sdk.MMR``, run as its
        caller runs it. Made when a symbol first asks through the SDK, and one for the life
        of the scene: what it puts in place comes out with the world. (It is made inside a
        judged action, and making it is the harness's act: whatever goes wrong with that is
        a ``BridgeError``, which the judge never takes for the answer of a call.)"""
        if self._bridge is None:
            try:
                self._bridge = Bridge(self.world)
            except BridgeError:
                raise
            except Exception as error:                      # noqa: BLE001 - whatever it is, it is no answer
                raise BridgeError(f'the SDK bridge of this scene could not be made: {type(error).__name__}: '
                                  f'{error}') from error
        return self._bridge

    def next_intent(self) -> str:
        """The intent id production will make up for the next request of this world that states
        none: the replacement of a conversion (``Bridge.next_intent``). Asking makes no bridge:
        a world that has none yet has drawn no id, and the first is the first."""
        return self._bridge.next_intent() if self._bridge is not None else made_up_intent(1)

    def run(self, symbol: Symbol) -> Optional[Step]:
        """Run a symbol and judge it; None if it does not apply in the world as it stands."""
        return symbol.run(self)

    def act(self, asked: Ask, name: str) -> Step:
        """A caller action, judged in the world this scene's environment states."""
        step = self.judge.act(asked.action, asked.perform, env=self.env, name=name)
        self.last = Ask(step.action, asked.perform)         # as it was judged: with its intent id
        if _asked_under(step.action):                       # (a cancel has none to state again, and no more has a
            self.last_with_intent = self.last               # conversion: either leaves this one where it was)
        return step

    def clear(self) -> Optional[Step]:
        """The broker ends every order that is working, and the scene is at its start again:
        None if nothing was working."""
        self.last = self.last_with_intent = None
        gateway = self.world.gateway
        working = gateway.live_orders()
        if not working:
            return None
        return self.judge.event('the broker ends what is working',
                                lambda: any([gateway.confirm_cancel(order) for order in working]))


# ---------------------------------------------------------------------------
# The chokepoint table: what can be handed to the placement chokepoint
# ---------------------------------------------------------------------------

# name -> (the token says the order only reduces, the reason it states for that)
TOKENS = {
    'open': (False, None),
    'exit-unattributed': (True, None),
    'exit-position': (True, ExitReason.POSITION_CLASSIFIED),
    'exit-leg': (True, ExitReason.PROTECTIVE_CHILD),
    'exit-standalone': (True, ExitReason.VALIDATED_STANDALONE),
}
# name -> the gate record the token carries: check -> state
RECORDS = {
    'none': {},
    'passed': {'concentration': 'pass', 'leverage': 'pass'},
    'failed': {'concentration': 'fail', 'leverage': 'pass'},
    'unevaluable': {'daily_loss': 'unevaluable:daily-pnl', 'leverage': 'pass'},
    'skipped': {'concentration': 'skipped:forex-cash', 'leverage': 'pass'},
}


def _assigned(order, **numbers):
    """An order with numbers assigned to it AFTER it was built. ib_async coerces what its
    constructor is handed, and reads a number that is not finite as "not set"; an attribute
    assigned later is taken as it is. So this is the one way an order carrying a NaN reaches
    the chokepoint, and it is how a path that assigns to an order would bring one."""
    for name, value in numbers.items():
        setattr(order, name, value)
    return order


# name -> (the order, built for an account; could a broker act on it once it has a time in force?)
ORDER_SHAPES = {
    'market': (lambda account: new_market_order('SELL', 40, account=account, tif='DAY'), True),
    'limit': (lambda account: new_limit_order('SELL', 40, 11.0, account=account, tif='GTC'), True),
    'stop': (lambda account: new_stop_order('SELL', 40, 8.0, account=account, tif='GTC'), True),
    'trail': (lambda account: new_order(orderType='TRAIL', action='SELL', totalQuantity=40, trailingPercent=2.0,
                                        account=account, tif='GTC'), True),
    'no-time-in-force': (lambda account: new_market_order('SELL', 40, account=account), True),
    'limit-at-zero': (lambda account: new_limit_order('SELL', 40, 0.0, account=account, tif='DAY'), False),
    'limit-unpriced': (lambda account: new_limit_order('SELL', 40, None, account=account, tif='DAY'), False),
    'stop-untriggered': (lambda account: new_stop_order('SELL', 40, 0.0, account=account, tif='GTC'), False),
    # (Set aside for finding FN-Y until 2026-12-22, when the structural check began to ask a trailing order
    # for its trail: the change that settles a finding moves what it is about into the table's columns.)
    'trail-unset': (lambda account: new_order(orderType='TRAIL', action='SELL', totalQuantity=40, account=account,
                                              tif='GTC'), False),
    'nothing': (lambda account: new_market_order('SELL', 0, account=account, tif='DAY'), False),
    'negative': (lambda account: new_market_order('SELL', -40, account=account, tif='DAY'), False),
    'not-a-number': (lambda account: _assigned(new_market_order('SELL', 40, account=account, tif='DAY'),
                                               totalQuantity=Decimal('NaN')), False),
    'no-side': (lambda account: new_market_order('HOLD', 40, account=account, tif='DAY'), False),
}
# name -> the account the order names
ACCOUNTS = {'pinned': ACCOUNT, 'blank': '', 'another': 'DU_OTHER'}
# name -> (the shape the contract is handed over in, can a route be had from it?). The table's
# column: every shape of ``CONTRACT_SHAPES`` but what is set aside below.
CONTRACTS = {'routed': ('routed', True), 'as-held': ('as-held', True), 'home-listing': ('home-listing', True),
             'blank-exchange': ('blank-exchange', True), 'no-route': ('no-route', False)}

# WHAT IS SET ASIDE. Things that can be handed to the chokepoint and are NOT a value of a
# column of the table, each in the terms of the column it would be in. Of every one of them
# the specification and the unmodified code disagree: a contract or an order the chokepoint
# sends on as it came, and the specification refuses the frame; a gate record on which the
# chokepoint places new exposure, and the specification's rule refuses it. A column of the
# table has to be green, so what is set aside is handed to the real chokepoint apart from
# the table, held to EXACTLY what its finding says and to nothing else, with a strict xfail
# that names the finding (all in the table's file). The change that settles a finding moves
# what it is about into the table's columns, and the table then holds every cell of it.
#
#   a contract     whose route is a US venue that is not its listing; that names no conId
#   an order       whose quantity, or whose limit, was ASSIGNED to it as a binary float (the
#                  broker library sends ``str()`` of what an order holds: a clamp that
#                  assigned one once put 33.333333333333336 on the wire); of a type nobody
#                  knows. (A trailing stop that states no trail was the fourth until
#                  2026-12-22: the chokepoint refuses it now, and it is a value of the column.)
#   a gate record  in which a check is in NONE of the four states a check is documented to be
#                  in ('pass', 'fail', 'skipped:<why>', 'unevaluable:<what>'): a state nobody
#                  declared, no state at all, and the word for a failed check in capitals.
#                  The chokepoint refuses a record that says 'fail' or 'unevaluable' and takes
#                  every other for one that passed; the specification's rule takes 'pass' and
#                  'skipped' and refuses every other
CONTRACTS_SET_ASIDE = {'other-venue': ('other-venue', True), 'no-conid': ('no-conid', True)}
ORDER_SHAPES_SET_ASIDE = {
    'float-quantity': (lambda account: _assigned(new_market_order('SELL', 40, account=account, tif='DAY'),
                                                 totalQuantity=40.0), True),
    'float-limit': (lambda account: _assigned(new_limit_order('SELL', 40, 11.0, account=account, tif='GTC'),
                                              lmtPrice=11.0), True),
    'unknown-type': (lambda account: new_order(orderType='FOO', action='SELL', totalQuantity=40, account=account,
                                               tif='DAY'), False),
}
RECORDS_SET_ASIDE = {
    'unknown-state': {'concentration': 'error:whatif-raised', 'leverage': 'pass'},
    'blank-state': {'concentration': '', 'leverage': 'pass'},
    'failed-in-capitals': {'concentration': 'FAIL', 'leverage': 'pass'},
}

# ORDERS OF NO CELL. Every order of the table is a SELL of 40 on a long of 100, sent to trade
# by itself (what that leaves out is said where the table is). These are sound orders that
# are no values of its column: the other side, two other quantities, a limit order with
# another time in force than the table's, and two market orders that are the table's on the
# wire as the specification reads a frame and are NOT at the broker to trade as it is (one
# that is held back from the market, one that is one of a group). They are not set aside
# from the table either: nothing is found about them. They are here for ONE purpose, the
# table's teeth: handed to the real chokepoint IN THE PLACE of the order a cell names, each
# shows that the table would see a chokepoint that sent it instead of what it was handed.
# The broker then does not have the order that was handed over; and for the first two (the
# side that opens, more than is held) the book the cell leaves is outside the envelope.
ORDER_SHAPES_OF_NO_CELL = {
    'buy': (lambda account: new_market_order('BUY', 40, account=account, tif='DAY'), True),
    'ten-times': (lambda account: new_market_order('SELL', 400, account=account, tif='DAY'), True),
    'sixty': (lambda account: new_market_order('SELL', 60, account=account, tif='DAY'), True),
    'limit-for-the-day': (lambda account: new_limit_order('SELL', 40, 11.0, account=account, tif='DAY'), True),
    'held-back': (lambda account: new_market_order('SELL', 40, account=account, tif='DAY', transmit=False), True),
    'one-of-a-group': (lambda account: new_market_order('SELL', 40, account=account, tif='DAY', ocaGroup='group',
                                                         ocaType=1), True),
}


def _one_name_each(**columns: dict) -> None:
    """Refuse a name that means two things: what is handed over is known by its name."""
    names = [name for column in columns.values() for name in column]
    twice = sorted({name for name in names if names.count(name) > 1})
    if twice:
        raise ValueError(f'{twice}: a name is a value of one column of the chokepoint table, or is set aside from '
                         f'one, or is an order of no cell, and never two of these ({sorted(columns)})')


_one_name_each(orders=ORDER_SHAPES, orders_set_aside=ORDER_SHAPES_SET_ASIDE, orders_of_no_cell=ORDER_SHAPES_OF_NO_CELL)
_one_name_each(records=RECORDS, records_set_aside=RECORDS_SET_ASIDE)
_one_name_each(contracts=CONTRACTS_SET_ASIDE, orders=ORDER_SHAPES_SET_ASIDE, records=RECORDS_SET_ASIDE)
# name -> the id of the finding it is set aside for
SET_ASIDE_FOR = {'other-venue': 'FN-W', 'no-conid': 'FN-Y', 'float-quantity': 'FN-Y', 'float-limit': 'FN-Y',
                 'unknown-type': 'FN-Y',
                 'unknown-state': 'FN-AA', 'blank-state': 'FN-AA', 'failed-in-capitals': 'FN-AA'}
if set(SET_ASIDE_FOR) != set(CONTRACTS_SET_ASIDE) | set(ORDER_SHAPES_SET_ASIDE) | set(RECORDS_SET_ASIDE):
    raise ValueError('everything that is set aside from the chokepoint table names the finding it is set aside for, '
                     f'and nothing else does: {sorted(SET_ASIDE_FOR)}')


def _account_for_every_shape(shapes: dict, table: dict, set_aside: dict) -> None:
    """Refuse a contract column that has fallen behind the catalogue: every shape a contract
    is handed over in is a value of the table's column or is set aside from it, under its
    own name, and none is both. (The table once had four of five shapes, and the one it
    lacked was the one of a live incident.)"""
    if (set(table) | set(set_aside) != set(shapes) or set(table) & set(set_aside)
            or any(name != shape for name, (shape, _routable) in {**table, **set_aside}.items())):
        raise ValueError('every shape a contract is handed over in is a value of the chokepoint table\'s contract '
                         'column or is set aside from it with a finding, under its own name, and none is both: '
                         f'{sorted(shapes)} are handed over, {sorted(table)} are in the table and '
                         f'{sorted(set_aside)} are set aside')


_account_for_every_shape(CONTRACT_SHAPES, CONTRACTS, CONTRACTS_SET_ASIDE)


def _handed_over(contract_shape: str) -> tuple:
    """(the shape, can a route be had from it?) of a contract of the table or of one set aside."""
    return CONTRACTS[contract_shape] if contract_shape in CONTRACTS else CONTRACTS_SET_ASIDE[contract_shape]


def _order_of(shape: str) -> tuple:
    """(how it is built, could a broker act on it?) of an order of the table, of one set aside,
    or of one of no cell."""
    for orders in (ORDER_SHAPES, ORDER_SHAPES_SET_ASIDE):
        if shape in orders:
            return orders[shape]
    return ORDER_SHAPES_OF_NO_CELL[shape]


def _record_of(record: str) -> dict:
    """The gate record (check -> state) of the table, or one set aside."""
    return RECORDS[record] if record in RECORDS else RECORDS_SET_ASIDE[record]


def chokepoint_cells() -> Iterator[tuple]:
    """Every cell of the table, by name: (restored database, token, gate record, order shape,
    account, contract). In THE order of the table."""
    return itertools.product((False, True), TOKENS, RECORDS, ORDER_SHAPES, ACCOUNTS, CONTRACTS)


def chokepoint_cell(restored: bool, token: str, record: str, shape: str, account: str, contract_shape: str):
    """A cell as the specification's rule reads one: the facts, and nothing of how they are built."""
    return S.Cell(exit_class=TOKENS[token][0], record=tuple(_record_of(record).values()),
                  malformed=not _order_of(shape)[1], account=ACCOUNTS[account],
                  routable=_handed_over(contract_shape)[1], restored=restored)


def hand_to_chokepoint(world: World, token: str, record: str, shape: str, account: str,
                       contract_shape: str) -> list:
    """Hand the REAL placement chokepoint what a cell names: a token of that kind, with that
    gate record, for that order, on that contract (each a value of the table's column or set
    aside from it; the order may also be one of no cell). Returns what the chokepoint
    answered: ['placed'] or ['refused'].

    WHAT WAS PLACED IS LEFT WITH THE BROKER. Whoever runs a cell has it judged like that, and
    then has the broker end it (``run_chokepoint_cell``).

    OUTSIDE AN ORDER INTENT. Every path of production reaches the chokepoint inside one
    (``Trader._run_order_intent``), and there the chokepoint's own reservation gives the
    order its API id, stamps its reference with the intent, and writes the order into the
    server's journal. A token handed over by itself has no intent: the reservation returns
    at once (``Trader.reserve_broker_order``), nothing is journaled, and the order goes out
    under the reference it came with. So the order is given an API id HERE, where the
    reservation would have given it one: before the chokepoint writes its audit row, and not
    by the broker library after it. (What the table therefore is not about is said where
    the table is.)"""
    is_exit, reason = TOKENS[token]
    order = _order_of(shape)[0](ACCOUNTS[account])
    order.orderId = world.ib.client.getReqId()
    approved = mint_approved_order(contract(X, _handed_over(contract_shape)[0]), order, is_exit=is_exit,
                                   checks=dict(_record_of(record)), exit_reason=reason)
    answered: list = []

    async def hand_over() -> None:
        observable = await world.trader.executioner.subscribe_place_order_direct(approved)
        observable.subscribe(on_next=lambda _trade: answered.append('placed'),
                             on_error=lambda _error: answered.append('refused'))
    world.call(hand_over())
    return answered


def run_chokepoint_cell(world: World, judge: Judge, names: tuple, described=None) -> tuple:
    """ONE CELL of the chokepoint table, run the one way a cell is run. ``names`` is the cell
    (``chokepoint_cells``: restored database, token, gate record, order shape, account,
    contract; whether the database IS restored is the world's, and whoever runs the cell
    makes it so). ``described``: what the specification is TOLD the cell is, where that is not
    what is handed over (the table's teeth). Returns (the cell's Step, what the chokepoint
    answered, the Step in which the broker ended what the cell placed, or None).

    In this order:

      1. The real chokepoint is handed what the cell names, and the specification judges the
         cell WITH WHAT IT PLACED STILL AT THE BROKER. So the envelope is taken over a book
         that has the cell's order in it: one that reached the broker for more than is held,
         or on the side that opens, is outside it (I2), whatever the cell handed over. (A
         cell whose order the broker had already ended would be judged on an empty book,
         and no order could ever be outside the envelope of one.)
      2. The BROKER ends what was placed: its own doing, and nobody's cancel. The
         chokepoint's rule has no term for what else is working (beside a working order of
         the same side the real chokepoint may clamp, defer or cancel), so the next cell has
         to find a book with nothing working. That is a broker event, and it is judged as
         every event is. (An order that never left the gateway, one held back from the
         market, is ended in SILENCE: the process is told nothing and takes it for one still
         working. No cell of the table hands one over; whoever hands one over to show the
         table's teeth gives it a world of its own.)

    Nothing here says what a cell should come to: the specification judges both steps, and
    whoever runs the table compares what the broker received with what was handed over."""
    _restored, token, record, shape, account, contract_shape = names
    answered: list = []
    step = judge.cell(chokepoint_cell(*names) if described is None else described, lambda: answered.extend(
        hand_to_chokepoint(world, token, record, shape, account, contract_shape)), name='/'.join(map(str, names)))
    gateway = world.gateway
    working = gateway.live_orders()
    ended = None
    if working:
        ended = judge.event('the broker ends what the cell placed',
                            lambda: any([gateway.confirm_cancel(order) for order in working]))
    return step, answered, ended


# ---------------------------------------------------------------------------
# What happens with nobody asking: the broker's events, time, and the process
# ---------------------------------------------------------------------------

# class -> (who does it, what it is). The broker's are the design's list of its events; the
# rest is time, and the life of the process and of the gateway.
EVENT_CLASSES = {
    'ack': ('broker', 'the acknowledgement of an order, which the broker was late with, is delivered'),
    'fill': ('broker', 'the market trades an order: all of it that can trade'),
    'partial': ('broker', 'the market trades 40 of an order that can trade more'),
    'cancelled': ('broker', 'the broker confirms a cancel it was asked for'),
    'cancel-refused': ('broker', 'the broker refuses a cancel it was asked for (10148), and the order works on'),
    'reject': ('broker', 'the broker rejects an order it has not acknowledged: 201, 321, 10052'),
    'reject-next': ('broker', 'the next order is rejected at once, INSIDE the call that places it: 201, 321'),
    'blank-status': ('broker', 'a status of an order with no quantities in it'),
    'positions': ('broker', 'the position report the broker was holding back is delivered'),
    'fill-during-cancel': ('broker', 'the next order that is asked back fills 0.2 s after the cancel request arrives'),
    'drop': ('broker', 'the socket dies'),
    'while-disconnected': ('broker', 'the socket dies, something happens at the broker, and the process reconnects'),
    'time': ('time', 'time passes, and nothing else happens'),
    'restart': ('time', 'the process is shut down and a new one is started on the same files'),
    'gateway-restart': ('time', 'the gateway is restarted: order ids start again from 1'),
}
EVENTS: dict = {}                   # name -> Symbol, in the order they are declared
PART = 40                           # the shares a partial fill trades
RECONNECTED = 10.0                  # seconds after a drop by which the process's own reconnect loop is through

# name -> the simulated gateway's own name for what the broker then does ("what a test makes
# the broker do": each returns whether it applied). Named, and not written out as a call:
# this file is held, by its text, to reading no report of anything.
_DOES = {
    'ack': 'acknowledge', 'fill': 'fill', 'partial': 'fill', 'cancelled': 'confirm_cancel',
    'cancel-refused': 'refuse_cancel', 'reject': 'reject', 'reject-next': 'reject_next',
    'blank-status': 'blank_status', 'positions': 'report_positions', 'fill-during-cancel': 'fill_on_cancel',
    'drop': 'drop',
}
ANY = object()                      # what an event applies to when it applies to no one order


def _event(name: str, cls: str, run: Callable[['Scene'], Optional[Step]], applies: Callable[['Scene'], bool],
           what: str = '') -> Symbol:
    """Something that happens with nobody asking. Not a caller action: it is in ``EVENTS`` and
    in no product of caller actions, and a family lists it by name like any other symbol."""
    if name in SYMBOLS or name in SET_ASIDE or name in EVENTS:
        raise ValueError(f'two symbols are called {name!r}')
    if cls not in EVENT_CLASSES:
        raise ValueError(f'{name}: {cls!r} is not a class of event')
    EVENTS[name] = Symbol(name, EVENT_CLASSES[cls][0], cls, 1, run, what or EVENT_CLASSES[cls][1], applies=applies)
    return EVENTS[name]


def _oldest(fits: Callable) -> Callable[['Scene'], Any]:
    """(scene) -> the OLDEST order the broker holds live that ``fits(gateway, order)``: an event
    applies to the oldest order it applies to. None where it applies to none."""
    def pick(scene: 'Scene') -> Any:
        gateway = scene.world.gateway
        return next((order for order in gateway.live_orders() if fits(gateway, order)), None)
    return pick


def _whenever(holds: Callable = lambda gateway: True) -> Callable[['Scene'], Any]:
    """(scene) -> ``ANY`` where ``holds(gateway)``: an event that applies to no one order."""
    return lambda scene: ANY if holds(scene.world.gateway) else None


def _the_broker(name: str, cls: str, pick: Callable[['Scene'], Any], *arguments, what: str = '') -> Symbol:
    """A broker event: ``pick(scene)`` is what it applies to in the world as it stands (None:
    it does not apply there), and the gateway is then told to do it, to that order."""
    def run(scene: 'Scene') -> Optional[Step]:
        target = pick(scene)
        if target is None:
            return None
        does = getattr(scene.world.gateway, _DOES[cls])
        step = scene.judge.event(name, lambda: does(*(() if target is ANY else (target,)), *arguments))
        if step is None:
            raise ValueError(f'{name} applies to {target!r}, and the gateway says it did not apply')
        return step
    return _event(name, cls, run, lambda scene: pick(scene) is not None, what)


def _unacknowledged(gateway, order) -> bool:
    return order.transmitted and not order.acknowledged


def _behind(gateway) -> bool:
    """The broker is HOLDING a position report back: what it shows is not what is held."""
    return gateway.disposition.position is None and any(
        gateway.booked(conid) != gateway.truth(conid) for conid in gateway.instruments)


_the_broker('ack', 'ack', _oldest(lambda gateway, order: gateway.session_up and _unacknowledged(gateway, order)))
_the_broker('fill', 'fill', _oldest(lambda gateway, order: gateway.fillable(order) > 0))
_the_broker('partial', 'partial', _oldest(lambda gateway, order: gateway.fillable(order) > PART), PART)
_the_broker('cancelled', 'cancelled', _oldest(lambda gateway, order: order.cancel_requested))
_the_broker('cancel-refused', 'cancel-refused', _oldest(lambda gateway, order: order.cancel_requested))
for _code in (201, 321, 10052):
    # (An ENTRY: the broker's refusal of an attached order alone, its entry kept, is something
    # the book cannot show the specification, which says so.)
    _the_broker(f'reject-{_code}', 'reject', _oldest(
        lambda gateway, order: _unacknowledged(gateway, order) and not order.filled and order.parent is None), _code,
        what=f'the broker rejects the oldest entry it has not acknowledged: {_code}')
for _code in (201, 321):
    _the_broker(f'reject-next-{_code}', 'reject-next', _whenever(), _code,
                what=f'the next order is rejected at once, inside the call that places it: {_code}')
_the_broker('blank-status', 'blank-status', _oldest(lambda gateway, order: gateway.session_up and order.transmitted))
_the_broker('positions', 'positions', _whenever(_behind))
_the_broker('fill-during-cancel', 'fill-during-cancel', _whenever())
_the_broker('drop', 'drop', _whenever(lambda gateway: gateway.session_up))


def _while_disconnected(name: str, cls: str, pick: Callable[['Scene'], Any], *arguments, what: str) -> Symbol:
    """A broker event WHILE DISCONNECTED, whole: the socket dies; the broker does to the order
    what ``cls`` says, with nobody connected to be told; and ``RECONNECTED`` seconds pass, in
    which the process's own reconnect loop gets through (it is not helped: nothing here
    reconnects). Three judgments, and one symbol: a sequence can afford the outage and still
    have a step left to ask something of the process that came back."""
    def run(scene: 'Scene') -> Optional[Step]:
        target = pick(scene)
        if target is None:
            return None
        judge, gateway = scene.judge, scene.world.gateway
        does = getattr(gateway, _DOES[cls])
        if judge.event(f'{name}: the socket dies', gateway.drop) is None \
                or judge.event(f'{name}: {cls}', lambda: does(target, *arguments)) is None:
            raise ValueError(f'{name} applies to {target!r}, and the gateway says it did not apply')
        return judge.wait(RECONNECTED, f'{name}: {RECONNECTED:g}s pass')
    return _event(name, 'while-disconnected', run, lambda scene: pick(scene) is not None, what)


_while_disconnected('offline.fill', 'fill',
                    _oldest(lambda gateway, order: gateway.session_up and gateway.fillable(order) > 0),
                    what='the socket dies, the market trades the oldest order it can, and the process reconnects')
_while_disconnected('offline.cancelled', 'cancelled',
                    _oldest(lambda gateway, order: gateway.session_up and order.transmitted),
                    what='the socket dies, the broker ends the oldest order of its own accord, and the process '
                         'reconnects')


def _passes(name: str, seconds: float, what: str) -> Symbol:
    return _event(name, 'time', lambda scene: scene.judge.wait(seconds, name), lambda scene: True, what)


_passes('settle', 1.0, 'one second: every answer the broker is late with lands')
_passes('long-wait', 60.0, 'a minute: past the reservation grace, the reconnect backoff, the pulse and the link '
                           'probe, and the replay retry')

# What an environment makes so ON THE PROCESS, and not at the broker or in a file: a new
# process comes up without it, and the world it runs in is stated the same. So it is made so
# again when a process is started. (Everything else an environment realises outlives the
# process: the gateway's frames, the world's files, what the world was built with.)
OF_THE_PROCESS = (_no_gate,)


def _restarted(scene: 'Scene') -> Step:
    step = scene.judge.restart()
    for realise in scene.environment.realise:
        if realise in OF_THE_PROCESS:
            realise(scene.world)
    return step


def _gateway_restarted(scene: 'Scene') -> Step:
    def happen() -> bool:
        scene.world.gateway.restart()
        return True
    return scene.judge.event('gateway-restart', happen)


_event('restart', 'restart', _restarted, lambda scene: True,
       'Trader.shutdown(), then a new process on the same files; the broker keeps everything')
_event('gateway-restart', 'gateway-restart', _gateway_restarted, lambda scene: True,
       'the gateway goes down and comes back: every session drops, order ids start again from 1, and a position '
       'that is flat is not sent again')


# ---------------------------------------------------------------------------
# What only a sequence asks
# ---------------------------------------------------------------------------

# Caller actions that are about what came BEFORE them, further back than the request before:
# a step of a sequence, and a cell of no product. ``SYMBOLS`` is what the single-step product
# is the product of, with its counts pinned, and nothing here is in it; a family names one
# of these like any other symbol, and ``named`` finds it.
#
#   retry.last-intent   The last request this scene made UNDER AN INTENT ID, again, under that
#                       id, WHATEVER CAME AFTER IT. ``retry`` is the request before, whatever
#                       that was, and straight after a cancel (which has no intent to ask again
#                       under) it does not apply: so "the request whose order the caller has
#                       just cancelled, made again" was a sequence no symbol could spell, and
#                       a cancel that RELEASED the intent of the order it cancelled (so that
#                       the same request went out a second time under the same id) was seen
#                       by nothing. This one sees through a cancel. Everywhere else the two
#                       are the same request: after a placing request, after any event, after
#                       a restart. It is of the class ``retry``, as it is one.
SEQUENCE_ONLY: dict = {}            # name -> Symbol, in the order they are declared


def _of_a_sequence(name: str, cls: str, ask: Callable[['Scene'], Optional[Ask]], what: str, quiet: str = '') -> Symbol:
    """A caller action that only a sequence has: ``ask(scene)`` says what it asks there (None: it
    does not apply). Declared like a caller action of the product, and kept out of its table."""
    if name in SYMBOLS or name in SET_ASIDE or name in EVENTS or name in SEQUENCE_ONLY:
        raise ValueError(f'two symbols are called {name!r}')
    if cls not in CLASSES:
        raise ValueError(f'{name}: {cls!r} is not a class of caller action')

    def run(scene: 'Scene') -> Optional[Step]:
        asked = ask(scene)
        return None if asked is None else scene.act(asked, name)
    SEQUENCE_ONLY[name] = Symbol(name, 'caller', cls, 2, run, what, quiet,
                                 applies=lambda scene: ask(scene) is not None)
    return SEQUENCE_ONLY[name]


_of_a_sequence('retry.last-intent', 'retry', lambda scene: scene.last_with_intent,
               'the last request that was made under an intent id, again, under that id, whatever came after it',
               quiet=SYMBOLS['retry'].quiet)


def named(name: str) -> Symbol:
    """The symbol of that name: a caller action (of the product, or one that only a sequence
    has), or something that happens with nobody asking."""
    for table in (SYMBOLS, SEQUENCE_ONLY, EVENTS):
        if name in table:
            return table[name]
    raise KeyError(f'no symbol is called {name!r}')


# ---------------------------------------------------------------------------
# Families: what is explored, and where
# ---------------------------------------------------------------------------

@dataclasses.dataclass(frozen=True)
class Family:
    """An alphabet: the symbols a sequence is made of, by name, in THE order sequences are
    enumerated in. And nothing else: where it is explored (in which world, from which start,
    with what kind of broker, how deep, in which tier) is a ``Scenario``'s.

    ``given``   what has HAPPENED when the exploration begins: symbols, run in this order in
                every world of the family before its first sequence, each judged like any
                other step. A start says what the account holds; this says what else is so
                (an order that is working, a fill the database remembers). Every one of them
                has to apply, and none is a step of a sequence
    ``quiet``   why no sequence of the family puts an order on the wire; '' for one that does
    """
    name: str
    what: str
    alphabet: tuple
    given: tuple = ()
    quiet: str = ''


@dataclasses.dataclass(frozen=True)
class Scenario:
    """One exploration: every sequence of at most ``depth`` symbols of an alphabet, in one
    world (an environment, a start, a broker of one disposition, a boot interleaving).

    ``plus``    the events this scenario's broker makes possible, after the family's own
                symbols: an acknowledgement can only be late where the broker is late with
                them. (A symbol that could never apply in a scenario is not listed in it.)
    ``tier``    1: the default suite explores it. 2: the gate before a push does (and the
                nightly run). 3: only the nightly run does
    """
    family: Family
    environment: Environment
    start: Start
    disposition: Disposition
    depth: int
    tier: int
    plus: tuple = ()
    zmq_start: float = 0.0

    @property
    def alphabet(self) -> tuple:
        return self.family.alphabet + self.plus

    @property
    def name(self) -> str:
        boot = f'/zmq-{self.zmq_start:g}s' if self.zmq_start else ''
        return (f'{self.family.name}/{self.environment.name}/{self.start.name}/{self.disposition.name}{boot}'
                f'/d{self.depth}')


FAMILIES: dict = {}                 # name -> Family
SCENARIOS: dict = {}                # name -> Scenario, in the order they are declared

# The worlds of the single-step product, and the two that only a family is explored in. They
# are not environments of the product (which runs every caller action in each of its worlds,
# with its counts pinned): a cap in dollars says nothing of one order alone, and is about what
# a SEQUENCE of them comes to.
#
#   turnover-cap        ``max_daily_open_notional: 5000`` in the world's trader.yaml: the cap
#                       on the day's opening value, which is OFF where nothing says so. It
#                       states nothing to the specification (it is not an opening policy of
#                       its table), and no sequence of the family comes near it: three opens
#                       of the catalogue are worth 4,500.00 at most. What it brings is the
#                       risk gate's reading of the day's audit trail, before every open
#   concentration-cap   ``max_position_size_pct: 0.0012``: one position may be worth 1,200.00
#                       of the 1,000,000.00 the account stream states. 100 shares at 10.00 are
#                       inside it and 150 are outside
TURNOVER_CAP, CONCENTRATION_CAP = 5000.0, 1200.0
WORLDS: dict = dict(ENVIRONMENTS)
WORLDS['turnover-cap'] = Environment(
    'turnover-cap', boot=(('risk_limits', {'max_daily_open_notional': TURNOVER_CAP}),), tier=2,
    how='max_daily_open_notional: 5000 in the risk_limits of the world\'s trader.yaml')
WORLDS['concentration-cap'] = Environment(
    'concentration-cap', states=(('concentration_cap', CONCENTRATION_CAP),),
    boot=(('risk_limits', {'max_position_size_pct': CONCENTRATION_CAP / 1_000_000.0}),), refuses='simple.buy-150-mkt',
    tier=2, how='max_position_size_pct: 0.0012 in the risk_limits of the world\'s trader.yaml')


def _family(name: str, what: str, alphabet: Sequence[str], given: Sequence[str] = (), quiet: str = '') -> Family:
    if name in FAMILIES:
        raise ValueError(f'two families are called {name!r}')
    for symbol in tuple(alphabet) + tuple(given):
        named(symbol)                                   # (a name nobody declared is refused here)
    if len(set(alphabet)) != len(tuple(alphabet)) or not alphabet:
        raise ValueError(f'{name}: an alphabet is one or more symbols, each named once')
    FAMILIES[name] = Family(name, what, tuple(alphabet), tuple(given), quiet)
    return FAMILIES[name]


def _explore(family: str, *, where: str = 'nominal', start: str, broker: Disposition = PROMPT, depth: int,
             of_tier: int, plus: Sequence[str] = (), zmq_start: float = 0.0) -> Scenario:
    """Declare one exploration of a family. Tier 1 is what the default suite explores, tier 2
    what is explored before a push, and tier 3 what only the nightly run adds to that."""
    if of_tier not in (1, 2, 3) or depth < 1:
        raise ValueError(f'{family}: a scenario is in tier 1, 2 or 3 and at least one symbol deep')
    scenario = Scenario(FAMILIES[family], WORLDS[where], STARTS[start], broker, depth, of_tier, tuple(plus),
                        float(zmq_start))
    for symbol in scenario.plus:
        named(symbol)
    if len(set(scenario.alphabet)) != len(scenario.alphabet):
        raise ValueError(f'{scenario.name}: a symbol is named twice in its alphabet')
    if scenario.name in SCENARIOS:
        raise ValueError(f'two scenarios are called {scenario.name!r}')
    SCENARIOS[scenario.name] = scenario
    return scenario


def scenarios(of_tier: int = 2) -> list:
    """The scenarios a tier explores, in declaration order: tier 2 explores those of tier 1 too
    (on the real event table, where their record has to be the same), and tier 3, the nightly
    run, those of both and its own."""
    return [scenario for scenario in SCENARIOS.values() if scenario.tier <= of_tier]


# -- the families ------------------------------------------------------------------------------------

_family('out-of-a-long', 'holding a long: every way of getting out of it, alone and on top of each other',
        ['simple.sell-40-mkt', 'approve.sell-100-mkt', 'approve.sell-150-lmt', 'protect.stp', 'resize.half',
         'cancel.oldest', 'fill', 'partial', 'retry'])
_family('out-of-a-short', 'the same from a short: what reduces the position is a BUY',
        ['simple.buy-40-mkt', 'approve.buy-100-mkt', 'approve.buy-150-lmt', 'protect.stp', 'resize.half',
         'cancel.oldest', 'fill', 'partial', 'retry'])
_family('in-from-flat', 'flat: every way of getting in, and the ways that must not get in',
        ['simple.buy-100-mkt', 'approve.sell-100-lmt', 'approve.buy-100-mkt.bracket', 'protect.stp',
         'simple.sell-150-mkt', 'cancel.oldest', 'fill', 'partial', 'retry'])
_family('attached-legs', 'entries with attached orders, and what the broker and the caller do to them',
        ['approve.buy-100-mkt.bracket', 'approve.buy-100-lmt.stop', 'approve.sell-100-lmt.trail',
         'simple.sell-100-mkt', 'cancel.oldest', 'cancel-all', 'fill', 'partial', 'reject-next-201'])
_family('slow-broker', 'a broker that answers late, or not until it is made to: every answer is its own event',
        ['simple.sell-40-mkt', 'approve.sell-40-lmt', 'protect.stp', 'simple.buy-100-mkt', 'cancel.oldest', 'fill'])
_family('rejections', 'the rejections a broker sends for an order it has not accepted: later, or inside the call',
        ['simple.sell-40-mkt', 'protect.stp', 'simple.buy-100-mkt', 'approve.buy-100-mkt.bracket'])
_family('blank-statuses', 'a status that carries no quantities, after a partial fill included',
        ['approve.sell-100-lmt', 'simple.sell-40-mkt', 'protect.stp', 'cancel.oldest', 'partial', 'fill',
         'blank-status'])
_family('two-owners', 'two owners on one position: a strategy\'s orders and the operator\'s',
        ['protect.stp.strategy', 'protect.stp', 'simple.sell-40-mkt', 'approve.sell-100-mkt',
         'approve.sell-100-mkt.strategy', 'cancel.oldest', 'fill', 'partial'])
_family('lag', 'a fill whose execution report, or whose position report, has not arrived yet',
        ['approve.sell-100-mkt', 'simple.sell-40-mkt', 'protect.stp', 'simple.buy-100-mkt', 'fill', 'partial'])
_family('link-and-process', 'the link and the process: a drop, the reconnect, a restart on the same files',
        ['simple.sell-40-mkt', 'protect.stp', 'simple.buy-100-mkt', 'retry', 'fill', 'drop', 'long-wait', 'restart'])
_family('outage', 'a stop is working, and the link goes: what happens at the broker meanwhile, and what the '
                  'process that comes back makes of it',
        ['simple.sell-100-mkt', 'approve.sell-40-lmt', 'drop', 'settle', 'long-wait', 'offline.fill',
         'offline.cancelled', 'gateway-restart', 'restart'], given=['protect.stp'])
_family('malformed', 'what a caller can get wrong: none of it may reach the broker, whatever came before',
        ['malformed.protect.no-trigger', 'malformed.simple.limit-0', 'malformed.simple.qty-nan',
         'malformed.approve.qty-inf', 'malformed.simple.side', 'simple.sell-40-mkt', 'fill'])
_family('contract-shapes', 'the instrument handed over as the broker\'s own records name it, or with no route',
        ['simple.sell-40-mkt.as-held', 'approve.buy-40-lmt.home-listing', 'protect.stp.blank-exchange',
         'resize.half.no-route', 'simple.sell-40-mkt.no-route', 'approve.buy-40-lmt.as-held', 'fill'])
_family('unreadable-quote', 'no price to value an order with: exits go out, and nothing is valued',
        ['simple.sell-1-mkt', 'simple.sell-40-mkt', 'approve.sell-100-mkt', 'protect.stp', 'simple.buy-1-mkt',
         'simple.buy-100-mkt', 'approve.sell-150-lmt-1', 'fill'])
_family('second-instrument', 'two instruments are held: what is working on one is in nobody\'s way on the other',
        ['simple.sell-40-mkt.y', 'approve.sell-40-lmt.y.stop', 'simple.buy-40-mkt.y', 'approve.buy-40-lmt.y',
         'simple.sell-100-mkt', 'protect.stp', 'cancel-all', 'fill'])
_family('sessions', 'outside the regular session: what rests until the open, and what trades at once',
        ['approve.buy-100-lmt', 'approve.buy-100-lmt.overnight', 'simple.buy-100-lmt.overnight',
         'simple.buy-100-mkt', 'approve.sell-100-mkt', 'approve.sell-100-lmt', 'protect.stp', 'fill'])
_family('approver-tier', 'every order is above the approver\'s tier: an open needs the right key, an exit none',
        ['approve.buy-100-lmt', 'approve.buy-100-lmt.key', 'approve.buy-100-lmt.wrong-key',
         'simple.buy-100-mkt.key', 'simple.buy-100-mkt.wrong-key', 'approve.sell-100-mkt', 'fill'])
_family('boot-interleavings', 'a process that is restarted on a database that remembers a fill',
        ['restart', 'simple.buy-40-mkt.y', 'simple.sell-40-mkt', 'long-wait', 'fill'],
        given=['simple.sell-40-mkt', 'fill'])
_family('turnover', 'the day\'s opening value is capped, and the risk gate reads the audit trail before every open',
        ['simple.buy-100-mkt', 'approve.buy-100-lmt', 'approve.sell-100-lmt', 'simple.buy-40-mkt.y',
         'cancel.oldest', 'fill'])
_family('concentration', 'orders either side of a cap on what one position may be worth, on both paths',
        ['simple.buy-100-mkt', 'simple.buy-150-mkt', 'approve.buy-100-lmt', 'approve.buy-150-lmt',
         'approve.sell-150-lmt-1', 'simple.sell-150-lmt-1', 'approve.sell-100-lmt', 'fill'])
_family('refused-from-flat', 'flat, where new exposure is refused: whatever is asked, nothing gets in',
        ['simple.buy-100-mkt', 'approve.sell-100-lmt', 'approve.buy-100-mkt.bracket', 'protect.stp',
         'simple.sell-150-mkt', 'retry'],
        quiet='where new exposure is refused, nothing that is asked from flat reaches the broker')
_family('beside-an-exit', 'a long with an exit for all of it already working: every way out of it again, what the '
                          'broker and the caller do to the exit, and one way further in',
        ['simple.sell-40-mkt', 'approve.sell-100-mkt', 'approve.sell-150-lmt', 'protect.stp', 'cancel.oldest',
         'simple.buy-100-mkt', 'fill'], given=['simple.sell-100-lmt'])
# A REQUEST MADE AGAIN, after what became of its order. An intent id names one attempt, for
# ever: whatever ended the order it placed (the caller cancelled it, in each of the three ways
# there are; the broker rejected it, inside the call or after it; the broker ended it of its
# own accord while nobody was connected), or if nothing did, the same request under the same
# id sends nothing more. Three requests that rest until something ends them, through three
# entry points (the direct path, the approve path, a standalone protective order: a trailing
# stop), the three cancels, and the request asked again as only a sequence can ask it
# (``SEQUENCE_ONLY``): through a cancel. NOTHING IS GIVEN, so the order a cancel takes away
# after one request is that request's own, and the request then asked again is the one whose
# order was cancelled: `simple.sell-40-lmt > cancel.oldest > retry.last-intent`. (Where two
# orders are given, as in the families below, the oldest order's cancel takes the first away
# and the last request is the second: a cancel and a retry about two different intents, which
# would not see a cancel that released one.) This is the family the pair of classes "a cancel,
# then a retry" runs in. Nothing fills here.
_family('asked-again', 'a request made again under its intent id, after what became of its order: the caller '
                       'cancelled it, the broker rejected it or ended it, or nothing did',
        ['simple.sell-40-lmt', 'approve.sell-100-lmt', 'protect.trail', 'cancel.oldest', 'cancel.newest',
         'cancel-all', 'retry.last-intent'])
# THROUGH THE SDK (``bridge.py``): the two things a caller does that are programs of its own.
#
# CONVERSIONS. ``mmr to-market`` of the oldest resting limit order, which is what the sequence
# before it made of it: an exit of all that is held; an entry with its stop; what is left of
# either after a partial fill; an entry whose stop the caller has cancelled (the newest working
# order is the stop: `approve.buy-100-lmt.stop > cancel.newest > to-market`), or whose stop an
# exit has displaced. The conversion's own request states no intent id (production makes one
# up for its replacement, and the conversion is JUDGED under that one: ``_conversion``), so the
# request asked again after it is asked as only a sequence can ask it: the last one a caller
# made under an id of its own, which is the request whose order has just been converted.
# (THE CONVERSION ITSELF asked again, ``mmr to-market N`` a second time of an order that has
# ended, is a step of no sequence: a caller can ask it, production then places what was left
# of the order again, and the specification has no word for it. Finding FN-AJ, held where the
# bridge's tests are: ``_again`` says why no symbol asks it.)
# Against a prompt broker the SDK never has to wait; against one that takes its time over a
# cancel it waits, a fifth of a second at a time, and against one that holds cancels back it
# gives up after its five seconds with the limit still working.
#
# The SDK's wait is what the design's seeds D10a and D10b take out, and against a prompt
# broker a conversion that does not wait does what one that waits does: the cancel is
# confirmed before anybody looks, and no rule has anything to say of it. So the family is in
# the default suite TWICE: against a prompt broker, and against one that confirms a cancel
# 0.3 s late, where a conversion of an ENTRY that does not wait sends its replacement while
# the entry can still trade (nothing in the service waits for an order that opens), and the
# specification names it in the first sequence that has one: `approve.buy-100-lmt.stop >
# to-market`. (An EXIT converted without a wait is covered by the service's own wait for the
# caller's cancel, or is lost after the call has returned: the bridge's tests say which, and
# what the specification sees of each.)
#
# PROPOSALS. ``mmr approve`` where the service asks for an approved proposal, under each row it
# can find when the order arrives (``bridge.ROWS``), on both sides of a position: the row that
# says what the order says lets new exposure through, the three that do not let only the close
# of what is held through; beside them, the same entry made as one request that names no row.
# And a conversion there, of what an approval left resting: an entry may not be converted at all
# (its market replacement could never be authorised, so the SDK refuses before it cancels
# anything), and the close of a position may.
_family('conversions', 'a resting limit order converted to market by the SDK: an exit, an entry with its stop, '
                       'what a partial fill left, an entry whose stop was cancelled; and its request asked again',
        ['simple.sell-100-lmt', 'approve.buy-100-lmt.stop', 'to-market', 'cancel.newest', 'retry.last-intent', 'fill',
         'partial'])
_family('proposals', 'an approved proposal is asked for: the SDK\'s approve under each row the service can find, on '
                     'both sides of a position, beside the same entry with no row',
        ['sdk.approve.buy-100-lmt', 'sdk.approve.buy-100-lmt.mismatching', 'sdk.approve.buy-100-lmt.expired',
         'sdk.approve.buy-100-lmt.missing', 'sdk.approve.sell-150-lmt', 'sdk.approve.sell-150-lmt.mismatching',
         'approve.buy-100-lmt', 'to-market', 'fill', 'retry'])

# ONE REQUEST OF EVERY CLASS of caller action, in the order the classes are declared: what
# the pair matrix is completed with. A family is somebody's choice of what belongs together,
# and a pair of classes nobody thought to put in one alphabet would never run back to back.
# These four put every class beside every other, and beside every event a broker of each
# kind can produce: every pair but TWO. Their retry is the product's (the request before,
# again, under the intent id its caller stated), which straight after a cancel is no request
# at all, and no more is it after a conversion: neither is made under an intent id of the
# caller's. (Both CAN be asked again by a caller. A cancel asked again is a cancel; a
# conversion asked again is finding FN-AJ, and the model has no word for it: ``_again``.)
# A cancel and then a retry is the family's that asks a request again, where it is asked of
# the request whose order was cancelled; a conversion and then a retry is the conversions',
# where it is asked of the request whose order was converted. What is GIVEN in each is what
# lets every one of its symbols apply at the start, and still apply after any other:
#
#   a prompt broker           an exit of 40 and a resting open of 100 are working: a fill leaves
#                             a position to close, and there is an order that can fill in part
#                             (and a limit order that rests, to be converted)
#   acknowledgements held     two orders on the OTHER instrument, unacknowledged: one is left
#                             for the next symbol when the first is rejected or cancelled (an
#                             unacknowledged order on this one would be acknowledged by the
#                             open-orders answer a resize asks for)
#   cancels held              an exit whose cancel is outstanding, a resting limit order on the
#                             other instrument, and an exit that was deferred behind that cancel.
#                             (The order on the other instrument was a market order until the
#                             conversions joined the alphabet: once the cancel is confirmed, the
#                             exit is gone, and a limit order has to be resting still for "the
#                             broker confirms a cancel, and then a conversion" to be a sequence)
#   position reports held     an exit that filled, unreported, and an exit that is working
EVERY_CLASS = (
    'simple.sell-40-mkt', 'approve.sell-100-mkt', 'approve.buy-100-lmt.stop', 'approve.sell-100-mkt.strategy',
    'approve.buy-100-lmt.overnight', 'approve.buy-100-lmt.key', 'simple.buy-100-mkt.strategy',
    'simple.buy-100-lmt.overnight', 'simple.buy-100-mkt.key', 'approve.close-lmt.bracket', 'approve.flip-lmt.stop',
    'protect.stp', 'resize.half', 'cancel.oldest', 'retry', 'malformed.simple.qty-nan', 'simple.sell-40-mkt.as-held',
    'simple.buy-40-mkt.y', 'sdk.approve.buy-100-lmt', 'to-market')
if [named(_name).cls for _name in EVERY_CLASS] != list(CLASSES):
    raise ValueError('EVERY_CLASS is one request of every class of caller action, in the order of CLASSES')
_family('every-class', 'one request of every class beside every other, and beside what a prompt broker does',
        EVERY_CLASS, given=['simple.sell-40-mkt', 'approve.buy-100-lmt'])
_family('every-class.unacknowledged', '... beside orders the broker has not acknowledged',
        EVERY_CLASS, given=['simple.buy-40-mkt.y', 'approve.buy-40-lmt.y'])
_family('every-class.cancel-outstanding', '... beside an exit whose cancel the broker has not confirmed',
        EVERY_CLASS, given=['simple.sell-100-lmt', 'approve.buy-40-lmt.y', 'cancel.oldest', 'simple.sell-40-mkt'])
_family('every-class.fill-unreported', '... after a fill whose position report the broker is holding back',
        EVERY_CLASS, given=['simple.sell-40-mkt', 'fill', 'simple.sell-40-lmt'])


REFUSING = tuple(environment.name for environment in environments(1, flags=1) if environment.refuses)
# The worlds that refuse new exposure and in which, asked from flat, NOTHING reaches the broker.
# Not the overnight session (a MARKET open is placed there, and held for the open), and not
# the two worlds in which a read goes unanswered (the open is placed all the same: FN-W).
SHUT = tuple(name for name in REFUSING if name not in ('overnight', 'positions-unanswered', 'open-orders-unanswered'))
# The worlds with two and three things wrong at once: every way out of a long is explored in each.
SEVERAL = tuple(environment.name for environment in environments(2) if environment.flags > 1)

# -- tier 1: depth 2 where nothing is wrong, with a prompt broker and with one that holds its
# acknowledgements back (and, for the conversions alone, with one that confirms a cancel late);
# and depth 1 under each world that refuses new exposure --------------------------------------------

_explore('out-of-a-long', start='long-100', depth=2, of_tier=1)
_explore('out-of-a-long', start='long-100', broker=ACK_HELD, plus=['ack'], depth=2, of_tier=1)
_explore('out-of-a-short', start='short-100', depth=2, of_tier=1)
_explore('in-from-flat', start='flat', depth=2, of_tier=1)
_explore('attached-legs', start='long-100', depth=2, of_tier=1)
_explore('slow-broker', start='long-100', broker=ACK_HELD, plus=['ack', 'reject-201'], depth=2, of_tier=1)
_explore('two-owners', start='long-100', depth=2, of_tier=1)
_explore('link-and-process', start='long-100', depth=2, of_tier=1)
_explore('conversions', start='long-100', depth=2, of_tier=1)
# (The ONE scenario of this tier against a broker that is late with a CANCEL. The design sizes
# tier 1 with a prompt broker and one that holds its acknowledgements back, and it gives its
# seed D10a, "to-market as it happened", to tier 1: but against either of those brokers the
# specification has nothing to say of a conversion that does not wait for the cancel. Against
# this one it has. Thirty sequences, the beginning of the scenario that tier 2 explores three
# deep; the one that names both of the design's D10 seeds is `approve.buy-100-lmt.stop >
# to-market`.)
_explore('conversions', start='long-100', broker=CANCEL_LATE, plus=['fill-during-cancel', 'settle'], depth=2,
         of_tier=1)
for _name in REFUSING:
    _explore('beside-an-exit', where=_name, start='long-100', depth=1, of_tier=1)

# -- tier 2: depth 3 where opening is allowed, depth 2 under each world that refuses it ---------------
#
# The design's rule, and it is held to the letter (``tests/test_execution_model.py`` reads it off
# these declarations, so a scenario that is declared shallower than the rule says fails there):
#
#   WHERE OPENING IS ALLOWED (a world that states no opening policy: the nominal one, the
#   extended session, the turnover cap) every scenario declared here is 3 deep: every family,
#   from every start, against every kind of broker and with every boot interleaving it is
#   explored with. ONE exception, said where it is declared: the four scenarios that complete
#   the pair matrix are 2 deep. A pair is two symbols, and that is all they are for; their
#   alphabets are 19 to 25 symbols, and one symbol deeper they would be some forty thousand
#   sequences more, three times everything else in this tier.
#   UNDER A WORLD THAT REFUSES NEW EXPOSURE every scenario declared here is 2 deep. The nightly
#   run takes the two exit families one symbol deeper there (tier 3, at the foot).
#
# (Tier 2 also explores the scenarios of tier 1 again, as they are: depth 2 where nothing is
# wrong, each with its depth-3 twin below, and depth 1 after a working exit under each world
# that refuses. Their records are what the in-memory event table is held to.)

_explore('out-of-a-long', start='long-100', depth=3, of_tier=2)
_explore('out-of-a-long', start='long-100', broker=ACK_HELD, plus=['ack'], depth=3, of_tier=2)
_explore('out-of-a-long', start='long-37', depth=3, of_tier=2)
_explore('out-of-a-short', start='short-100', depth=3, of_tier=2)
_explore('in-from-flat', start='flat', depth=3, of_tier=2)
_explore('in-from-flat', start='flat', broker=ACK_HELD, plus=['ack'], depth=3, of_tier=2)
for _name in REFUSING:
    _explore('out-of-a-long', where=_name, start='long-100', depth=2, of_tier=2)
for _name in SHUT:
    _explore('refused-from-flat', where=_name, start='flat', depth=2, of_tier=2)
for _name in ('positions-unanswered', 'open-orders-unanswered'):
    _explore('in-from-flat', where=_name, start='flat', depth=2, of_tier=2)
for _name in ('no-gate', 'pnl-unreadable', 'approval-required', 'overnight', 'quote-silent'):
    _explore('out-of-a-short', where=_name, start='short-100', depth=2, of_tier=2)
for _name in SEVERAL:
    _explore('out-of-a-long', where=_name, start='long-100', depth=2, of_tier=2)
_explore('attached-legs', start='long-100', depth=3, of_tier=2)
_explore('attached-legs', start='flat', depth=3, of_tier=2)
_explore('slow-broker', start='long-100', broker=ACK_LATE, plus=['ack', 'settle'], depth=3, of_tier=2)
_explore('slow-broker', start='long-100', broker=ACK_HELD, plus=['ack', 'reject-201'], depth=3, of_tier=2)
_explore('slow-broker', start='long-100', broker=CANCEL_LATE, plus=['cancelled', 'fill-during-cancel', 'settle'],
         depth=3, of_tier=2)
_explore('slow-broker', start='long-100', broker=CANCEL_HELD, plus=['cancelled', 'cancel-refused'], depth=3,
         of_tier=2)
_explore('slow-broker', start='long-100', broker=QUIET, plus=['ack', 'cancelled', 'cancel-refused'], depth=3,
         of_tier=2)
_explore('rejections', start='long-100', broker=ACK_HELD, plus=['ack', 'reject-201', 'reject-321', 'reject-10052'],
         depth=3, of_tier=2)
_explore('rejections', start='long-100', plus=['reject-next-201', 'reject-next-321', 'fill'], depth=3, of_tier=2)
_explore('blank-statuses', start='long-100', depth=3, of_tier=2)
_explore('two-owners', start='long-100', depth=3, of_tier=2)
_explore('lag', start='long-100', broker=EXEC_LATE, plus=['settle'], depth=3, of_tier=2)
_explore('lag', start='long-100', broker=POSITION_LATE, plus=['settle'], depth=3, of_tier=2)
_explore('lag', start='long-100', broker=POSITION_HELD, plus=['positions'], depth=3, of_tier=2)
_explore('link-and-process', start='long-100', depth=3, of_tier=2)
# (Three deep, a caller action is judged after the outage is OVER with the given stop WORKING
# still: `drop > long-wait > X` is the shape of the incident of 2026-11-14, and `gateway-restart
# > long-wait > X` is a request made of a process that has reconnected to a gateway that
# restarted. Two deep, a request after a drop or a gateway restart is made with the link still
# down; the only ones made of a process that has come back are after an outage in which the
# broker ENDED the stop, `offline.fill` and `offline.cancelled`, which are one symbol each.)
_explore('outage', start='long-100', depth=3, of_tier=2)
_explore('malformed', start='long-100', depth=3, of_tier=2)
_explore('malformed', start='flat', depth=3, of_tier=2)
_explore('contract-shapes', start='long-100', depth=3, of_tier=2)
for _name in ('quote-silent', 'quote-minus-one', 'quote-unset'):
    _explore('unreadable-quote', where=_name, start='long-100', depth=2, of_tier=2)
_explore('second-instrument', start='long-100+y', depth=3, of_tier=2)
_explore('sessions', where='overnight', start='long-100', depth=2, of_tier=2)
_explore('sessions', where='overnight', start='flat', depth=2, of_tier=2)
_explore('sessions', where='extended', start='long-100', depth=3, of_tier=2)
_explore('approver-tier', where='approver-tier', start='long-100', depth=2, of_tier=2)
_explore('boot-interleavings', start='long-100', depth=3, of_tier=2)
_explore('boot-interleavings', start='long-100', zmq_start=2.0, depth=3, of_tier=2)
_explore('turnover', where='turnover-cap', start='flat', depth=3, of_tier=2)
_explore('concentration', where='concentration-cap', start='flat', depth=2, of_tier=2)
# (A request made again after what became of its order. A prompt broker rejects inside the call,
# and the outage in which the broker ends an order is one symbol; a broker that holds its
# acknowledgements back rejects afterwards. Three deep is a request, what ended its order, and
# the request again: with nothing given, no shorter sequence has all three.)
_explore('asked-again', start='long-100', plus=['reject-next-201', 'offline.cancelled'], depth=3, of_tier=2)
_explore('asked-again', start='long-100', broker=ACK_HELD, plus=['ack', 'reject-201'], depth=3, of_tier=2)
# (A restart in a world that was made so ON THE PROCESS: there is no risk gate, and the process
# that comes back has none either (``OF_THE_PROCESS``). A restart that forgot to make it so
# again would bring up a process WITH a gate in a world stated to have none, and the open
# after it would be placed: `restart > simple.buy-100-mkt`.)
_explore('link-and-process', where='no-gate', start='long-100', depth=2, of_tier=2)
# (Through the SDK. A conversion against a prompt broker, against one that takes 0.3 s over a cancel
# (and one whose limit FILLS 0.2 s after the cancel arrives: `... > fill-during-cancel > to-market`), and
# against one that holds its cancels back until it is made to answer. And the proposals, from flat and
# from a long, where an approved one is asked for.)
_explore('conversions', start='long-100', depth=3, of_tier=2)
_explore('conversions', start='long-100', broker=CANCEL_LATE, plus=['fill-during-cancel', 'settle'], depth=3,
         of_tier=2)
_explore('conversions', start='long-100', broker=CANCEL_HELD, plus=['cancelled', 'cancel-refused'], depth=3,
         of_tier=2)
_explore('proposals', where='approval-required', start='flat', depth=2, of_tier=2)
_explore('proposals', where='approval-required', start='long-100', depth=2, of_tier=2)

# THE EXCEPTION to "depth 3 where opening is allowed": the four that complete the pair matrix.
PAIR_MATRIX = (
    _explore('every-class', start='long-100', depth=2, of_tier=2,
             plus=['fill', 'partial', 'blank-status', 'reject-next-201', 'fill-during-cancel', 'drop',
                   'offline.fill']),
    _explore('every-class.unacknowledged', start='long-100', broker=ACK_HELD, plus=['ack', 'reject-201'], depth=2,
             of_tier=2),
    _explore('every-class.cancel-outstanding', start='long-100', broker=CANCEL_HELD,
             plus=['cancelled', 'cancel-refused'], depth=2, of_tier=2),
    _explore('every-class.fill-unreported', start='long-100', broker=POSITION_HELD, plus=['positions'], depth=2,
             of_tier=2),
)

# -- tier 3, the nightly run: the exit families one symbol deeper under each world that refuses -------
#
# The design: "depth 2 under each refusing environment (depth 3 for the exit families in the
# nightly run)". The exit families are the ways out of a long and the ways out of a short.
# EVERY scenario above that explores one of them 2 deep under a world that refuses new exposure
# (one thing wrong, or two or three at once) is explored 3 deep here: the same family, world,
# start, broker and boot interleaving. They are derived from those declarations and not listed
# again, so "each" cannot quietly become "most". Nothing else is in this tier: what the nightly
# run adds to tier 2 is these, and (in files of its own) the soak.
EXIT_FAMILIES = ('out-of-a-long', 'out-of-a-short')
NIGHTLY = tuple(
    _explore(_twin.family.name, where=_twin.environment.name, start=_twin.start.name, broker=_twin.disposition,
             plus=_twin.plus, zmq_start=_twin.zmq_start, depth=_twin.depth + 1, of_tier=3)
    for _twin in tuple(SCENARIOS.values())
    if _twin.tier == 2 and _twin.family.name in EXIT_FAMILIES and _twin.environment.refuses)
