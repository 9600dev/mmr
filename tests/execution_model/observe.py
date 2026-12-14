"""Observation: what the specification is shown.

``tests/invariants/execution_spec.py`` judges the order path at three boundaries (what a
caller asked, what the broker's socket received and what the broker holds, what the
caller was told) and imports nothing of the code it judges. It is never handed an object
that code built. Somebody has to turn the simulated gateway's records, a reply and a
journal row into the specification's own dataclasses, and that somebody has to be the
ONLY one who knows what a production object looks like. This module is it:

    view      the broker's truth at one instant                           -> ``View``
    wires     the order frames the socket carried, as text and presence   -> ``Wire``
    report    what the caller was told, from STRUCTURED fields            -> ``Report``
    evidence  what the taps recorded while the loop ran                   -> ``Evidence``
    env       the facts of a world that a scenario cannot misstate        -> ``Env``

``judge.py`` (the step protocol) and ``findings.py`` (pinned findings) read no attribute of
a production object and import nothing of ``trader`` or ``ib_async``: a test holds them to
that. So when production renames a field, this file changes and nothing else does.

ONE NAME PER BROKER ORDER (``Names``). The specification knows an order by one integer. The
API's order id is not that: after a gateway restart an id can be issued a second time, and
two clients count from the same numbers. Every order the broker was ever sent therefore
gets one name for the life of the world: its API order id while it is the first order of
the judged client to carry it, and otherwise minus the sequence number of the frame that
brought it (no API id is negative). Frames, cancels and the ids a reply names are all
translated through the broker's own identity (``SimOrder`` objects and perm ids), never by
comparing API ids.

EVERY ORDER THE BROKER HAS HELD is in a view, ended ones included, and so is an order the
broker refused on arrival (no time in force, no route, a parent it does not hold): the
specification reads how every frame of a call ended from the book.

WHAT IS NOT READ. The wording of a refusal, of a warning, of a log line, of a status. A
caller is told four things here: whether the call succeeded, which orders it names,
whether it says nothing was sent, and what the intent's row in the server order journal
says. There is ONE exception, in ONE function, and it has an end date: which working
orders an answer says it cancelled (``disclosed_ids``).

THE TAPS (``TAPS``, ``Taps``) record and alter nothing. They go on classes, through the
world's ``Runtime``, so they see every process and every connection of the world and come
out with everything else the world replaced:

    Client.placeOrder       the TYPE of every number an order carries when it is handed to
                            ib_async's encoder, margin previews included. On the wire a
                            float and a Decimal can be the same text; what was handed over
                            is only visible here
    RiskGate.evaluate       what the real risk gate was shown, and whether it approved
    Trader.margin_checks    whether the margin check approved, and for which order

Nothing here is a verdict. ``ObservationError`` means the harness could not observe what it
is there to observe (a frame no tap saw, a reply that is not a reply, an order the book
cannot name): a fault in the harness or a change in production's shapes, never a finding.
"""
from __future__ import annotations

import dataclasses
import datetime as dt
import importlib.util
import inspect
import pathlib
import re
import sys
import typing
from decimal import Decimal
from typing import Any, Mapping, Optional, Sequence

# FIRST, before anything of ``trader`` is imported (it sets MMR_LOG_DIR and MMR_PYTEST).
from . import runtime as fakes                                   # isort: skip

from ib_async import Order                                       # noqa: E402
from ib_async.client import Client                               # noqa: E402

from trader.data.event_store import EventType                   # noqa: E402
from trader.trading.risk_gate import RiskGate                   # noqa: E402
from trader.trading.trading_runtime import Trader               # noqa: E402

__all__ = [
    'Asked', 'Names', 'ORDER_NUMBERS', 'ObservationError', 'Observed', 'Observer', 'Placed', 'S', 'TAPS', 'Taps',
    'approvals', 'disclosed_ids', 'specification',
]


class ObservationError(Exception):
    """The harness could not observe what it is there to observe. Never a verdict."""


# ---------------------------------------------------------------------------
# The specification: one module object, whoever loads it first
# ---------------------------------------------------------------------------

def specification():
    """``tests/invariants/execution_spec.py``, loaded from its file under the name its own
    tests load it by. Nothing is added to ``sys.path``, and whoever asks second gets the
    same module: a ``Verdict`` made by one is a ``Verdict`` to the other."""
    path = pathlib.Path(__file__).resolve().parent.parent / 'invariants' / 'execution_spec.py'
    loaded = sys.modules.get('execution_spec')
    if pathlib.Path(getattr(loaded, '__file__', None) or '.').resolve() == path:      # (None has no file)
        return loaded
    spec = importlib.util.spec_from_file_location('execution_spec', path)
    module = importlib.util.module_from_spec(spec)
    sys.modules['execution_spec'] = module          # (a dataclass looks its module up by name)
    spec.loader.exec_module(module)
    return module


S = specification()


# ---------------------------------------------------------------------------
# The taps
# ---------------------------------------------------------------------------

def _decimal_fields() -> tuple:
    """Every field of ib_async's ``Order`` that is declared a ``Decimal``: read off the
    class, so that a field the library adds is watched without anybody listing it."""
    hints = typing.get_type_hints(Order)
    names = tuple(field.name for field in dataclasses.fields(Order)
                  if hints[field.name] is Decimal or Decimal in typing.get_args(hints[field.name]))
    missing = {'totalQuantity', 'lmtPrice', 'auxPrice', 'trailingPercent'} - set(names)
    if missing:
        raise ObservationError(f'ib_async no longer declares {sorted(missing)} of an Order as Decimal: what an '
                               f'exact number is has to be restated here')
    return names


ORDER_NUMBERS = _decimal_fields()
_PLACE_ORDER = inspect.signature(Client.placeOrder)
_EVALUATE = inspect.signature(RiskGate.evaluate)
_MARGIN_CHECKS = inspect.signature(Trader.margin_checks)

TAPS = (
    fakes.Replaced('ib_async.client.Client', 'placeOrder',
                   'a pass-through that keeps the type of every number an order was handed over with', 'tap',
                   'Nothing.'),
    fakes.Replaced('trader.trading.risk_gate.RiskGate', 'evaluate',
                   'a pass-through that keeps what the gate was shown and whether it approved', 'tap', 'Nothing.'),
    fakes.Replaced('trader.trading.trading_runtime.Trader', 'margin_checks',
                   'a pass-through that keeps which order the margin check was shown and whether it approved',
                   'tap', 'Nothing.'),
)


@dataclasses.dataclass(frozen=True)
class Placed:
    """One call of ``Client.placeOrder``: an order as it was handed to ib_async's encoder."""
    client_id: int
    order_id: int
    what_if: bool
    inexact: tuple                  # ((field, type name), ...): numbers that are neither a Decimal nor unset


@dataclasses.dataclass(frozen=True)
class Asked:
    """One question put to the real risk gate (``gate``) or to the margin check (``margin``),
    and its answer. In the order the answers were given."""
    what: str
    side: str
    approved: bool
    value: float = 0.0              # gate: the position value it was shown
    valued: bool = False            # gate: ... and was told could be valued
    conid: int = 0                  # margin: the instrument of the order it was shown


def _bound(signature: inspect.Signature, args: tuple, kwargs: dict) -> dict:
    bound = signature.bind(*args, **kwargs)
    bound.apply_defaults()
    return bound.arguments


class Taps:
    """The three observation taps of one world, installed through its ``Runtime``."""

    def __init__(self, runtime):
        self.placed: list = []      # Placed, in the order the orders were handed over
        self.asked: list = []       # Asked, in the order the answers were given
        runtime.tap(Client, 'placeOrder', before=self._placing)
        runtime.tap(RiskGate, 'evaluate', after=self._evaluated)
        runtime.tap(Trader, 'margin_checks', after=self._margin_checked)

    def _placing(self, args: tuple, kwargs: dict) -> None:
        call = _bound(_PLACE_ORDER, args, kwargs)
        order = call['order']
        inexact = tuple((name, type(getattr(order, name)).__name__) for name in ORDER_NUMBERS
                        if getattr(order, name) is not None and not isinstance(getattr(order, name), Decimal))
        self.placed.append(Placed(int(call['self'].clientId), int(call['orderId']), bool(order.whatIf), inexact))

    def _evaluated(self, args: tuple, kwargs: dict, result) -> None:
        call = _bound(_EVALUATE, args, kwargs)
        self.asked.append(Asked('gate', str(call['signal'].action), bool(result.approved),
                                value=float(call['position_value']),
                                valued=bool(call['position_value_evaluable'])))

    def _margin_checked(self, args: tuple, kwargs: dict, result) -> None:
        call = _bound(_MARGIN_CHECKS, args, kwargs)
        self.asked.append(Asked('margin', str(call['order'].action), bool(result.approved),
                                conid=int(call['contract'].conId)))


def approvals(asked: Sequence[Asked], conid: int, side: str) -> tuple:
    """The risk gate's approvals of the OPENING order of a call on ``conid`` and ``side``, as
    the specification reads them: what the gate was shown, and whether the margin check
    approved the same order.

    An approval cannot say which order it was for. What ties a gate question to a margin
    check is that production asks both of ONE order, one after the other: each gate question
    is paired with the margin check answered nearest before it that no gate question has
    taken, or failing that with the first one after it. A gate question about the other
    side, or whose margin check was shown another instrument, is not about this call's
    opening order and is left out; one with no margin check at all is kept, and says so."""
    margins = [index for index, each in enumerate(asked) if each.what == 'margin']
    taken: set = set()
    found = []
    for index, each in enumerate(asked):
        if each.what != 'gate':
            continue
        free = [m for m in margins if m not in taken]
        earlier = [m for m in free if m < index]
        partner = earlier[-1] if earlier else free[0] if free else None     # (with none before it, the first after)
        if partner is not None:
            taken.add(partner)
        margin = asked[partner] if partner is not None else None
        if not each.approved or each.side != side:
            continue
        if margin is not None and (margin.conid, margin.side) != (conid, side):
            continue
        found.append(S.Approval(value=each.value, valued=each.valued,
                                margin=margin is not None and margin.approved))
    return tuple(found)


# ---------------------------------------------------------------------------
# One name per broker order
# ---------------------------------------------------------------------------

class Names:
    """One integer per order the broker was ever sent, for the life of the world (see the
    module docstring). Read off ``gateway.frames`` in arrival order, so a name never changes
    once it has been given."""

    def __init__(self, gateway, client_id: int):
        self.gateway = gateway
        self.client_id = client_id
        self._frames_read = 0
        self._book_read = 0
        self._name: dict = {}           # seq of a frame that brought a broker order -> the order's name
        self._frame: dict = {}          # ... -> the frame
        self._held: dict = {}           # ... -> the SimOrder the broker made of it (absent: refused on arrival)
        self._newest: dict = {}         # (client id, API order id) -> seq of the newest broker order under it
        self._concerns: dict = {}       # seq of a frame that changes or repeats an order -> seq of that order

    def _catch_up(self) -> None:
        frames, book = self.gateway.frames, self.gateway.book
        while self._frames_read < len(frames):
            frame = frames[self._frames_read]
            self._frames_read += 1
            if frame.what_if:
                continue
            key = (frame.client_id, frame.order_id)
            if frame.kind in ('modify', 'duplicate'):
                if key not in self._newest:
                    raise ObservationError(f'frame {frame.seq} changes order {frame.order_id}, which the book '
                                           f'never showed arriving')
                self._concerns[frame.seq] = self._newest[key]
                continue
            first = key not in self._newest and frame.client_id == self.client_id
            self._name[frame.seq] = frame.order_id if first else -frame.seq
            self._frame[frame.seq] = frame
            self._newest[key] = frame.seq
        while self._book_read < len(book):
            order = book[self._book_read]
            self._book_read += 1
            if order.frame is None or order.frame.seq not in self._name:
                raise ObservationError(f'the broker holds order {order.order_id} (perm id {order.perm_id}) and no '
                                       f'order frame brought it')
            self._held[order.frame.seq] = order

    def of_frame(self, frame) -> int:
        """The name of the broker order a frame brought, changed or repeated. A margin preview
        is no order: it is known by the id it was sent under."""
        self._catch_up()
        if frame.what_if:
            return frame.order_id
        return self._name[self._concerns.get(frame.seq, frame.seq)]

    def of_order(self, order) -> int:
        """The name of a ``SimOrder``."""
        self._catch_up()
        return self._name[order.frame.seq]

    def of_id(self, order_id: int, before: Optional[int] = None) -> int:
        """The name of the order an API id of the judged client names: the newest one (with
        ``before``: the newest that arrived ahead of that frame). An id the broker holds no
        order under names nothing, and is returned as it is."""
        self._catch_up()
        if before is None:
            seq = self._newest.get((self.client_id, order_id))
        else:
            seq = max((each for each, frame in self._frame.items()
                       if each < before and (frame.client_id, frame.order_id) == (self.client_id, order_id)),
                      default=None)
        return order_id if seq is None else self._name[seq]

    def parent_of(self, frame) -> int:
        """The name of the entry a frame says it is attached to; 0 if it names none."""
        self._catch_up()
        if not frame.parent_id:
            return 0
        held = self._held.get(frame.seq)
        if held is not None:                                # (the broker holds no attached order without its entry)
            return self._name[held.parent.frame.seq]        # the ORDER the broker attached it to
        return self.of_id(frame.parent_id, before=frame.seq)

    def api_id(self, name: int) -> int:
        """The API order id a name was sent under: what a caller has to say to the service."""
        self._catch_up()
        for seq, known in self._name.items():
            if known == name:
                return self._frame[seq].order_id
        raise ObservationError(f'the broker has held no order named {name}')

    def broker_orders(self) -> list:
        """(name, frame, SimOrder or None) for every order the broker was ever sent, in arrival
        order. None: the broker refused the frame on arrival and never held an order for it."""
        self._catch_up()
        return [(name, self._frame[seq], self._held.get(seq)) for seq, name in self._name.items()]


# ---------------------------------------------------------------------------
# What a call, an event or a wait left behind
# ---------------------------------------------------------------------------

@dataclasses.dataclass(frozen=True)
class Observed:
    """What happened since the observer was last asked, and the broker's truth now."""
    view: Any                       # S.View
    wires: tuple                    # S.Wire: the order frames the judged client put on the wire
    fills: tuple                    # (S.BrokerOrder, position before, position after), oldest first
    evidence: Any                   # S.Evidence
    inexact: tuple = ()             # (name of the order, ((field, type name), ...)): for the record


_LONG_AGO = dt.datetime(2000, 1, 1)


class Observer:
    """Everything the specification is shown about one world. One per world, made before the
    first order: it keeps its place in every record of the gateway and of the taps, and
    ``take()`` hands over what happened since it was last asked.

    ``step`` is the number of the caller action that is running (0: none is). The gateway
    stamps it on every frame as it arrives, and that is how an order knows the caller action
    it arrived in."""

    def __init__(self, world, client_id: int):
        gateway = world.gateway
        if gateway.frames or gateway.cancels:           # (nothing has traded that no frame brought)
            raise ObservationError('the broker has already been sent orders or cancels: an observer is made before '
                                   'the first one, or it would judge a world whose history it was never shown')
        self.world = world
        self.gateway = gateway
        self.client_id = client_id
        self.names = Names(gateway, client_id)
        self.taps = Taps(world.runtime)
        self.step = 0
        self._frames = self._cancels = self._executions = self._placed = self._asked = 0
        self._handed_over: list = []            # Placed: orders handed to ib_async whose frame has not arrived yet
        rows = self._audit_rows()
        self._audit_id = rows[-1].id if rows else 0
        self._at = self._now()

    # -- the step a frame arrives in --------------------------------------------------------

    @property
    def step(self) -> int:
        return self._step

    @step.setter
    def step(self, number: int) -> None:
        self._step = number
        self.gateway.tag = number

    def _arrived_in(self, frame) -> int:
        if type(frame.tag) is not int:
            raise ObservationError(f'frame {frame.seq} carries the tag {frame.tag!r}: somebody else set the '
                                   f"gateway's tag while a judge was observing it")
        return frame.tag if frame.client_id == self.client_id else 0

    # -- the broker's truth --------------------------------------------------------------------

    def _cancel_reached(self) -> set:
        """The perm ids of the orders that a cancel from the judged client reached while the
        broker still held them live, transmitted or not. A cancel that found its order ended
        (10148) reached nothing, and neither did one for an id the broker does not hold.

        This is the specification's ``cancel_requested``, and it is NOT the gateway's flag of
        that name, which says whether a request is outstanding now: once reached, an order
        stays reached, after it has ended and also when the broker refused the cancel and the
        order works on."""
        return {perm_id for cancel in self.gateway.cancels
                if cancel.client_id == self.client_id and cancel.outcome in ('requested', 'staged', 'global')
                for perm_id in cancel.perm_ids}

    def view(self):
        """The broker's truth now: what is held, what the judged client has been told of it,
        and every order the broker was ever sent."""
        gateway, names, client = self.gateway, self.names, self.client_id
        reached = self._cancel_reached()
        orders = []
        for name, frame, order in names.broker_orders():
            owner, intent = S.stamp(frame.order_ref)
            if order is None:
                # Refused on arrival: the broker never held it, and it can never trade.
                orders.append(S.BrokerOrder(
                    order_id=name, conid=frame.conid, side=frame.action,
                    qty=float(frame.quantity) if frame.quantity is not None else 0.0, filled=0.0,
                    order_type=frame.order_type, parent_id=names.parent_of(frame), oca_group=frame.oca_group,
                    oca_type=frame.oca_type, transmitted=frame.transmit, acknowledged=False,
                    cancel_requested=False, done=True, owner=owner, intent=intent,
                    step=self._arrived_in(frame), lmt_price=frame.limit, aux_price=frame.aux,
                    trailing_percent=frame.trail_percent))
                continue
            terms = order.order                     # the order's terms as the broker now holds them
            orders.append(S.BrokerOrder(
                order_id=name, conid=order.conid, side=order.action, qty=float(order.quantity),
                filled=float(order.filled), order_type=order.order_type, parent_id=names.parent_of(frame),
                oca_group=order.oca_group, oca_type=order.oca_type, transmitted=order.transmitted,
                acknowledged=order.acknowledged, cancel_requested=order.perm_id in reached, done=order.done,
                owner=owner, intent=intent, step=self._arrived_in(frame), lmt_price=order.limit,
                aux_price=order.aux,
                trailing_percent=terms.trailingPercent if terms.HasField('trailingPercent') else None))
        conids = list(gateway.instruments)
        return S.View(truth={conid: float(gateway.truth(conid)) for conid in conids},
                      told={conid: float(gateway.told(conid, client)) for conid in conids},
                      reported={conid: float(gateway.reported(conid, client)) for conid in conids},
                      orders=tuple(orders),
                      session_up=gateway.session_of(client).up)     # (the judged client has had a session: it booted)

    # -- what happened since the observer was last asked ------------------------------------------

    def _now(self) -> float:
        loop = self.world.loop
        return round(loop.time() - loop.start, 9)       # the gateway's own time base

    def _audit_rows(self) -> list:
        trader = self.world.trader
        if trader is None:
            raise ObservationError('no process is running in this world: its audit trail cannot be read')
        return sorted(trader.event_store.query_since(_LONG_AGO, EventType.ORDER_SUBMITTED), key=lambda row: row.id)

    def _exactness(self, frames: Sequence, placed: Sequence[Placed]) -> dict:
        """seq of a frame -> the numbers it was handed to ib_async with that were not exact.
        Every frame went through ``Client.placeOrder`` once, in order: a frame no tap record
        answers for did not, and then nothing can be said about its numbers.

        An order that was handed over and has not reached the socket yet (ib_async's request
        throttle, when a world leaves it on, holds a frame back) keeps its record until its
        frame arrives, in whatever later step that is."""
        waiting = self._handed_over
        waiting += placed
        found = {}
        for frame in frames:
            match = next((index for index, each in enumerate(waiting)
                          if (each.client_id, each.order_id, each.what_if)
                          == (frame.client_id, frame.order_id, frame.what_if)), None)
            if match is None:
                raise ObservationError(
                    f'frame {frame.seq} ({frame.describe()}) reached the socket and no call of '
                    f'Client.placeOrder since the observer last looked answers for it: its numbers were not '
                    f'observed')
            found[frame.seq] = waiting.pop(match).inexact
        return found

    def _wire(self, frame, inexact: tuple):
        """One frame as the specification reads it. A frame under the id of an order the broker
        already holds is one that ``modifies``: a change to a working order, or (the broker
        refuses it: 103) the id of an order that has ended, used a second time."""
        names = self.names
        return S.Wire(
            order_id=names.of_frame(frame), account=frame.account, conid=frame.conid, sec_type=frame.sec_type,
            exchange=frame.exchange, primary_exchange=frame.primary_exchange, side=frame.action,
            quantity=frame.quantity_text if frame.quantity_text is not None else '', order_type=frame.order_type,
            lmt_price=frame.limit, aux_price=frame.aux, trailing_percent=frame.trail_percent,
            tif=frame.tif or None, parent_id=names.parent_of(frame),
            order_ref=frame.order_ref, what_if=frame.what_if, exact_numbers=not inexact,
            modifies=frame.kind in ('modify', 'duplicate'))

    def _audit(self, row):
        metadata = row.metadata
        if 'notional' not in metadata or 'notional_evaluable' not in metadata:
            raise ObservationError(f'audit row {row.id} (order {row.order_id}) does not say what the order was '
                                   f'valued at, nor that it could not be: {sorted(metadata)}')
        return S.AuditRow(order_id=self.names.of_id(int(row.order_id)), quantity=float(row.quantity),
                          notional=float(metadata['notional']), evaluable=bool(metadata['notional_evaluable']))

    def take(self, conid: int = 0, side: str = '') -> Observed:
        """What happened since this was last asked, and the broker's truth now. ``conid`` and
        ``side`` are those of the caller action that just ran, if one did: the risk gate's
        approvals are read for its opening order."""
        gateway, taps, names, client = self.gateway, self.taps, self.names, self.client_id
        frames = [frame for frame in gateway.frames[self._frames:] if frame.client_id == client]
        # (Every client's handing over is on the taps' record. Another client's answers for no frame of the
        # judged client: it is told by its client id, and waits for ever.)
        exactness = self._exactness(frames, taps.placed[self._placed:])
        view = self.view()
        book = {order.order_id: order for order in view.orders}
        fills = []
        for execution in gateway.executions[self._executions:]:
            history = gateway.history[execution.order.conid]
            fills.append((book[names.of_order(execution.order)],
                          float(history[execution.number - 1]), float(history[execution.number])))
        cancels = [cancel for cancel in gateway.cancels[self._cancels:] if cancel.client_id == client]
        cancelled = []
        for cancel in cancels:
            if cancel.order_id is None:
                continue
            # The order the BROKER says the cancel reached; for one that reached none, the order
            # its id had last named when it arrived (or, if it never named one, the bare id).
            reached = [order for order in gateway.book if order.perm_id in cancel.perm_ids]
            cancelled += ([names.of_order(order) for order in reached]
                          or [names.of_id(cancel.order_id, before=cancel.seq)])
        rows = self._audit_rows()
        evidence = S.Evidence(
            approvals=approvals(taps.asked[self._asked:], conid, side),     # (no side: no question is about it)
            audit=tuple(self._audit(row) for row in rows if row.id > self._audit_id),
            swallowed=tuple(str(entry) for entry in self.world.take_swallowed()),
            tracker_error=str(self.world.trader.order_tracker.health['error']),
            cancels=tuple(cancelled),
            global_cancels=sum(1 for cancel in cancels if cancel.order_id is None),
            link_dropped=not gateway.up_throughout(self._at, client))
        observed = Observed(
            view=view, wires=tuple(self._wire(frame, exactness[frame.seq]) for frame in frames),
            fills=tuple(fills), evidence=evidence,
            inexact=tuple((names.of_frame(frame), exactness[frame.seq]) for frame in frames
                          if exactness[frame.seq]))
        self._frames, self._cancels = len(gateway.frames), len(gateway.cancels)
        self._executions = len(gateway.executions)
        self._placed, self._asked = len(taps.placed), len(taps.asked)
        self._audit_id = rows[-1].id if rows else self._audit_id
        self._at = self._now()
        return observed

    # -- what the caller was told ------------------------------------------------------------------

    def status(self, intent: str) -> str:
        """The status of an intent's row in the server order journal; '' when it has none.

        The DURABLE journal. An intent that production could only claim in its in-memory
        emergency journal (the durable one failed) has no row here: reading that is for
        the component that injects storage faults, which is the only one that can cause it."""
        trader = self.world.trader
        if not intent or trader is None:
            return ''
        row = trader.server_order_journal().get(intent)
        return str(row['status']) if row else ''

    def report(self, reply: Any, intent: str, answered: bool = True):
        """What the caller was told, from structured fields only: whether the call succeeded,
        the orders it names, whether it says nothing was sent, and the durable status of the
        intent. ``answered`` False: the call raised, hung, or its reply did not cross the RPC
        codec, and then there is no reply to read; the journal is read all the same."""
        status = self.status(intent)
        if not answered:
            return S.Report(answered=False, status=status)
        if not callable(getattr(reply, 'is_success', None)) or not hasattr(reply, 'not_submitted'):
            raise ObservationError(f'the answer is not the reply an order entry point gives: {type(reply).__name__}')
        names = self.names
        return S.Report(
            answered=True, ok=bool(reply.is_success()),
            order_ids=tuple(sorted({names.of_id(order_id) for order_id in _order_ids(reply)})),
            not_submitted=bool(reply.not_submitted), status=status,
            disclosed=tuple(sorted({names.of_id(order_id) for order_id in disclosed_ids(reply)})))

    # -- the facts of a world that a scenario cannot misstate ---------------------------------------

    def facts(self) -> dict:
        """What is read off the broker and never stated: the price of every instrument, and
        whether a cancel is confirmed within the documented wait (the disposition's)."""
        return dict(prices=tuple((conid, float(instrument.price))
                                 for conid, instrument in self.gateway.instruments.items()),
                    cancels_confirm=self.gateway.disposition.cancel is not None)

    def env(self, **stated):
        """The world a caller action runs in: the facts, and the opening policies a scenario
        states (each is realised by the scenario, so each is the scenario's to state)."""
        facts = self.facts()
        clash = set(facts) & set(stated)
        if clash:
            raise ObservationError(f'{sorted(clash)} are facts of the world, read off the broker: a scenario does '
                                   f'not state them')
        return S.Env(**facts, **stated)


def _order_ids(reply: Any) -> list:
    """The API order ids an answer names, whatever shape it has: a trade, a list of trades, a
    mapping with ``order_ids`` (a resize, the two halves of a split), a list of ids (a
    cancel-all)."""
    found: list = []

    def visit(value: Any) -> None:
        if value is None or isinstance(value, (str, bytes, bool, float)):
            return
        if isinstance(value, int):
            found.append(value)
        elif isinstance(value, Mapping):
            for key, inner in value.items():
                if key == 'order_ids':
                    visit(list(inner or []))
                elif isinstance(inner, Mapping):
                    visit(inner)
        elif isinstance(value, (list, tuple)):
            for inner in value:
                visit(inner)
        elif getattr(value, 'order', None) is not None:
            found.append(int(value.order.orderId))
        else:
            raise ObservationError(f'an answer names its orders in a shape nobody has read before: '
                                   f'{type(value).__name__}')
    visit(reply.obj)
    visit(getattr(reply, 'execution_outcome', None))
    return found


def disclosed_ids(reply: Any) -> list:
    """The API ids of the working orders an answer says it cancelled on the caller's behalf.

    THE ONE TEXT FALLBACK OF THE HARNESS, and it goes with component C16 of the design
    (``SuccessFail.displaced``: the ids cancelled and the ids put back, as a structured
    field). Production has no such field yet. It says which working exits it cancelled in
    words, in five places, and those five sentences are read here and nowhere else:

        a success     one line of ``warnings`` per order, as ``describe_displaced`` writes it:
                      "cancelled working .. (order N) — reducing orders may not exceed the position"
        a success     ... and, of an order whose cancel was asked for and not seen to end (BUG-207):
                      "a cancel was requested for working .. (order N) and its end has not been seen — .."
        a failure     "Working exit order(s) [..] were CANCELLED to make room for this placement"
        a failure     "PREVIOUS PROTECTION [..] WAS CANCELLED AND COULD NOT BE RESTORED"
        a failure     "A cancel WAS requested for working .. (order N) and its end has not been seen: .."
                      (``outstanding_cancel_sentence``, BUG-207: a cancel that was sent and is not
                      confirmed is named as what it is; the specification asks that the order is NAMED)

    What they do not read is what production says of an order ANOTHER API client placed ("a
    cancel request was sent for order number N; it cannot reach API client M's order"): that
    order was not cancelled, and no world of the catalogue has a second client.

    A test pins each sentence to the production function that writes it, so a change of
    wording fails there and not as a verdict. Nothing else in this module reads what an
    answer says in words, and the module is held to that twice over: its source is read
    for it (outside this function a reply is read by a list of what is ALLOWED: four
    structured things), and real answers of every shape are told again with every word in
    them replaced, and from a copy that notes who reads its words. When C16 lands this
    function reads the field and the patterns go."""
    on_success = (
        re.compile(r'^cancelled working .* \(order (\d+)\) — reducing orders may not exceed the position$'),
        re.compile(r'^a cancel was requested for working .* \(order (\d+)\) and its end has not been seen — '
                   r'that order may still be working or may already be gone$'),
    )
    on_failure = (
        re.compile(r'Working exit order\(s\) \[([\d, ]*)\] were CANCELLED to make room for this placement'),
        re.compile(r'PREVIOUS PROTECTION \[([\d, ]*)\] WAS CANCELLED AND COULD NOT BE RESTORED'),
        re.compile(r'A cancel WAS requested for working [^()]* \(order (\d+)\) and its end has not been seen: '
                   r'that order may still be working or may already be gone\.'),
    )
    found: list = []
    for line in reply.warnings or []:
        for pattern in on_success:
            match = pattern.search(str(line))
            if match:
                found.append(int(match.group(1)))
    said = str(reply.error)                         # (an answer with no error says 'None', which is no sentence)
    for pattern in on_failure:
        for match in pattern.finditer(said):
            found += [int(number) for number in match.group(1).replace(' ', '').split(',') if number]
    return found
