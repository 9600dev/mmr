"""The displaced-record machine with one more rule: an order that crosses the position.

``tests/test_displaced_state_machine.py`` lets Hypothesis choose sequences of
protect / approve / close requests on two held instruments and checks, after
every request, that it touched only its own instrument, that nothing it
cancelled is left on record for a later request, and that every exit it
cancelled is named in its reply or was put back by it.

Every request there is ONE pass through the placement chokepoint. An order
that crosses the position (SELL 130 against 100 held) is two: the reduction of
the position, which cancels the caller's working exits to make room, and then
the opening remainder. The record of what the first pass cancelled has to
survive the second - it did not (BUG-55: the chokepoint reset the record on
every pass, so the reply of a flip whose opening half got that far named
nothing) - and has to be read once, by the request, however the opening half
ends. This machine adds that request, through both doors:

    cross     SELL (held + a share of it), `mmr sell` (direct) or `approve`

whose opening half is, at Hypothesis's choice,

    placed                both halves are at the broker
    refused by the gate   the opening half never reaches the chokepoint
    no order id           it reaches the chokepoint - a second pass - and is
                          refused there; nothing is sent for it

The five checks of the base machine apply unchanged; the fifth is BUG-55's
statement for every sequence: after a crossing order, every exit its reduction
cancelled is named in its reply.

The opening half is not an exit, and the base machine describes a long book
(its third invariant counts every working SELL as a reduction). So that the
sequences after a crossing order stay in that book, the exchange ends an
opening half that was placed before it trades. The risk gate is the real one
(tests/staged_broker.py, ``gate=True``) and is in force for the opening half
of a crossing order only: for every other request of the machine an order that
would open a position is refused, as in the base machine.
"""
import asyncio
import tempfile
from pathlib import Path

from hypothesis import HealthCheck, event, settings, strategies as st
from hypothesis.errors import InvalidArgument
from hypothesis.stateful import RuleBasedStateMachine, precondition, rule

from staged_broker import TERMINAL, audit, names_order, other, staged_stack
from test_displaced_state_machine import DisplacedRecordMachine

_INSTRUMENTS = st.sampled_from(['AUDIT', 'OTHER'])
_DOORS = st.sampled_from(['direct', 'approve'])
_OPENING_HALVES = st.sampled_from(['placed', 'refused-by-the-gate', 'no-order-id'])
_BEYOND = st.sampled_from([0.25, 0.5, 1.0])          # how far past the position, as a share of it


def _observed(what):
    """Counted in `--hypothesis-show-statistics`; a no-op when the machine is driven by hand."""
    try:
        event(what)
    except InvalidArgument:
        pass


class WithOrdersThatCrossThePosition(DisplacedRecordMachine):
    """The base machine's requests, plus the crossing order."""

    def __init__(self):
        RuleBasedStateMachine.__init__(self)
        self.directory = Path(tempfile.mkdtemp(prefix='displaced-crossing-'))
        self.loop = asyncio.new_event_loop()
        self.stack = staged_stack(self.directory, held=100, other_held=50, gate=True)
        self.broker = self.stack.broker
        self.contracts = {'AUDIT': audit(), 'OTHER': other()}
        self.calls = 0
        # In force for the opening half of a crossing order and for nothing else.
        self.gate = self.stack.trader.risk_gate
        self.stack.trader.risk_gate = None
        self.crossings = []                              # (door, how the opening half ended, exits cancelled)

    @precondition(lambda self: any(self.broker.held(contract) > 0 for contract in self.contracts.values()))
    @rule(symbol=_INSTRUMENTS, door=_DOORS, opening=_OPENING_HALVES, beyond=_BEYOND)
    def cross(self, symbol, door, opening, beyond):
        contract = self.contracts[symbol]
        broker, trader = self.broker, self.stack.trader
        held = broker.held(contract)
        if held <= 0:
            return                                       # the other instrument is the one still held
        extra = max(1.0, round(held * beyond))
        cancels_before, sent_before = len(broker.cancels), len(broker.sent)
        if opening == 'no-order-id':
            broker.no_order_id(nth=2)                    # the reduction gets its id; the opening half none
        if opening != 'refused-by-the-gate':
            trader.risk_gate = self.gate

        async def send(contract):
            if door == 'direct':
                return await self.stack.api.place_order_simple(
                    contract, 'SELL', equity_amount=None, quantity=held + extra, limit_price=None,
                    market_order=True)
            return await self.stack.api.place_expressive_order(
                contract, 'SELL', held + extra, {'order_type': 'MARKET'}, algo_name='proposal')

        try:
            result = self._request(symbol, f'crossing-{opening}', send, ('MKT', 'SELL'))
        finally:
            trader.risk_gate = None

        outcome = getattr(result, 'execution_outcome', None) or (result.obj if isinstance(result.obj, dict) else None)
        assert outcome is not None and outcome['reduction']['status'] == 'SUBMITTED', (
            f'the reduction of {held:g} {symbol} did not go out: {result.error!r}')
        ended = outcome['opening']['status']
        assert ended == 'SUBMITTED' or opening != 'placed' or 'isk gate' in str(outcome['opening'].get('error')), (
            f'the opening half was to be placed and ended {ended}: {outcome["opening"]}')
        cancelled = [order_id for order_id in broker.cancels[cancels_before:]
                     if broker.status(order_id) != 'Filled']
        # BUG-55's statement, said once more where the crossing order is (the base machine's
        # fifth check has already made it): every exit the reduction cancelled is in the reply.
        assert all(names_order(result, order_id) for order_id in cancelled), (
            f'{door} SELL {held + extra:g} {symbol} cancelled {cancelled} and its reply names '
            f'{[order_id for order_id in cancelled if names_order(result, order_id)]}: {result.warnings!r}')
        self.crossings.append((door, ended, len(cancelled)))
        _observed(f'crossing order: opening half {ended}, '
                  f'{min(len(cancelled), 2)}{"+" if len(cancelled) > 2 else ""} exit(s) cancelled')
        # The exchange ends an opening half that was placed before it trades: the book stays long.
        for sent in broker.sent[sent_before:]:
            if sent.quantity == extra and sent.order_id in outcome['opening'].get('order_ids', []):
                trade = broker.trades[sent.order_id]
                if trade.orderStatus.status not in TERMINAL:
                    broker._end(trade, 'Cancelled')


_SUPPRESS = [HealthCheck.too_slow, HealthCheck.filter_too_much]
TestProtectApproveCloseAndCross = WithOrdersThatCrossThePosition.TestCase
TestProtectApproveCloseAndCross.settings = settings(max_examples=60, stateful_step_count=10, deadline=None,
                                                    derandomize=True, suppress_health_check=_SUPPRESS)


def _checked(machine):
    machine.no_record_of_cancelled_exits_is_left_for_a_later_request()
    machine.working_exits_never_exceed_the_position()


def test_the_machine_reaches_the_crossing_order_whose_two_halves_are_both_placed():
    """The machine's own steps, by hand, so that what it is said to reach is seen to be
    reached: two working exits, a crossing order through each door with its opening half
    placed, refused by the gate and refused at the chokepoint - every one of them with the
    exits it cancelled named, and the record empty in between."""
    machine = WithOrdersThatCrossThePosition()
    try:
        for door in ('direct', 'approve'):
            for opening, ended in (('placed', 'SUBMITTED'), ('refused-by-the-gate', 'REJECTED'),
                                   ('no-order-id', 'REJECTED')):
                machine.protect('AUDIT', 'accepted', 0.5, 8.0)
                machine.protect('AUDIT', 'accepted', 0.25, 7.25)
                _checked(machine)
                machine.cross('AUDIT', door, opening, 0.25)
                _checked(machine)
                assert machine.crossings[-1] == (door, ended, 2)
                # the reduction is what is left working; the next round replaces it with stops
                (reduction,) = machine.broker.working(audit())
                assert (reduction.order_type, reduction.quantity) == ('MKT', 100.0)
                machine.broker._end(machine.broker.trades[reduction.order_id], 'Cancelled')
        assert machine.broker.held(audit()) == 100 and machine.broker.working(other()) == []
    finally:
        machine.teardown()
