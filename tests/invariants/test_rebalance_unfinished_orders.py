"""Nothing is planned for a sleeve while one of its orders has not finished at the broker.

An addition to the paper-sleeve spec (P1-P7 in ``test_rebalance_sleeve.py``, P8-P11 in
``test_rebalance_unreadable_book.py``, P12-P14 in ``test_rebalance_journal_current.py``), all of which
are left exactly as they are. P12 says what a sleeve may do on a journal that is BEHIND the broker and
deliberately leaves open what it may do while its orders are still WORKING. This is that answer (gap
register G38, BUG-09):

  P15  plan and propose create nothing while an order of the sleeve has not finished at the broker.
       A proposal is EXECUTED on the submission receipt, and a sleeve's inventory is its journal of
       executions: an order that rests at the broker (a MARKET DAY order approved after the close is
       held until the open), or that has filled in part, has not yet put its shares where the next
       plan can see them. For ALL histories of a sleeve's EXECUTED proposals - sent as one broker
       order or as two - in which at least one order is in a state the broker has not ended, whatever
       has executed so far and whatever part of that is journaled: the journal check refuses, and
       plan and propose exit non-zero having priced nothing, created no proposal and no group, and
       written no journal row. A batch created then asks for the same shares again; a repeated SELL
       approved after the first one filled opens a short on a long-only sleeve.

       ... and the refusal is about unfinished orders, not about orders: when every order has ended
       - in ANY of the broker's words for it - and the journal holds exactly what executed, the check
       does not refuse.

"Has not ended" is stated in ib_async's own vocabulary, written out below and held to the installed
library: an order is over when its status is one of the four done words, and can still execute in
every other state the broker reports - including ``ValidationError``, which is what ib_async leaves
on an order IB has sent a warning about (399: "will not be placed at the exchange until ..." is the
one a MARKET DAY order approved after the close draws), and including an order that has filled to
its total while the broker's ``Filled`` has not been observed.

What P15 pins is the REFUSAL, as P12 does: while an order has not ended the journal check raises, and
plan and propose exit non-zero having priced nothing and created nothing. The one thing it leaves
open is WHICH refusal that is: neither its code nor its text is stated here. It does NOT leave open
the other answer the gap register gives for G38 - a batch sized NET of what is still working. Such a
batch need not ask for any share twice, and it fails this property all the same: either the check
does not refuse, or the commands go ahead - exit 0, prices asked for, proposals created. (Measured
2026-12-12 with that answer written into a scratch copy, both ways round: the BUG-09 sequences of
tests/test_rebalance_machine.py and its state machine passed, and all six pinned examples below
failed - "not refused with ..." where the check let the order pass, "plan went ahead with ..." where
the check refused and the command sized around it.) To size a sleeve net of what is working is
therefore to REVISE P15, by the four-point protocol of README.md; it is not something this file
already allows.

Not answered here, as in P12: a journal that is AHEAD of the broker (an unjournaled sale; WP16-F3).
"""
from __future__ import annotations

import datetime as dt
import io

import pytest
from hypothesis import event, example, given, settings, strategies as st
from ib_async import OrderStatus

from rebalance_broker import Broker, BrokerGateway, Operator
from rebalance_fakes import make_doc, write_targets
from trader.rebalance.__main__ import main
from trader.rebalance.fills import check_journal_current
from trader.rebalance.plan import PositionLimits, Refusal
from trader.rebalance.ports import Fill, ProposalRecord

NOW = dt.datetime(2026, 9, 29, 15, 0, tzinfo=dt.timezone.utc)
NAMES = ['AAA', 'BBB', 'CCC']
PRICES = {'AAA': 50.0, 'BBB': 20.0, 'CCC': 125.0}

# The broker's words for an order, as ib_async 3 classifies them - written out, not imported.
ENDED = ['Filled', 'Cancelled', 'ApiCancelled', 'Inactive']
NOT_ENDED = ['PendingSubmit', 'ApiPending', 'PreSubmitted', 'Submitted', 'PendingCancel', 'ValidationError',
             'ApiUpdate']

# What the broker did with one order: (the share of it that executed, in how many executions, its
# last status). A filled order executed whole; an order that ended any other way executed none of it or
# a part; an order that has not ended may have executed none, a part - or ALL of it, when the fill
# arrived and the broker's `Filled` did not.
_filled = st.tuples(st.just(1.0), st.sampled_from([1, 2]), st.just('Filled'))
_ended_otherwise = st.tuples(st.sampled_from([0.0, 0.5]), st.just(1), st.sampled_from(ENDED[1:]))
_not_ended = st.tuples(st.sampled_from([0.0, 0.5, 1.0]), st.sampled_from([1, 2]), st.sampled_from(NOT_ENDED))
fates = st.one_of(_filled, _ended_otherwise, _not_ended)

# One EXECUTED proposal of the sleeve: (name, side, shares, the fate of its order). With a fifth element
# - (the first order's share of the quantity, the fate of the second order) - the server sent it as TWO
# broker orders, each with a fate of its own. Shares and splits are binary fractions: every part is exact.
_names, _sides = st.sampled_from(NAMES), st.sampled_from(['BUY', 'SELL'])
_shares = st.sampled_from([1.0, 7.0, 25.0, 40.0, 0.5, 12.5])
_as_one_order = st.tuples(_names, _sides, _shares, fates)
_as_two_orders = st.tuples(_names, _sides, _shares, fates, st.tuples(st.sampled_from([0.25, 0.5, 0.625]), fates))
histories = st.lists(st.one_of(_as_one_order, _as_two_orders), min_size=1, max_size=5)
flags = st.lists(st.booleans(), min_size=20, max_size=20)        # which executions are already journaled


def test_the_words_above_are_the_brokers_own():
    """Every status ib_async defines is in one list or the other, except the one that is not the
    broker's at all: ``Disconnected`` is this process losing its socket."""
    assert set(ENDED) == set(OrderStatus.DoneStates)
    assert set(NOT_ENDED) == set(OrderStatus.ActiveStates)
    words = {value for name, value in vars(OrderStatus).items() if isinstance(value, str) and name == value}
    assert words - set(ENDED) - set(NOT_ENDED) == set(OrderStatus.UncertainStates) == {'Disconnected'}


@pytest.fixture(scope='module')
def targets_file(tmp_path_factory):
    return write_targets(tmp_path_factory.mktemp('targets'),
                         make_doc(weights={'AAA': 0.25, 'BBB': 0.25, 'CCC': 0.25}))


class Sleeve:
    """A sleeve whose proposals were approved, what the broker has done with each order so far, and
    which of the executions are in the journal."""

    def __init__(self, orders, journaled):
        self.broker = Broker()
        self.gateway = BrokerGateway(self.broker, prices=PRICES)
        operator = Operator(self.gateway)
        for index, (symbol, action, total, fate, *second) in enumerate(orders, start=1):
            record = ProposalRecord(id=index, symbol=symbol, action=action, quantity=total, status='PENDING',
                                    source='rebalance:s2p:2026-08-31', group='sleeve_s2p')
            self.gateway.proposals.append(record)
            if second:
                (share, fate_of_the_second), = second
                first_order, second_order = operator.approve_in_two(record, total * share)
                self._meets(first_order, fate)
                self._meets(second_order, fate_of_the_second)
            else:
                self._meets(operator.approve(record), fate)
        rows = [Fill(sleeve='s2p', ticker=order.symbol, trade_date=dt.date(2026, 9, 29),
                     quantity=order.sign * receipt.shares, price=receipt.price, commission=None,
                     exec_id=receipt.exec_id, order_id=str(order.order_id), proposal_id=order.proposal_id,
                     recorded_at=NOW)
                for order in self.broker.orders.values() for receipt in order.receipts]
        self.gateway.record_fills([row for row, is_journaled in zip(rows, journaled) if is_journaled])
        self.gateway.calls.clear()

    def _meets(self, order, fate) -> None:
        executed, pieces, word = fate
        for _ in range(pieces if executed else 0):
            self.broker.fill(order.order_id, order.total * executed / pieces)
        order.status = word                     # the broker's last word on it, whatever the model wrote

    def not_ended(self) -> list:
        return [order for order in self.broker.orders.values() if order.status not in ENDED]

    def journal_is_exact(self) -> bool:
        """The journal holds what the sleeve's orders executed, name by name: nothing missing, nothing extra."""
        journal = self.gateway.journal.get('s2p', {})
        return all(abs(self.broker.executed(name) - journal.get(name, 0.0)) <= 1e-9 for name in NAMES)

    def state(self) -> tuple:
        gateway = self.gateway
        return ([fill.exec_id for fill in gateway.recorded], {s: dict(t) for s, t in gateway.journal.items()},
                list(gateway.proposals), dict(gateway.groups))


def _refuses(action) -> bool:
    try:
        action()
    except Refusal:
        return True
    return False


def _typed(command: str, sleeve: Sleeve, targets_file) -> int:
    return main([command, str(targets_file), '--today', '2026-09-29', '--band-pct', '0'],
                gateway_factory=lambda: sleeve.gateway, limits=PositionLimits(), out=io.StringIO())


# The register's two cases: a batch approved after the close, both orders held for the open; and 20 of
# 25 filled and journaled while the order is still working. Then the ones nobody typed by hand: the
# status a MARKET DAY order approved after the close really carries, an order that has filled to its
# total without the broker's `Filled`, and the second order of a proposal sent as two.
RESTING = [('AAA', 'BUY', 25.0, (0.0, 1, 'PreSubmitted')), ('BBB', 'BUY', 7.0, (0.0, 1, 'PreSubmitted'))]
PART_FILLED = [('AAA', 'BUY', 40.0, (0.5, 1, 'Submitted')), ('BBB', 'BUY', 7.0, (1.0, 1, 'Filled'))]
HELD_WITH_A_WARNING = [('AAA', 'BUY', 25.0, (0.0, 1, 'ValidationError'))]
FILLED_BUT_NOT_SAID_SO = [('AAA', 'BUY', 25.0, (1.0, 1, 'Submitted'))]
SECOND_OF_TWO = [('AAA', 'SELL', 40.0, (1.0, 1, 'Filled'), (0.625, (0.0, 1, 'PendingCancel')))]
EVERYTHING = [True] * 20
NOTHING = [False] * 20


@settings(max_examples=300, deadline=None)
@example(orders=RESTING, journaled=NOTHING)
@example(orders=PART_FILLED, journaled=EVERYTHING)
@example(orders=HELD_WITH_A_WARNING, journaled=NOTHING)
@example(orders=FILLED_BUT_NOT_SAID_SO, journaled=EVERYTHING)
@example(orders=SECOND_OF_TWO, journaled=EVERYTHING)
@example(orders=SECOND_OF_TWO, journaled=NOTHING)                   # an unjournaled sale beside it: still nothing
@given(orders=histories, journaled=flags)
def test_p15_nothing_is_planned_or_proposed_while_an_order_of_the_sleeve_has_not_ended(
        orders, journaled, targets_file):
    sleeve = Sleeve(orders, journaled)
    before = sleeve.state()
    refused = _refuses(lambda: check_journal_current('s2p', sleeve.gateway, now=NOW))
    assert sleeve.state() == before and 'record_fills' not in sleeve.gateway.method_names   # asking writes nothing
    if sleeve.not_ended():
        event('an order has not ended')
        waiting = [(order.order_id, order.status, order.filled, order.total) for order in sleeve.not_ended()]
        assert refused, f'not refused with {waiting} not ended at the broker'
        for command in ('plan', 'propose'):
            assert _typed(command, sleeve, targets_file) != 0, f'{command} went ahead with {waiting} not ended'
            assert sleeve.state() == before, f'{command} created or journaled something with {waiting} not ended'
        assert not {'price', 'propose', 'ensure_group', 'record_fills'} & sleeve.gateway.method_names
    elif sleeve.journal_is_exact():
        event('every order has ended and the journal is exact')
        assert not refused, 'refused although every order has ended and the journal holds what executed'
