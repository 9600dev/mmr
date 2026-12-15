"""An executor ENTRY can be an EXIT in the server's classification - pinned by name, as found.

The executor is long-only, and it never sends a BUY over a short it can SEE: the opening reads
the account's positions and refuses ("long-only automated entry cannot overlap an existing
broker short position"). But what an order IS is decided later and elsewhere - by the Trader,
against the position the broker reports when the order arrives (``order_reduces_exposure`` /
``split_for_order``). When the account is short in the instrument and the executor's own read
did not show it, the executor's entry goes out and the server calls it a reduction: its
``ORDER_SUBMITTED`` event is stamped ``exit_class``, and an exit-class order faces no opening
gate. Two ways the read misses the short, both driven here through the real stack
(``native_protection_owner``: MMR's propose and approve, the RPC handlers, the Trader's
coordinator and placement sink over a fake broker transport):

  the short appears after the read   it is sold between the executor's position read and the
                                     server's (a manual short, executed in that second);
  the read comes back incomplete     the executor's position snapshot has no rows and says so
                                     (a positions request that was not answered) while the
                                     account has been short all along; the long-only check
                                     reads only the rows it was given.

WHY THIS IS PINNED (2026-12-12, remediation unit U24). The system's first rule is that an exit
is never refusable, and the remediation plan reads "exit" as what the SERVER classifies. U24
changed what the executor does with an ENTRY - refuse one whose exit rule it cannot keep
(BUG-08, BUG-40), size one whose probability is not a number at no confidence (BUG-21) - on
the argument that an entry is not an exit. In the two states above it is one, to the server:
the unit's review measured that the refused entry is an order the code sends today and the
Trader stamps ``exit_class``, and the resized one is the same. The executor decides before
the server classifies and cannot know the answer, so no executor-side version of either
change is free of the difference. Both were taken out again, and the question went to the
owner: does the first rule cover an executor entry that lands on a short the executor did not
see?

DECIDED 2026-12-13 (decision 8): "no order refused; when the rule cannot be stored at
apply_fill store none and log an ERROR ... The holding loses its time exit, keeps stop /
strategy SELL / mmr close". So the entry goes out whatever exit rule it carries - that test
no longer says TODAY - and what happens AFTER such an entry fills is part of it (unit D71):
the fill is applied and the holding is recorded, with the rule kept where it can be and as
none where it cannot (BUG-08, BUG-40).

The test still named TODAY says what the code does, by name. It does not say it is right: a
probability that is not a number being sized at FULL confidence is BUG-21
(tests/test_executor_opening_admission.py), and over a short the executor did not see that
order is, to the server, an exit that goes out today: a change that refuses or resizes it is
the owner's to approve, and whoever lands it rewrites that test to what the owner decided.

DECIDED 2026-12-13 (decision 59, the rider of that review): "Refuse the open (recommended);
closes unaffected". The second of the two states is one the executor CAN know about: the read
says of itself that it is incomplete. An entry is no longer sent on such a read (unit D68) -
nothing proposed, nothing approved, no intent, one ``refused`` decision row - so the three
tests of the unseen short are split: the short that appears AFTER a complete read keeps every
assertion it had (no executor-side rule can see it), and the read that comes back incomplete
has its own section, where nothing reaches the broker whatever the entry carries.

The last section is the side that is NOT in question: an exit is never the exit rule's
business - a SELL closes the holding whatever its own signal carries in an entry's fields.
"""
import datetime as dt

import pandas as pd
import pytest

from test_auto_executor import (  # noqa: F401  (fixtures: the real SDK, proposal store, RPC handlers and Trader)
    TS, native_protection_owner, native_submit_owner)
from trader.data.event_store import EventType
from trader.objects import Action
from trader.trading.position_sizing import PositionSizingConfig

UTC = dt.timezone.utc


def _at(ctx, monkeypatch, bar_ts):
    monkeypatch.setattr(ctx.manager, '_now_utc',
                        lambda: (bar_ts.tz_localize('UTC') + pd.Timedelta(seconds=10)).to_pydatetime())


def _the_short_appears_after_the_executors_read(ctx, monkeypatch, short):
    """Flat when the executor reads its positions; short when the Trader classifies the order."""
    ctx.server.inventory = 0
    place = ctx.rpc.place_expressive_order

    def placed_after_a_manual_short(**kwargs):
        ctx.server.inventory = short
        return place(**kwargs)

    monkeypatch.setattr(ctx.rpc, 'place_expressive_order', placed_after_a_manual_short)


def _the_executors_position_read_comes_back_incomplete(ctx, monkeypatch, short):
    """Short all along; the executor's snapshot has no position rows and says it is incomplete."""
    ctx.server.inventory = short
    answered = ctx.rpc.execution_snapshot

    def unanswered_positions(**kwargs):
        snapshot = dict(answered(**kwargs))
        snapshot['positions_complete'] = False
        snapshot['positions'] = []
        return snapshot

    monkeypatch.setattr(ctx.rpc, 'execution_snapshot', unanswered_positions)


# The short no executor-side rule can see: its read was complete and showed none.
UNSEEN = {
    'the short appears after the executor read flat': _the_short_appears_after_the_executors_read,
}
# What the refused entry's decision row says (decision 59, unit D68).
READ_INCOMPLETE = 'the position read is incomplete: an automated entry is not sent on it'

# What the entry carries as its exit rule. The first can be kept; the others are the registered
# values of BUG-08 / BUG-40 and the text the holding record would cast.
ENTRY_RULES = {
    'a rule that can be kept': dict(max_hold_bars=5),
    'text the column would cast': dict(max_hold_bars='5'),
    'the tuple from a trailing comma': dict(max_hold_bars=(20,)),
    'a time that states a UTC offset': dict(close_by_time=dt.time(15, 45, tzinfo=UTC)),
}
# (close_by_time, max_hold_bars) of the holding recorded when such an entry has filled: the rule
# as given where it can be kept, none where it cannot (decision 8).
RECORDED_RULE = {
    'a rule that can be kept': (None, 5),
    'text the column would cast': (None, 5),
    'the tuple from a trailing comma': (None, None),
    'a time that states a UTC offset': (None, None),
}


def reached_the_broker(ctx):
    """(action, type, quantity, what the server called it) of every order handed to the broker."""
    exit_class = {int(event.order_id): bool((event.metadata or {}).get('exit_class'))
                  for event in ctx.server.event_store.query_all(limit=100)
                  if event.event_type == EventType.ORDER_SUBMITTED}
    return [(trade.order.action, trade.order.orderType, float(trade.order.totalQuantity),
             'exit' if exit_class[int(trade.order.orderId)] else 'opening') for trade in ctx.server.placed]


def decisions(ctx):
    return ctx.manager.state.db.execute('SELECT action, decision, reason FROM auto_exec_bar_log ORDER BY created',
                                        fetch='all')


def nothing_was_sent_on_the_incomplete_read(ctx, short):
    """Nothing proposed, nothing approved, nothing at the broker, no intent; one refused row
    that says why; the short is where it was."""
    assert ctx.server.placed == [] and ctx.rpc_calls == [] and ctx.proposals.query(limit=10) == []
    assert ctx.manager.intents.all() == [] and ctx.server.inventory == short
    assert decisions(ctx) == [('BUY', 'refused', READ_INCOMPLETE)]


# ---------------------------------------------------------------------------
# The short the executor can see: its own rule, and nothing is sent.
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('rule', sorted(ENTRY_RULES))
def test_an_entry_over_a_short_the_executor_can_see_is_refused_whatever_its_rule(
        native_protection_owner, monkeypatch, rule):
    ctx = native_protection_owner
    ctx.server.inventory = -50
    _at(ctx, monkeypatch, TS)

    ctx.manager._process_signal(ctx.work(quantity=4, **ENTRY_RULES[rule]))

    assert ctx.server.placed == [] and ctx.rpc_calls == [] and ctx.proposals.query(limit=10) == []
    assert ctx.manager.intents.all() == [] and ctx.server.inventory == -50
    (action, decision, reason), = decisions(ctx)
    assert (action, decision) == ('BUY', 'refused')
    if rule == 'a rule that can be kept':
        assert 'long-only' in reason and 'short position' in reason, 'the executor\'s own rule, by name'


# ---------------------------------------------------------------------------
# The short the executor did not see, after a read that was complete: the entry goes out, and
# the server calls it an exit.
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('rule', sorted(ENTRY_RULES))
@pytest.mark.parametrize('unseen', sorted(UNSEEN))
def test_an_entry_over_a_short_the_executor_did_not_see_is_sent_and_is_an_exit_at_the_server(
        native_protection_owner, monkeypatch, unseen, rule):
    """Whatever exit rule the entry carries. Short 50, BUY 4: the order reaches the broker, the
    Trader stamps it exit_class, and its fill buys back 4 of the 50. The fill is then applied:
    the holding is recorded, with the rule as given where it can be kept and none where it
    cannot."""
    ctx = native_protection_owner
    UNSEEN[unseen](ctx, monkeypatch, -50)
    _at(ctx, monkeypatch, TS)

    ctx.manager._process_signal(ctx.work(quantity=4, **ENTRY_RULES[rule]))

    assert reached_the_broker(ctx) == [('BUY', 'MKT', 4.0, 'exit')]
    assert [(action, decision) for action, decision, _reason in decisions(ctx)] == [('BUY', 'open')]
    opening, = ctx.server.placed
    ctx.fill(opening)
    assert ctx.server.inventory == -46

    ctx.manager.manage_positions()
    held = ctx.manager.state.open_position(ctx.owner, ctx.contract.conId)
    assert held['quantity'] == 4 and (held['close_by_time'], held['max_hold_bars']) == RECORDED_RULE[rule]
    assert reached_the_broker(ctx) == [('BUY', 'MKT', 4.0, 'exit')]


# ---------------------------------------------------------------------------
# The same order when its SIZE comes from the signal's probability (no quantity, no amount).
# ---------------------------------------------------------------------------

def _confidence_floor(monkeypatch, floor):
    """The fixture's sizing (1000 at full confidence, 10 a share) with the given floor: the size
    at confidence 0 is ``floor`` of it. The shipped floor is 0.3 (config_defaults/position_sizing.yaml)."""
    config = PositionSizingConfig(base_position_usd=1000, min_position_usd=1, max_position_usd=10000,
                                  min_confidence_scale=floor, volatility_adjustment=False)
    monkeypatch.setattr(PositionSizingConfig, 'load', staticmethod(lambda path=None: config))


@pytest.mark.parametrize('floor, probability, order', [
    (0.3, 1.0, [('BUY', 'MKT', 100.0, 'exit')]),
    (0.3, 0.5, [('BUY', 'MKT', 65.0, 'exit')]),
    (0.3, 0.0, [('BUY', 'MKT', 30.0, 'exit')]),
    (0.0, 1.0, [('BUY', 'MKT', 100.0, 'exit')]),
    (0.0, 0.0, []),                                     # 1 dollar at 10 a share: no whole share to buy
], ids=['floor 0.3, certain', 'floor 0.3, even odds', 'floor 0.3, no confidence',
        'no floor, certain', 'no floor, no confidence'])
@pytest.mark.parametrize('unseen', sorted(UNSEEN))
def test_an_auto_sized_entry_over_a_short_the_executor_did_not_see_is_an_exit_of_the_size_its_confidence_gives(
        native_protection_owner, monkeypatch, unseen, floor, probability, order):
    """The control for the test below: the size of this order IS the confidence."""
    ctx = native_protection_owner
    _confidence_floor(monkeypatch, floor)
    UNSEEN[unseen](ctx, monkeypatch, -500)
    _at(ctx, monkeypatch, TS)

    ctx.manager._process_signal(ctx.work(quantity=0, probability=probability, max_hold_bars=5))

    assert reached_the_broker(ctx) == order
    if not order:
        assert [(action, decision) for action, decision, _reason in decisions(ctx)] == [('BUY', 'open_failed')]


@pytest.mark.parametrize('floor', [0.3, 0.0], ids=['floor 0.3', 'no floor'])
@pytest.mark.parametrize('unseen', sorted(UNSEEN))
def test_TODAY_an_auto_sized_entry_whose_probability_is_not_a_number_is_a_full_size_exit_at_the_server(
        native_protection_owner, monkeypatch, unseen, floor):
    """BUG-21 sizes a NaN probability at FULL confidence; over a short the executor did not see
    that full-size order is, to the server, an exit. Sized at no confidence it would be the 30
    shares, or the nothing, of the table above."""
    ctx = native_protection_owner
    _confidence_floor(monkeypatch, floor)
    UNSEEN[unseen](ctx, monkeypatch, -500)
    _at(ctx, monkeypatch, TS)

    ctx.manager._process_signal(ctx.work(quantity=0, probability=float('nan'), max_hold_bars=5))

    assert reached_the_broker(ctx) == [('BUY', 'MKT', 100.0, 'exit')]
    opening, = ctx.server.placed
    ctx.fill(opening)
    assert ctx.server.inventory == -400


# ---------------------------------------------------------------------------
# The short behind a read that SAYS it is incomplete: the entry is not sent (decision 59).
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('rule', sorted(ENTRY_RULES))
def test_an_entry_on_a_position_read_that_says_it_is_incomplete_is_not_sent_whatever_its_rule(
        native_protection_owner, monkeypatch, rule):
    """Short 50 all along, BUY 4, the executor's snapshot lists no row and says the positions
    are incomplete. Until D68 this BUY went out and the Trader stamped it exit_class."""
    ctx = native_protection_owner
    _the_executors_position_read_comes_back_incomplete(ctx, monkeypatch, -50)
    _at(ctx, monkeypatch, TS)

    ctx.manager._process_signal(ctx.work(quantity=4, **ENTRY_RULES[rule]))

    nothing_was_sent_on_the_incomplete_read(ctx, -50)


@pytest.mark.parametrize('floor, probability', [(0.3, 1.0), (0.3, 0.5), (0.3, 0.0), (0.0, 1.0), (0.0, 0.0)],
                         ids=['floor 0.3, certain', 'floor 0.3, even odds', 'floor 0.3, no confidence',
                              'no floor, certain', 'no floor, no confidence'])
def test_an_auto_sized_entry_on_a_position_read_that_says_it_is_incomplete_is_not_sent_whatever_its_confidence(
        native_protection_owner, monkeypatch, floor, probability):
    """The sizes of the table above - 100, 65, 30, 100 shares and none - are not reached: the
    entry is refused before anything is proposed, so nothing is sized."""
    ctx = native_protection_owner
    _confidence_floor(monkeypatch, floor)
    _the_executors_position_read_comes_back_incomplete(ctx, monkeypatch, -500)
    _at(ctx, monkeypatch, TS)

    ctx.manager._process_signal(ctx.work(quantity=0, probability=probability, max_hold_bars=5))

    nothing_was_sent_on_the_incomplete_read(ctx, -500)


@pytest.mark.parametrize('floor', [0.3, 0.0], ids=['floor 0.3', 'no floor'])
def test_an_auto_sized_entry_whose_probability_is_not_a_number_is_not_sent_on_a_read_that_says_it_is_incomplete(
        native_protection_owner, monkeypatch, floor):
    """BUG-21's full-size order is not an exit here any more: there is no order."""
    ctx = native_protection_owner
    _confidence_floor(monkeypatch, floor)
    _the_executors_position_read_comes_back_incomplete(ctx, monkeypatch, -500)
    _at(ctx, monkeypatch, TS)

    ctx.manager._process_signal(ctx.work(quantity=0, probability=float('nan'), max_hold_bars=5))

    nothing_was_sent_on_the_incomplete_read(ctx, -500)


# ---------------------------------------------------------------------------
# NOT in question: an exit is never the exit rule's business.
# ---------------------------------------------------------------------------

# What a SELL signal can carry in the fields that belong to an entry.
A_SELL_CARRIES = {
    'the tuple and a time that states a UTC offset': dict(max_hold_bars=(20,),
                                                         close_by_time=dt.time(15, 45, tzinfo=UTC)),
    'a number no column holds and a datetime': dict(max_hold_bars=float('nan'),
                                                   close_by_time=dt.datetime(2026, 7, 6, 15, 45)),
    'text in both fields': dict(max_hold_bars='abc', close_by_time='soon'),
    'a probability that is not a number': dict(probability=float('nan')),
}


@pytest.mark.parametrize('carried', sorted(A_SELL_CARRIES))
def test_a_sell_closes_the_holding_whatever_its_signal_carries_in_an_entrys_fields(
        native_protection_owner, monkeypatch, carried):
    """4 bought beside 100 the account already held, the stop working. What the SELL signal
    carries in max_hold_bars / close_by_time / probability plays no part: the stop is cancelled,
    the 4 are sold as an exit, and the account is back at its own 100."""
    ctx = native_protection_owner
    owner, conid = ctx.owner, ctx.contract.conId
    _at(ctx, monkeypatch, TS)
    ctx.manager._process_signal(ctx.work(quantity=4, max_hold_bars=20))
    opening, = ctx.server.placed
    ctx.fill(opening)
    ctx.manager.manage_positions()                      # the disaster stop goes out
    assert ctx.manager.state.open_position(owner, conid)['protective_order_id'] is not None

    later = TS + pd.Timedelta(minutes=2)
    _at(ctx, monkeypatch, later)
    ctx.manager._process_signal(ctx.work(action=Action.SELL, bar_ts=later, **A_SELL_CARRIES[carried]))

    assert reached_the_broker(ctx) == [
        ('BUY', 'MKT', 4.0, 'opening'), ('SELL', 'STP', 4.0, 'exit'), ('SELL', 'MKT', 4.0, 'exit')]
    _opening, stop, closing = ctx.server.placed
    assert stop.orderStatus.status == 'Cancelled'
    ctx.fill(closing)
    ctx.manager.manage_positions()
    assert ctx.manager.state.open_position(owner, conid) is None and ctx.server.inventory == 100
