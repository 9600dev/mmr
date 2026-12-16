"""What reaches the broker for an EXIT around a send that met a closed socket.

Fix unit D04 (owner decision 17b) gives a reservation back in exactly one
state: ib_async refused to send the order because its socket was not
connected. Its exit-safety statement has two halves, and this file is both of
them measured and kept, for the nineteen exits of
``tests/test_exits_after_refused_publication.py`` - a plain and a partial
close, a cover and a partial cover of a short, closes beside the caller's own
stop, both directions of an order through zero (its reduction half), an
executor's close and its time exit beside its own stop, the direct door, a
currency, a future and an option, a protective stop, a resize trim, a GTC
limit - on the real stack of ``tests/reconnect_harness.py``:

* WHERE THE UNIT ACTS (the socket closes between an exit's reservation and
  its send, by a peer close and by a forced reconnect): nothing more reaches
  the broker for the cut placement than before - the cut order is not sent,
  what went before it (the stop, its cancel) is unchanged - the reply says
  that nothing was sent, nothing stays reserved, and after the reconnect the
  next exit of the same shares goes out WHOLE.
* EVERYWHERE ELSE nothing changes. A reconnect before the order; the socket
  down before an order id is allocated; the socket closing as the order
  leaves, or after it was accepted: the frames are those of the undisturbed
  exit, and an order that DID leave the process keeps its shares - the next
  exit is deferred, or cut down to what that order leaves free, exactly as
  before.

The same 152 scenarios, and 14 more with opening orders, were driven on the
tree before the unit (9081610) and on the tree with it, and the two records
compared field by field: 116 identical, among them every scenario outside
the cut; in the 38 cut scenarios the wire of the cut placement is identical
(34 cancels on both trees), and after the reconnect 26 exits that were
DEFERRED before are placed, 2 that were cut down (SELL 1 of the 2 asked) are
placed as asked, and 10 go out as they did. 174 order frames before, 200
after: the 26.

WHAT THE GATEWAY DOES NOT MODEL: a broker. It acknowledges an order and a
cancel and nothing more, and lists no open orders to a new connection - which
is why an order that left before the socket closed stays reserved here for
good; that is the unobserved-send contract, not this unit's subject.
"""
import pytest

import test_exits_after_refused_publication as exits
from trader.trading.executioner import ORDER_NOT_SENT

EXITS = exits.EXITS
HELD = {exits.AAPL.conId: 100.0, exits.BHP.conId: -40.0, exits.EURUSD.conId: 20_000.0, exits.ES.conId: -2.0,
        exits.CALLS.conId: 3.0}
CONTRACT = {contract.conId: contract for contract in (exits.AAPL, exits.BHP, exits.EURUSD, exits.ES, exits.CALLS)}


def _orders(exit_) -> list:
    """The orders an exit sends when nothing disturbs it (the table of the
    publication file): ('place', side, quantity, type, conId, owner)."""
    return [entry for entry in exits.SENT[exit_] if entry[0] == 'place']


def _named(functions):
    return [pytest.param(function, id=function.__name__) for function in functions]


class Scene:
    """One world, an exit placed in it under a link event, and - once the
    link is back - the next exit of the same shares: a plain market order
    through the approve door, for the quantity the exit's last order had."""

    def __init__(self, tmp_path, monkeypatch, exit_, event):
        self.exit, self.world = exit_, exits.World(tmp_path, monkeypatch)
        world = self.world
        try:
            exits.CONTROL(world)
            del world.broker[:]
            self.arrived = []                      # the id each order had when it reached its reservation
            self._watch_reservations()
            self.replies = [exits._reply(reply) for reply in event(self)]
            world.settle()
            self.frames = exits._summary(exits._by_place(world.broker, [])[0])
            self.books = world.run(world.trader.list_order_reservations())
        except BaseException:
            world.close()
            raise

    def _watch_reservations(self) -> None:
        trader, real = self.world.trader, self.world.trader.reserve_broker_order

        async def reserving(order, is_exit=False, contract=None):
            self.arrived.append(int(order.orderId or 0))
            await real(order, is_exit=is_exit, contract=contract)
            for hook in list(self.after_reservation):
                hook(len(self.arrived))

        self.after_reservation = []
        trader.reserve_broker_order = reserving

    def place(self):
        return self.exit(self.world)

    def the_next_exit(self) -> dict:
        """After the reconnect. Returns what it sent and what is reserved."""
        world = self.world
        world.reconnected()
        assert world.set_up()
        _place, action, quantity, _type, con_id, _owner = _orders(self.exit)[-1]
        contract = CONTRACT[con_id]
        reserved = world.run(world.trader.unobserved_reduction_quantity(contract, action))
        del world.broker[:]
        reply = exits._reply(world.run(world.trader.place_expressive_order(
            contract, action, quantity, dict(exits.MARKET), client_intent_id='the-next-exit')))
        world.settle()
        sent = exits._summary(exits._by_place(world.broker, [])[0])
        on_the_live_connection = all(session is world.gateway.session for _kind, _what, session in world.broker)
        return dict(reply=reply, sent=sent, reserved=reserved, asked=(action, float(quantity), con_id),
                    free=abs(HELD[con_id]) - reserved, on_the_live_connection=on_the_live_connection)

    def close(self) -> None:
        self.world.close()


@pytest.fixture
def scene(tmp_path, monkeypatch):
    made = []

    def make(exit_, event) -> Scene:
        made.append(Scene(tmp_path, monkeypatch, exit_, event))
        return made[-1]

    yield make
    for one in made:
        one.close()


# ------------------------------------------------------------------------------ the link events

def undisturbed(scene):
    return scene.place()


def a_reconnect_before_the_order(scene):
    scene.world.drop()
    scene.world.reconnected()
    return scene.place()


def the_socket_is_down_before_the_order(scene):
    scene.world.gateway.connects.extend(['refuse'] * 3)
    scene.world.drop()
    scene.world.settle()
    return scene.place()


def _cut(scene, close):
    last = len(_orders(scene.exit))
    scene.after_reservation.append(lambda count: close() if count == last else None)
    return scene.place()


def a_peer_close_between_the_reservation_and_the_send(scene):
    return _cut(scene, scene.world.drop)


def a_forced_reconnect_between_the_reservation_and_the_send(scene):
    return _cut(scene, scene.world.trader.reconnect)


def the_order_leaves_and_the_socket_closes(scene):
    scene.world.gateway.fail('placeOrder', 'hangup', nth=len(_orders(scene.exit)))
    return scene.place()


def the_socket_closes_after_the_order_was_accepted(scene):
    replies = scene.place()
    scene.world.drop()
    scene.world.settle()
    return replies


CUTS = [a_peer_close_between_the_reservation_and_the_send, a_forced_reconnect_between_the_reservation_and_the_send]
LEFT_THE_PROCESS = [the_order_leaves_and_the_socket_closes, the_socket_closes_after_the_order_was_accepted]


def _as_stated(exit_) -> list:
    return [entry if entry[0] == 'cancel' else entry[:2] + (float(entry[2]),) + entry[3:] for entry in exits.SENT[exit_]]


# ------------------------------------------------------------------------------ where the unit acts

@pytest.mark.parametrize('cut', _named(CUTS))
@pytest.mark.parametrize('exit_', _named(EXITS))
def test_an_exit_cut_before_its_send_sends_nothing_more_reserves_nothing_and_the_next_exit_goes_out_whole(
        scene, exit_, cut):
    cut_scene = scene(exit_, cut)

    # The cut placement: everything before the cut order reached the broker as it always does
    # (a stop, and its cancel, where the exit displaces one); the cut order did not; nothing else did.
    stated = _as_stated(exit_)
    assert cut_scene.frames == stated[:-1] and stated[-1][0] == 'place'
    refused = cut_scene.replies[-1]
    assert not refused['success'] and refused['not_submitted'] is True and refused['placed'] == 0
    assert ORDER_NOT_SENT in refused['error'] and 'DEFERRED' not in refused['error']
    # (the trim's own door wraps every failure in its standing words; its reply is flagged all the same)
    assert ('UNKNOWN' in refused['error']) is (exit_ is exits.resize_trim)
    assert all(reply['success'] for reply in cut_scene.replies[:-1])
    assert cut_scene.books == [], 'an order that was not sent is still on the books'

    # After the reconnect: nothing is spoken for, and the next exit of those shares is placed whole.
    later = cut_scene.the_next_exit()
    action, quantity, con_id = later['asked']
    assert later['reserved'] == 0.0
    assert later['reply']['success'], later['reply']['error']
    assert later['sent'] == [('place', action, quantity, 'MKT', con_id, 'proposal')]
    assert later['on_the_live_connection']
    assert cut_scene.world.errors == []


# ------------------------------------------------------------------------------ everywhere else

@pytest.mark.parametrize('exit_', _named(EXITS))
def test_a_reconnect_before_the_order_changes_nothing_an_exit_sends(scene, exit_):
    assert scene(exit_, a_reconnect_before_the_order).frames == _as_stated(exit_)


@pytest.mark.parametrize('exit_', _named(EXITS))
def test_with_the_socket_down_before_the_order_nothing_is_sent_or_reserved_and_the_next_exit_goes_out(
        scene, exit_):
    """Refused before an order id is allocated: the clean "nothing was sent"
    that existed before the unit. Unchanged - and the cut state now ends the
    same way."""
    down = scene(exit_, the_socket_is_down_before_the_order)
    assert down.frames == [] and down.books == []
    assert not any(reply['success'] for reply in down.replies)
    assert all(reply['not_submitted'] is True for reply in down.replies)
    assert not any(ORDER_NOT_SENT in reply['error'] for reply in down.replies), 'the proof was claimed for no send'
    later = down.the_next_exit()
    action, quantity, con_id = later['asked']
    assert later['reserved'] == 0.0 and later['sent'] == [('place', action, quantity, 'MKT', con_id, 'proposal')]


@pytest.mark.parametrize('event', _named(LEFT_THE_PROCESS))
@pytest.mark.parametrize('exit_', _named(EXITS))
def test_an_order_that_left_the_process_keeps_its_shares_through_the_reconnect(scene, exit_, event):
    """The other side of the proof. The frame was written - the socket closed
    as it arrived, or after the order was accepted - so nothing is given
    back: every frame of the exit reached the broker, its last order is
    still reserved after the reconnect, and the next exit of the same shares
    gets exactly what that order leaves free - nothing, or the remainder."""
    left = scene(exit_, event)
    assert left.frames == _as_stated(exit_)
    assert not any(ORDER_NOT_SENT in reply['error'] for reply in left.replies)
    assert len(left.books) == 1, 'the order that may be working is not on the books'

    later = left.the_next_exit()
    action, quantity, con_id = later['asked']
    assert later['reserved'] == quantity, 'the shares of an order that left the process were released'
    if later['free'] <= 0:
        assert later['sent'] == [] and not later['reply']['success']
        assert later['reply']['error'].startswith('DEFERRED:') and later['reply']['not_submitted'] is True
    else:
        assert later['sent'] == [('place', action, min(quantity, later['free']), 'MKT', con_id, 'proposal')]


# ------------------------------------------------------------------------------ one hand-over per order id

@pytest.mark.parametrize('event', _named([undisturbed] + CUTS + LEFT_THE_PROCESS))
@pytest.mark.parametrize('exit_', _named(EXITS))
def test_every_order_reaches_its_reservation_with_no_id_of_its_own(scene, exit_, event):
    """What makes "nothing was written for this hand-over" mean "this order
    was not sent": an order is given its id where it is reserved, and so is
    handed over under it once. For every exit, undisturbed and around every
    link event, the next exit included."""
    one = scene(exit_, event)
    if event is not undisturbed:
        one.the_next_exit()
    assert one.arrived and set(one.arrived) == {0}
