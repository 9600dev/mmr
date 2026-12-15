"""An opening is authorised only by a proposal id that is exactly an int (fix unit D95).

BUG-123, the owner's decision 69 of 2026-12-13 ("Refuse an opening whose proposal id is
not exactly an int"). With ``require_proposal_approval`` on,
``TraderServiceApi.place_expressive_order`` read the stored proposal with the id as the
request spelled it. The store answers row 1 for ``1.0``, ``'1'``, ``' 1 '``, ``'01'`` and
``True`` alike, and the idempotency key the match expects for a manual proposal is derived
from the id as spelled (``proposal:1.0``, ``proposal:True``): each spelling was a key the
server journal had never seen, so one approval authorised one opening per spelling.

The rules, each held below through the REAL path (the RPC handler over the review harness:
the real Trader on the journal branch production takes, splitter, executioner, risk gate
and lifecycle tracker; the real ``ProposalStore`` on a temporary database; a broker that
acknowledges every order and fills none):

1. an id that is exactly an int is judged as it always was;
2. any other id that is not None - a float, text, a bool, a numpy integer, a Decimal, a
   subclass of int - authorises no OPENING, in the words "the proposal id must be an
   integer, got <type name>". The rule is about openings, and it is judged where an
   opening is: UNDER THE ORDER LOCK, on the order - or the part of it the split made -
   that the server READS as opening there. It is not judged on the handler's own look at
   the position, which is made before the lock and can be wrong about what the order is.
   So a request the match authorises but for the spelling of its id reaches the trader
   exactly as it did before the rule (the same call, the same durable intent), every part
   of it that is an exit is placed exactly as it was, and the part read as opening is
   refused. A request the match does not authorise is answered as it always was (a
   reduction the handler reads is forwarded; anything else is refused before the trader
   is asked), in this rule's words;
3. no id: "an approved proposal ID is required", as before;
4. with the requirement off the handler does not read the id, as before.

The second half of the file is the unit's differential of exits: every exit below is sent
in the very state the change is about - proposals required, an APPROVED row that names the
request exactly, the id re-spelled - and what the broker is handed AS AN EXIT, and which
working orders are cancelled for it, is stated field for field. With ``MMR_D95_EXIT_DUMP``
set to a path every state appends its record to that file, and the two trees' files are
compared: they are the same, record for record.

That includes the states in which the handler's own look reads no reducible position and
the look under the order lock does - the broker reports the position after the handler has
looked (IB reports an execution before the position it creates), a position read fails.
The unit as first built judged the id at the handler's look: there a close named by a
re-spelled id, which the tree before the unit placed AS AN EXIT, was refused. The rule is
not about that order, and it is placed again
(``test_a_close_the_look_before_the_lock_does_not_read_as_one_goes_out_as_before``).

What is left as it was, on purpose, and is the owner's to decide: an order whose position
cannot be read under the lock is "not an exit" to the classifier and is not READ as
opening - it may be a close. The server does not refuse such an order for its id; it goes
on as it did before the unit, under a re-spelled id as under an int
(``test_an_order_whose_position_cannot_be_read_under_the_lock_is_left_as_it_was``).

"Cannot be read" is ``Trader._read_as_opening``'s: a read that fails, a size that is no
number - and a row of the instrument that states NO size, the row the cache serves before
a connection's first positions sync. The exit classifier counts that row as 0.0 and so
records the close of that holding as "not reduced by a finite position"; to an opening the
position is unknown (owner decision 72). Judged on the classifier's record alone, the rule
refused that close for the spelling of its id where the tree before the unit sent it. It
is judged on the strict read as well, and the close goes on as it did
(``test_a_close_of_a_holding_whose_row_states_no_size_is_left_as_it_was``; its records are
in the differential with every order the broker was handed, because that order goes
through the opening gates and is not stamped exit-class on either tree).
"""
import json
import os

from decimal import Decimal

import numpy as np
import pytest

from ib_async import Position

from review.test_review_order_contract import _stock
from test_direct_exits_in_the_refusing_states import _a_working_stop, _cancelled
from test_direct_gate_opening_authority import (  # noqa: F401  (servers is a fixture)
    _at_the_broker, _the_position_read_fails, servers)
from test_proposal_match_wiring import NOW, _clock, _store
from trader.data.proposal_store import ProposalStore
from trader.messaging.trader_service_api import TraderServiceApi
from trader.trading.proposal import ExecutionSpec, TradeProposal


class _Number(int):
    """An int to ``isinstance`` that is not exactly an int."""


# name -> (the id of row ``pid`` as a request can spell it, the type name the refusal states)
SPELLINGS = {
    'a float': (lambda pid: float(pid), 'float'),
    'text': (lambda pid: str(pid), 'str'),
    'padded text': (lambda pid: f' {pid} ', 'str'),
    'zero-padded text': (lambda pid: f'0{pid}', 'str'),
    'True': (lambda pid: True, 'bool'),                 # the first row of a store is row 1
    'a numpy integer': (lambda pid: np.int64(pid), 'int64'),
    'a Decimal': (lambda pid: Decimal(pid), 'Decimal'),
    'a subclass of int': (lambda pid: _Number(pid), '_Number'),
}
# The idempotency key a re-spelled request can carry: the one the match derived from the id
# as spelled (a key of its own per spelling - the defect), or the row's own canonical one.
KEYS = {
    'the key as the request spells the id': lambda pid, spelled: f'proposal:{spelled}',
    'the key of the row': lambda pid, spelled: f'proposal:{pid}',
}


def _refusal(type_name):
    return f'Opening authorization refused: the proposal id must be an integer, got {type_name}'


def _approved(server, action, quantity, order_type='MARKET', limit=None, **metadata):
    """An APPROVED row for exactly this order, and the request ``sdk.approve`` sends for it."""
    spec = ExecutionSpec(order_type=order_type, limit_price=limit) if limit else ExecutionSpec(order_type=order_type)
    proposal = TradeProposal(symbol='AUDIT', action=action, quantity=quantity, sec_type='STK',
                             execution=spec, metadata={'con_id': 100, **metadata})
    pid = _store(server, proposal)
    assert pid == 1         # so that True is a spelling of it
    request = dict(contract=_stock(), action=action, quantity=quantity, execution_spec=spec.to_dict(),
                   algo_name=str(metadata.get('strategy') or 'proposal'),
                   client_intent_id=str(metadata.get('client_intent_id') or f'proposal:{pid}'),
                   proposal_id=pid)
    return pid, request


def _respelled(request, pid, spelling, key):
    """The same request naming the same row another way - with the key that goes with it,
    unless the row has a key of its own (a strategy's)."""
    spelled = SPELLINGS[spelling][0](pid)
    respelled = dict(request, proposal_id=spelled)
    if request['client_intent_id'] == f'proposal:{pid}':
        respelled['client_intent_id'] = KEYS[key](pid, spelled)
    return respelled


def _matched_but_for_the_spelling(respelled):
    """Whether the match AUTHORISED this re-spelled request before the unit: the store finds
    the row for the spelling (it raises on a numpy integer) and the request carries the key
    the match derives from the id as spelled. Such a request reached the trader with the
    authority to open, and reaches it still - where the part read as opening is refused."""
    spelled = respelled['proposal_id']
    return not isinstance(spelled, np.integer) and respelled['client_intent_id'] == f'proposal:{spelled}'


class _StoreReads:
    """Every construction of the proposal store and every row read through it, recorded."""

    def __init__(self, monkeypatch):
        self.built, self.read = 0, []
        build, get = ProposalStore.__init__, ProposalStore.get
        recorder = self

        def recording_build(store, *args, **kwargs):
            recorder.built += 1
            return build(store, *args, **kwargs)

        def recording_get(store, proposal_id):
            recorder.read.append(proposal_id)
            return get(store, proposal_id)

        monkeypatch.setattr(ProposalStore, '__init__', recording_build)
        monkeypatch.setattr(ProposalStore, 'get', recording_get)

    @property
    def untouched(self):
        return self.built == 0 and self.read == []


def _sent(server):
    return [(order['action'], order['quantity'], order['orderType'], order['exit']) for order in _at_the_broker(server)]


def _status(server, pid):
    return ProposalStore(server.duckdb_path).get(pid).status


def _claim(server, intent):
    row = server.server_order_journal().get(intent)
    return None if row is None else (row['status'], len(row['orders']))


# --------------------------------------------------------------------------- 1. an int

@pytest.mark.asyncio
async def test_an_int_authorises_its_opening_as_it_always_did(servers, monkeypatch):
    server = servers(0.0)
    pid, request = _approved(server, 'BUY', 7.0, 'LIMIT', 10.5)
    reads = _StoreReads(monkeypatch)
    with _clock(NOW):
        result = await TraderServiceApi(server).place_expressive_order(**request)
    assert result.is_success(), result.error
    assert _sent(server) == [('BUY', 7.0, 'LMT', False)]
    assert type(request['proposal_id']) is int and reads.read == [pid]


# --------------------------------------------------------------------------- 2. anything else

@pytest.mark.asyncio
@pytest.mark.parametrize('key', sorted(KEYS))
@pytest.mark.parametrize('spelling', sorted(SPELLINGS))
async def test_an_id_that_is_not_exactly_an_int_authorises_no_opening(servers, spelling, key):
    """Flat; BUY 7 at a limit of 10.50 is APPROVED as row 1; the exact request names the row another way.

    Nothing is sent and nothing is cancelled; the caller is told why, and that nothing was
    sent; the row stays APPROVED. A request the match never authorised (the key is not the
    one the spelling derives; a numpy integer, which the store cannot read) is refused
    before the trader is asked, as it always was: no intent is claimed. One the match
    authorised but for the spelling is refused under the order lock, where the server reads
    it as the opening it is: its intent is filed REJECTED with no order, as every opening
    refused under the lock is.
    """
    server = servers(0.0)
    pid, request = _approved(server, 'BUY', 7.0, 'LIMIT', 10.5)
    respelled = _respelled(request, pid, spelling, key)
    matched = _matched_but_for_the_spelling(respelled)
    api = TraderServiceApi(server)
    with _clock(NOW):
        result = await api.place_expressive_order(**respelled)
    assert result.error == _refusal(SPELLINGS[spelling][1]), result.error
    assert not result.is_success() and result.not_submitted is True
    assert server.placed == [] and server.client.subscribe_place_order.await_count == 0
    assert server.client.ib.cancelOrder.call_count == 0
    assert _claim(server, respelled['client_intent_id']) == (('REJECTED', 0) if matched else None)
    assert _status(server, pid) == 'APPROVED'

    with _clock(NOW):
        approved = await api.place_expressive_order(**request)
    if matched and respelled['client_intent_id'] == request['client_intent_id']:
        # The spelling ('1', an int subclass, a Decimal) derives the ROW'S OWN key, and the
        # refused request filed its refusal under it: the journal answers the request that
        # follows under that key with the refusal it holds, and nothing is sent. Before the
        # unit the re-spelled request was the one that placed the order under this key.
        assert approved.error == _refusal(SPELLINGS[spelling][1]) and approved.not_submitted is True
        assert _sent(server) == []
    else:
        assert approved.is_success(), approved.error
        assert _sent(server) == [('BUY', 7.0, 'LMT', False)]


@pytest.mark.asyncio
async def test_one_approval_places_one_order_whatever_else_names_its_row(servers):
    """The measured case of BUG-123 and its adversary's: twelve spellings of row 1, after the order itself."""
    server = servers(0.0)
    pid, request = _approved(server, 'BUY', 7.0, 'LIMIT', 10.5)
    api = TraderServiceApi(server)
    with _clock(NOW):
        assert (await api.place_expressive_order(**request)).is_success()
        for spelled in (1.0, ' 1 ', True, '01', '001', '1.00', '+1', '1e0', '1.4', np.int64(1), Decimal(1), '1'):
            key = f'proposal:{spelled}'
            result = await api.place_expressive_order(**dict(request, proposal_id=spelled, client_intent_id=key))
            assert not result.is_success(), spelled
            if key == request['client_intent_id'] and not isinstance(spelled, np.integer):
                # The row's own key, already spent by the order above: the journal's answer
                # for a request sent twice, as before the unit.
                assert str(result.error).startswith(f'UNKNOWN: intent {key} already claimed'), (spelled, result.error)
            else:
                assert result.error == _refusal(type(spelled).__name__), (spelled, result.error)
    assert _sent(server) == [('BUY', 7.0, 'LMT', False)]


@pytest.mark.asyncio
@pytest.mark.parametrize('key', sorted(KEYS))
@pytest.mark.parametrize('spelling', sorted(SPELLINGS))
async def test_a_reduction_is_placed_whatever_names_the_proposal(servers, spelling, key):
    """Long 100; SELL 60 is APPROVED as row 1 and sent with the id re-spelled: it is a close, and is placed."""
    server = servers(100.0)
    pid, request = _approved(server, 'SELL', 60.0)
    with _clock(NOW):
        result = await TraderServiceApi(server).place_expressive_order(**_respelled(request, pid, spelling, key))
    assert result.is_success(), result.error
    assert _sent(server) == [('SELL', 60.0, 'MKT', True)]


@pytest.mark.asyncio
@pytest.mark.parametrize('key', sorted(KEYS))
@pytest.mark.parametrize('spelling', sorted(SPELLINGS))
async def test_a_crossing_order_keeps_its_reduction_and_loses_its_opening_half(servers, spelling, key):
    """Long 100; SELL 250 is APPROVED as row 1 and sent with the id re-spelled.

    The 100 that close the long go out; the 150 that would open a short are an opening, and
    an opening needs an int. Where the match authorised the request but for the spelling,
    the half is refused under the lock and the reply says why in the rule's words.
    """
    server = servers(100.0)
    pid, request = _approved(server, 'SELL', 250.0)
    respelled = _respelled(request, pid, spelling, key)
    with _clock(NOW):
        result = await TraderServiceApi(server).place_expressive_order(**respelled)
    assert _sent(server) == [('SELL', 100.0, 'MKT', True)]
    assert not result.is_success() and str(result.error).startswith('PARTIAL'), result.error
    if _matched_but_for_the_spelling(respelled):
        assert str(result.error).endswith(
            'the opening remainder of 150 was refused: ' + _refusal(SPELLINGS[spelling][1])), result.error
        assert result.obj['opening']['status'] == 'REJECTED'
        assert _claim(server, respelled['client_intent_id']) == ('PARTIAL', 1)


@pytest.mark.asyncio
async def test_the_crossing_order_named_by_its_int_is_placed_whole(servers):
    """The control for the test above: the same row, the same request, the id an int."""
    server = servers(100.0)
    _pid, request = _approved(server, 'SELL', 250.0)
    with _clock(NOW):
        result = await TraderServiceApi(server).place_expressive_order(**request)
    assert result.is_success(), result.error
    assert _sent(server) == [('SELL', 100.0, 'MKT', True), ('SELL', 150.0, 'MKT', False)]


@pytest.mark.asyncio
@pytest.mark.parametrize('spelling', sorted(SPELLINGS))
async def test_the_excess_of_an_approved_close_is_an_opening_and_needs_an_int(servers, spelling):
    """Long 60 where the approved close is SELL 100 (the position shrank after the approval).

    The owner's decision 16b places the approved quantity whole: "the excess opens under the
    approved proposal's authority". The 60 that reduce need no proposal and go out; the 40
    are an opening, and a proposal named by anything but an int lends no authority to one.
    ``MMR.approve`` always sends an int (the control below).
    """
    server = servers(60.0)
    pid, request = _approved(server, 'SELL', 100.0)
    with _clock(NOW):
        result = await TraderServiceApi(server).place_expressive_order(
            **_respelled(request, pid, spelling, 'the key as the request spells the id'))
    assert _sent(server) == [('SELL', 60.0, 'MKT', True)]
    assert not result.is_success() and str(result.error).startswith('PARTIAL'), result.error


@pytest.mark.asyncio
async def test_an_approved_close_named_by_its_int_is_placed_whole_after_the_position_shrank(servers):
    server = servers(60.0)
    _pid, request = _approved(server, 'SELL', 100.0)
    with _clock(NOW):
        result = await TraderServiceApi(server).place_expressive_order(**request)
    assert result.is_success(), result.error
    assert _sent(server) == [('SELL', 60.0, 'MKT', True), ('SELL', 40.0, 'MKT', False)]


@pytest.mark.asyncio
@pytest.mark.parametrize('key', sorted(KEYS))
@pytest.mark.parametrize('spelling', sorted(SPELLINGS))
async def test_the_refusal_is_logged_with_its_reason_beside_a_reduction(servers, caplog, spelling, key):
    """The handler's log line says why no part of the request may open, whichever way it is answered."""
    server = servers(100.0)
    pid, request = _approved(server, 'SELL', 250.0)
    with _clock(NOW), caplog.at_level('WARNING'):
        await TraderServiceApi(server).place_expressive_order(**_respelled(request, pid, spelling, key))
    assert ('proposal authorization refused opening remainder: the proposal id must be an integer, got '
            + SPELLINGS[spelling][1]) in caplog.text


@pytest.mark.asyncio
@pytest.mark.parametrize('spelling', sorted(set(SPELLINGS) - {'a numpy integer'}))
async def test_the_opening_is_refused_under_the_lock_on_the_read_made_there(servers, spelling):
    """Long 100 at the look before the lock, FLAT under it; SELL 100 is APPROVED as row 1 and
    sent as approved with the id re-spelled.

    The look before the lock reads a close. The read the placement is made from reads an
    opening - a short of 100 - and that is what the rule is about: nothing is sent. (Before
    the unit it was sent, as an opening, on the authority the spelling was given.)
    """
    server = servers(100.0, 0.0)
    pid, request = _approved(server, 'SELL', 100.0)
    respelled = _respelled(request, pid, spelling, 'the key as the request spells the id')
    with _clock(NOW):
        result = await TraderServiceApi(server).place_expressive_order(**respelled)
    assert result.error == _refusal(SPELLINGS[spelling][1]), result.error
    assert not result.is_success() and result.not_submitted is True
    assert server.placed == [] and server.client.ib.cancelOrder.call_count == 0
    assert _claim(server, respelled['client_intent_id']) == ('REJECTED', 0)


@pytest.mark.asyncio
async def test_what_one_request_was_refused_for_is_not_held_against_the_next(servers):
    """The refusal is one placement's. A re-spelled request is refused its opening; the row's
    own request, sent next through the same handler, opens."""
    server = servers(0.0)
    pid, request = _approved(server, 'BUY', 7.0, 'LIMIT', 10.5)
    api = TraderServiceApi(server)
    with _clock(NOW):
        refused = await api.place_expressive_order(**dict(request, proposal_id=1.0, client_intent_id='proposal:1.0'))
        placed = await api.place_expressive_order(**request)
    assert refused.error == _refusal('float') and placed.is_success(), (refused.error, placed.error)
    assert _sent(server) == [('BUY', 7.0, 'LMT', False)]


@pytest.mark.asyncio
@pytest.mark.parametrize('spelled', ['a float', 'text', 'True', 'the int'])
async def test_an_order_whose_position_cannot_be_read_under_the_lock_is_left_as_it_was(servers, spelled):
    """Long 100, and the first three position reads raise: the look before the lock, the split
    under it and the classifier's. SELL 100 is APPROVED as row 1 and sent as approved.

    The classifier fails closed - "not an exit" - but the server has not READ this order as
    opening, and it is a close. The rule refuses what is read as opening and nothing else,
    so the order goes on exactly as it did before the unit, under a re-spelled id as under
    its int: through the opening gates, which read the position again, and to the broker.
    Whether a re-spelled id should be refused HERE is not decided by decision 69 (it would
    withhold a close on a position the server could not read) and is the owner's.
    """
    server = servers(100.0)
    _the_position_read_fails(server, 3)
    pid, request = _approved(server, 'SELL', 100.0)
    named = IDS[spelled](pid)
    with _clock(NOW):
        result = await TraderServiceApi(server).place_expressive_order(
            **dict(request, proposal_id=named, client_intent_id=f'proposal:{named}'))
    assert result.is_success(), result.error
    assert [(action, quantity, kind) for action, quantity, kind, _exit in _sent(server)] == [('SELL', 100.0, 'MKT')]
    assert server.client.ib.cancelOrder.call_count == 0



def _a_row_with_no_size_until_the_gates(server, before_the_lock):
    """The holding is long 100 and its row states NO size - the row the cache serves before
    a connection's first positions sync - until the placement's first wait after it has
    classified the order (the margin preview of an opening). The sync arrives during that
    wait: from then on the row states 100. ``before_the_lock`` is what the one read made
    before the order lock sees: the size, or the row without one.

    Told by the wait and not by a count of reads: the split and the classifier read in one
    synchronous stretch under the lock and see the same row, however many reads are made
    there, and the gates read after the wait."""
    synced, reads, preview = [False], [], server.margin_checks

    def positions():
        reads.append(None)
        sized = synced[0] or (before_the_lock == 'its size' and len(reads) == 1)
        return [Position(server.ib_account, _stock(), 100.0 if sized else None, 10)]

    async def previewed(contract, order):
        synced[0] = True
        return await preview(contract, order)

    server.get_positions, server.margin_checks = positions, previewed
    return synced


def _record_everything(state, server, result):
    """As ``_record``, with every order the broker was handed - not only those stamped
    exit-class: the order of these states goes through the opening gates on both trees."""
    path = os.environ.get('MMR_D95_EXIT_DUMP')
    if path:
        with open(path, 'a') as dump:
            dump.write(json.dumps({'state': state, 'at_the_broker': _sent(server),
                                   'placed': bool(result.is_success()),
                                   'cancelled': _cancelled(server),
                                   'cancel_requests': server.client.ib.cancelOrder.call_count},
                                  sort_keys=True, default=str) + '\n')


@pytest.mark.asyncio
@pytest.mark.parametrize('stop', [False, True], ids=['no working stop', 'beside its owner\'s working stop'])
@pytest.mark.parametrize('before_the_lock', ['its size', 'no size'])
@pytest.mark.parametrize('spelled', ['a float', 'text', 'True', 'the int'])
async def test_a_close_of_a_holding_whose_row_states_no_size_is_left_as_it_was(
        servers, spelled, before_the_lock, stop):
    """Long 100. The instrument's row states NO size at the split's and the classifier's read
    under the lock, and states 100 at the gates' read after the waits. SELL 100 is APPROVED
    as row 1 and sent as approved.

    The exit classifier counts a row with no size as 0.0 - no order becomes an exit by it -
    and so records the order as "not reduced by a finite position". That is not a read: to
    an opening such a position is unknown (owner decision 72: "what a position read that
    FAILS already gives"), and the order is the close of that holding. The rule refuses what
    the server has READ as opening - on a read in which every row of the instrument states
    its size (``Trader._read_as_opening``) - and nothing else, so this order goes on exactly
    as it did before the unit, under a re-spelled id as under its int: through the gates,
    which read the position again, and to the broker. Judged on the classifier's record
    alone, the close was refused for the spelling of its id (and under '1', the row's own
    key, the refusal was filed where the int request that followed was answered with it).
    A working stop of the same owner is not touched, on either tree.
    """
    server = servers(100.0)
    if stop:
        await _a_working_stop(server, 100.0, 'proposal')
    pid, request = _approved(server, 'SELL', 100.0)
    synced = _a_row_with_no_size_until_the_gates(server, before_the_lock)
    named = IDS[spelled](pid)
    with _clock(NOW):
        result = await TraderServiceApi(server).place_expressive_order(
            **dict(request, proposal_id=named, client_intent_id=f'proposal:{named}'))
    _record_everything(f'a row with no size under the lock, {before_the_lock} before it'
                       f'{", beside a working stop" if stop else ""} / {spelled}', server, result)

    assert synced == [True]                     # the order did reach the gates' wait
    assert result.is_success(), result.error
    sent = [(action, quantity, kind) for action, quantity, kind, _exit in _sent(server)]
    assert sent == ([('SELL', 100.0, 'STP')] if stop else []) + [('SELL', 100.0, 'MKT')]
    assert server.client.ib.cancelOrder.call_count == 0 and _cancelled(server) == []
    assert _claim(server, f'proposal:{named}') == ('SUBMITTED', 1)


@pytest.mark.asyncio
@pytest.mark.parametrize('spelled', ['a float', 'text', 'True', 'the int', 'no id'])
async def test_a_row_that_never_states_its_size_is_refused_by_the_gates_whatever_the_id(servers, spelled):
    """The control: the row states no size at EVERY read. The order is sent on neither tree -
    under its int and under a re-spelled id the gates refuse it (they cannot value the
    position), and without an id it has no authority - and never in this rule's words: the
    rule had nothing to say about an order the server has not read as opening."""
    server = servers(100.0)
    pid, request = _approved(server, 'SELL', 100.0)
    server.get_positions = lambda: [Position(server.ib_account, _stock(), None, 10)]
    named = IDS[spelled](pid)
    request = dict(request, proposal_id=named)
    if named is not None:
        request['client_intent_id'] = f'proposal:{named}'
    with _clock(NOW):
        result = await TraderServiceApi(server).place_expressive_order(**request)
    _record_everything(f'a row with no size at every read / {spelled}', server, result)

    assert not result.is_success()
    assert 'the proposal id must be an integer' not in str(result.error), result.error
    assert server.placed == [] and server.client.ib.cancelOrder.call_count == 0


# --------------------------------------------------------------------------- 3. no id

@pytest.mark.asyncio
async def test_no_id_is_answered_as_before(servers, monkeypatch):
    server = servers(0.0)
    _pid, request = _approved(server, 'BUY', 7.0, 'LIMIT', 10.5)
    reads = _StoreReads(monkeypatch)
    result = await TraderServiceApi(server).place_expressive_order(**dict(request, proposal_id=None))
    assert result.error == 'Opening authorization refused: an approved proposal ID is required'
    assert server.placed == [] and reads.untouched


# --------------------------------------------------------------------------- 4. the requirement off

@pytest.mark.asyncio
@pytest.mark.parametrize('spelling', sorted(SPELLINGS))
async def test_where_no_approval_is_required_the_id_is_not_read(servers, monkeypatch, spelling):
    """The rule is the approval requirement's. Without it the handler never looked at the id."""
    server = servers(0.0, required=False)
    pid, request = _approved(server, 'BUY', 7.0, 'LIMIT', 10.5)
    reads = _StoreReads(monkeypatch)
    result = await TraderServiceApi(server).place_expressive_order(
        **_respelled(request, pid, spelling, 'the key as the request spells the id'))
    assert result.is_success(), result.error
    assert _sent(server) == [('BUY', 7.0, 'LMT', False)]
    assert reads.untouched


# --------------------------------------------------------------------------- exits, on both trees
#
# Every exit is sent where proposals are required, with an APPROVED row that names the request
# exactly (or, for the last, no row at all) and the id spelled each way - an int and None among
# them, as the controls. What is compared is the EXIT: the orders the audit trail stamps
# exit-class, field for field, and the working orders cancelled for them. An opening part, where
# a request has one, is the first half's business and is left out of the record on purpose: it
# is what the unit refuses. Nothing below names anything the unit added: the tests run on the
# tree before the unit, where they state the same (but for the words a numpy integer is
# refused in), and the two trees' records are the same byte for byte.


def _no_row(server, action, quantity, order_type='MARKET', limit=None, **metadata):
    """The request names a row that is not there."""
    spec = ExecutionSpec(order_type=order_type)
    return 1, dict(contract=_stock(), action=action, quantity=quantity, execution_spec=spec.to_dict(),
                   algo_name='proposal', client_intent_id='proposal:1', proposal_id=1)


_STRATEGY = dict(strategy='orb_audit', client_intent_id='orb_audit:close:1')

# name -> (position, a working stop over that many shares and its owner or None, the row,
#          action, quantity, order type, limit, the row's metadata,
#          the exits the broker must be handed, the working orders cancelled for them)
EXITS = {
    'a plain close': (100.0, None, _approved, 'SELL', 100.0, 'MARKET', None, {},
                      [('SELL', 100.0, 'MKT')], []),
    'a partial close': (100.0, None, _approved, 'SELL', 40.0, 'MARKET', None, {},
                        [('SELL', 40.0, 'MKT')], []),
    'a cover': (-50.0, None, _approved, 'BUY', 50.0, 'MARKET', None, {},
                [('BUY', 50.0, 'MKT')], []),
    'a limit exit': (100.0, None, _approved, 'SELL', 100.0, 'LIMIT', 12.0, {},
                     [('SELL', 100.0, 'LMT')], []),
    'a close beside its owner\'s working stop': (
        100.0, (100.0, 'proposal'), _approved, 'SELL', 100.0, 'MARKET', None, {},
        [('SELL', 100.0, 'STP'), ('SELL', 100.0, 'MKT')], [('STP', 100.0)]),
    'a partial close beside its owner\'s working stop': (
        100.0, (100.0, 'proposal'), _approved, 'SELL', 40.0, 'MARKET', None, {},
        [('SELL', 100.0, 'STP'), ('SELL', 40.0, 'MKT')], [('STP', 100.0)]),
    'the reduction half of a position-crossing order': (
        100.0, None, _approved, 'SELL', 250.0, 'MARKET', None, {},
        [('SELL', 100.0, 'MKT')], []),
    'the reducing part of an approved close whose position has shrunk': (
        60.0, None, _approved, 'SELL', 100.0, 'MARKET', None, {},
        [('SELL', 60.0, 'MKT')], []),
    'a strategy\'s close': (100.0, None, _approved, 'SELL', 100.0, 'MARKET', None, _STRATEGY,
                            [('SELL', 100.0, 'MKT')], []),
    'a strategy\'s close beside its own working stop': (
        100.0, (100.0, 'orb_audit'), _approved, 'SELL', 100.0, 'MARKET', None, _STRATEGY,
        [('SELL', 100.0, 'STP'), ('SELL', 100.0, 'MKT')], [('STP', 100.0)]),
    'a close that names a row that is not there': (
        100.0, None, _no_row, 'SELL', 100.0, 'MARKET', None, {},
        [('SELL', 100.0, 'MKT')], []),
}
IDS = dict({name: spell for name, (spell, _type_name) in SPELLINGS.items()},
           **{'the int': lambda pid: pid, 'no id': lambda pid: None})


def _exits_at_the_broker(server):
    """The orders stamped exit-class, and the protective orders (a stop is one by construction)."""
    return [order for order in _at_the_broker(server) if order['exit'] is True or order['orderType'] == 'STP']


def _record(state, server):
    path = os.environ.get('MMR_D95_EXIT_DUMP')
    if path:
        with open(path, 'a') as dump:
            dump.write(json.dumps({'state': state, 'exits_at_the_broker': _exits_at_the_broker(server),
                                   'cancelled': _cancelled(server),
                                   'cancel_requests': server.client.ib.cancelOrder.call_count},
                                  sort_keys=True, default=str) + '\n')


@pytest.mark.asyncio
@pytest.mark.parametrize('spelled', sorted(IDS))
@pytest.mark.parametrize('state', sorted(EXITS))
async def test_an_exit_goes_out_however_the_request_names_its_proposal(servers, state, spelled):
    held, stop, row, action, quantity, order_type, limit, metadata, expected, cancelled = EXITS[state]
    server = servers(held)
    if stop:
        await _a_working_stop(server, *stop)
    pid, request = row(server, action, quantity, order_type, limit, **metadata)
    named = IDS[spelled](pid)
    request = dict(request, proposal_id=named)
    if named is not None and request['client_intent_id'] == f'proposal:{pid}':
        request['client_intent_id'] = f'proposal:{named}'
    with _clock(NOW):
        await TraderServiceApi(server).place_expressive_order(**request)
    _record(f'{state} / {spelled}', server)

    exits = _exits_at_the_broker(server)
    assert [(order['action'], order['quantity'], order['orderType']) for order in exits] == expected, exits
    assert all(order['exit'] is True for order in exits if order['orderType'] != 'STP'), exits
    assert _cancelled(server) == cancelled
    assert server.client.ib.cancelOrder.call_count == len(cancelled)


# --------------------------------------------------------------------------- where the two looks disagree
#
# The states in which a look made before the order lock reads no reducible position and the
# look under the lock does. A request without authority to open - no id, a row that is not
# APPROVED or does not match - was and is refused there before the trader is asked: that is
# older than the unit and no part of it. An approved close named by a re-spelled id reached
# the trader before the unit, and the look under the lock placed it as the exit it is. The
# unit as first built refused it at the handler's look, for the spelling; judged under the
# lock, the rule has nothing to say about an order that is read there as an exit, and it goes
# out as it did. Stated per spelling, with the controls: the int (placed), no id (refused), a
# numpy integer (the store cannot read it, so the match never authorised it: refused).


def _reported_after_the_look_before_the_lock(servers):
    """Flat at the first position read - made before the order lock - and long 100 at every
    later one: IB reports an execution before the position it creates."""
    return servers(0.0, 100.0)


def _unreadable_at_the_look_before_the_lock(servers):
    """Long 100, and the first position read - made before the order lock - raises."""
    server = servers(100.0)
    _the_position_read_fails(server, 1)
    return server


def _unreadable_twice(servers):
    """Long 100, and the first two position reads raise: the look before the lock, and the
    split under it. The classifier's read, the third, answers."""
    server = servers(100.0)
    _the_position_read_fails(server, 2)
    return server


NOT_READ_AS_AN_EXIT = {
    'the position is reported after the look before the lock': _reported_after_the_look_before_the_lock,
    'the position read fails at the look before the lock': _unreadable_at_the_look_before_the_lock,
    'the position read fails at the look before the lock and at the split': _unreadable_twice,
}


@pytest.mark.asyncio
@pytest.mark.parametrize('spelled', sorted(IDS))
@pytest.mark.parametrize('state', sorted(NOT_READ_AS_AN_EXIT))
async def test_a_close_the_look_before_the_lock_does_not_read_as_one_goes_out_as_before(servers, state, spelled):
    """SELL 100 MARKET is APPROVED as row 1 and sent as approved, the id spelled each way.

    Under its int, and under every spelling the match authorised before the unit, it is
    placed, stamped exit-class, and nothing is cancelled for it - on the tree before the
    unit and on this one. Under no id, and under a numpy integer, it is refused before the
    trader is asked, as it was.
    """
    server = NOT_READ_AS_AN_EXIT[state](servers)
    pid, approved = _approved(server, 'SELL', 100.0)
    named = IDS[spelled](pid)
    request = dict(approved, proposal_id=named)
    if named is not None:
        request['client_intent_id'] = f'proposal:{named}'
    api = TraderServiceApi(server)
    with _clock(NOW):
        result = await api.place_expressive_order(**request)
    _record(f'{state} / {spelled}', server)

    if named is None or isinstance(named, np.integer):
        assert str(result.error).startswith('Opening authorization refused: '), result.error
        assert not result.is_success() and result.not_submitted is True
        assert server.placed == [] and server.client.subscribe_place_order.await_count == 0
        assert server.client.ib.cancelOrder.call_count == 0 and _cancelled(server) == []
        assert _claim(server, request['client_intent_id']) is None
        return

    assert result.is_success(), result.error
    assert _sent(server) == [('SELL', 100.0, 'MKT', True)]
    assert server.client.ib.cancelOrder.call_count == 0 and _cancelled(server) == []
    assert _claim(server, request['client_intent_id']) == ('SUBMITTED', 1)


@pytest.mark.asyncio
@pytest.mark.parametrize('state', sorted(NOT_READ_AS_AN_EXIT))
async def test_in_those_states_a_close_without_authority_was_never_sent_whatever_its_id(servers, state):
    """The control: the same close under its INT, its row no longer APPROVED.

    Refused before the trader is asked, on the tree before the unit as on this one: that the
    handler withholds a close it does not read as one from a request without authority is
    older than the unit, and the unit leaves it as it found it.
    """
    server = NOT_READ_AS_AN_EXIT[state](servers)
    pid, approved = _approved(server, 'SELL', 100.0)
    assert ProposalStore(server.duckdb_path).try_transition(pid, 'APPROVED', 'REJECTED')
    with _clock(NOW):
        result = await TraderServiceApi(server).place_expressive_order(**approved)
    _record(f'{state} / the int, its row REJECTED', server)

    assert result.error == ('Opening authorization refused: proposal is not APPROVED or does not match '
                            'the exact submitted contract, quantity and execution'), result.error
    assert not result.is_success() and result.not_submitted is True
    assert server.placed == [] and server.client.ib.cancelOrder.call_count == 0
    assert _claim(server, approved['client_intent_id']) is None
