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
   subclass of int - carries no authority to open; the proposal is not read for it; the
   words are "the proposal id must be an integer, got <type name>"; a request that reduces
   the position is still forwarded - the reduction placed, an opening part refused;
3. no id: "an approved proposal ID is required", as before;
4. with the requirement off the handler does not read the id, as before.

The second half of the file is the unit's differential of exits: every exit below is sent
in the very state the change is about - proposals required, an APPROVED row that names the
request exactly, the id re-spelled - and what the broker is handed AS AN EXIT, and which
working orders are cancelled for it, is stated field for field. That half names nothing the
unit added, so the same tests run on the tree before the unit, where they state the same;
with ``MMR_D95_EXIT_DUMP`` set to a path every state appends its record to that file, and
the two trees' files are compared byte for byte. The one thing the change takes away is in
the first half and is an OPENING: the part of a request that lies beyond the position.
"""
import json
import os

from decimal import Decimal

import numpy as np
import pytest

from review.test_review_order_contract import _stock
from test_direct_exits_in_the_refusing_states import _a_working_stop, _cancelled
from test_direct_gate_opening_authority import _at_the_broker, servers  # noqa: F401  (a fixture)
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
async def test_an_id_that_is_not_exactly_an_int_authorises_no_opening(servers, monkeypatch, spelling, key):
    """Flat; BUY 7 at a limit of 10.50 is APPROVED as row 1; the exact request names the row another way.

    Nothing is sent, the caller is told why and that nothing was sent, the row is not read,
    no intent is claimed - so the approval is still good for its own order, once.
    """
    server = servers(0.0)
    pid, request = _approved(server, 'BUY', 7.0, 'LIMIT', 10.5)
    respelled = _respelled(request, pid, spelling, key)
    reads = _StoreReads(monkeypatch)
    api = TraderServiceApi(server)
    with _clock(NOW):
        result = await api.place_expressive_order(**respelled)
    assert result.error == _refusal(SPELLINGS[spelling][1]), result.error
    assert not result.is_success() and result.not_submitted is True
    assert server.placed == [] and server.client.subscribe_place_order.await_count == 0
    assert reads.untouched, (reads.built, reads.read)
    assert server.server_order_journal().get(respelled['client_intent_id']) is None
    assert _status(server, pid) == 'APPROVED'

    with _clock(NOW):
        approved = await api.place_expressive_order(**request)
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
            result = await api.place_expressive_order(
                **dict(request, proposal_id=spelled, client_intent_id=f'proposal:{spelled}'))
            assert result.error == _refusal(type(spelled).__name__), (spelled, result.error)
    assert _sent(server) == [('BUY', 7.0, 'LMT', False)]


@pytest.mark.asyncio
@pytest.mark.parametrize('key', sorted(KEYS))
@pytest.mark.parametrize('spelling', sorted(SPELLINGS))
async def test_a_reduction_is_forwarded_whatever_names_the_proposal(servers, monkeypatch, spelling, key):
    """Long 100; SELL 60 is APPROVED as row 1 and sent with the id re-spelled: it is a close, and is placed."""
    server = servers(100.0)
    pid, request = _approved(server, 'SELL', 60.0)
    reads = _StoreReads(monkeypatch)
    with _clock(NOW):
        result = await TraderServiceApi(server).place_expressive_order(**_respelled(request, pid, spelling, key))
    assert result.is_success(), result.error
    assert _sent(server) == [('SELL', 60.0, 'MKT', True)]
    assert reads.untouched, (reads.built, reads.read)


@pytest.mark.asyncio
@pytest.mark.parametrize('key', sorted(KEYS))
@pytest.mark.parametrize('spelling', sorted(SPELLINGS))
async def test_a_crossing_order_keeps_its_reduction_and_loses_its_opening_half(servers, monkeypatch, spelling, key):
    """Long 100; SELL 250 is APPROVED as row 1 and sent with the id re-spelled.

    The 100 that close the long go out; the 150 that would open a short are an opening, and
    an opening needs an int.
    """
    server = servers(100.0)
    pid, request = _approved(server, 'SELL', 250.0)
    reads = _StoreReads(monkeypatch)
    with _clock(NOW):
        result = await TraderServiceApi(server).place_expressive_order(**_respelled(request, pid, spelling, key))
    assert _sent(server) == [('SELL', 100.0, 'MKT', True)]
    assert not result.is_success() and str(result.error).startswith('PARTIAL'), result.error
    assert reads.untouched, (reads.built, reads.read)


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
@pytest.mark.parametrize('spelling', sorted(SPELLINGS))
async def test_the_refusal_is_logged_with_its_reason_beside_a_reduction(servers, caplog, spelling):
    """Beside a reduction the reply is the placement's; only the log says why the rest was refused."""
    server = servers(100.0)
    pid, request = _approved(server, 'SELL', 250.0)
    with _clock(NOW), caplog.at_level('WARNING'):
        await TraderServiceApi(server).place_expressive_order(
            **_respelled(request, pid, spelling, 'the key of the row'))
    assert ('proposal authorization refused opening remainder: the proposal id must be an integer, got '
            + SPELLINGS[spelling][1]) in caplog.text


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
# is what the unit refuses.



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
