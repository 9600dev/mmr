"""An exit and the proposal store (G94, BUG-93).

With ``require_proposal_approval`` on, the RPC handler for the approve path
(``TraderServiceApi.place_expressive_order``) reads the proposal an order names
BEFORE it asks whether the order opens anything: it builds a ``ProposalStore``
on the event loop (a DDL transaction) and reads the row in a worker thread.
A pure reduction pays for both - the auto-executor sends a proposal id with
every close - although the answer can only matter to an opening order. With
the trading database held by another process each of the two calls can take
the store's whole retry budget; measured with a 0.4 s constructor and a 0.8 s
read, the exit reached the broker after 1.25 s and the loop stood still for
0.45 s of it.

What is true today and must stay true (plain tests): an unreadable, missing,
unapproved or mismatched proposal never REFUSES an exit, and never authorises
an open; an order through zero sends its reduction and not its opening half;
with the setting off the store is not touched; with nobody holding the file
nothing sleeps on the loop. Since 2026-12-15 (fix unit D44, the first half of
BUG-93) the store is BUILT in a worker thread, like the read of the row, so the
event loop no longer stands still for it - a strict xfail until then. What
still fails (strict xfail, the other half of BUG-93): the exit reaches the
broker without waiting for the store.
"""
import asyncio

import duckdb
import pytest

from order_lock_harness import (LONG, SHORT, UNHELD, SleepRecorder, book_trader, close_trader, heartbeat,
                                named, run_on_virtual_clock)
from trader.data.proposal_store import ProposalStore
from trader.messaging.trader_service_api import TraderServiceApi
from trader.trading.proposal import TradeProposal

BOOK = {LONG: 100, SHORT: -40, UNHELD: 0}

CONSTRUCTOR_S = 0.4          # on the event loop
READ_S = 0.8                 # in a worker thread

EXITS = [
    pytest.param(LONG, 'SELL', 60, id='sell 60 of 100 long'),
    pytest.param(SHORT, 'BUY', 40, id='cover all 40 short'),
]


def _trader(tmp_path):
    trader = book_trader(BOOK, journal_dir=tmp_path)
    trader.require_proposal_approval = True
    return trader


def _proposal(trader, contract, action, quantity, *, approved=True):
    store = ProposalStore(trader.duckdb_path)
    proposal = TradeProposal(contract.symbol, action, quantity=quantity, metadata={'con_id': contract.conId})
    proposal_id = store.add(proposal)
    if approved:
        assert store.try_transition(proposal_id, 'PENDING', 'APPROVED')
    return proposal_id, proposal.execution.to_dict()


def _send(trader, contract, action, quantity, proposal_id, spec=None):
    """The request ``sdk.approve`` and the auto-executor make."""
    return TraderServiceApi(trader).place_expressive_order(
        contract, action, quantity, spec or {'order_type': 'MARKET'}, algo_name='proposal',
        client_intent_id=f'proposal:{proposal_id}', proposal_id=proposal_id)


def _sent(trader):
    return [(action, quantity, conid) for action, quantity, conid, _when in trader.sent]


def _store_is_slow(monkeypatch, loop):
    """The trading database is held by another process: both calls wait for it."""
    construct, read = ProposalStore.__init__, ProposalStore.get
    touched = []

    def slow_construct(self, path):
        touched.append(('constructed', loop.on_loop_thread()))
        loop.takes(CONSTRUCTOR_S)
        construct(self, path)

    def slow_read(self, proposal_id):
        touched.append(('read', loop.on_loop_thread()))
        loop.takes(READ_S)
        return read(self, proposal_id)

    monkeypatch.setattr(ProposalStore, '__init__', slow_construct)
    monkeypatch.setattr(ProposalStore, 'get', slow_read)
    return touched


# What can be wrong with the proposal an order names. Each takes the trader and
# the proposal id that WOULD authorise the order, and returns the id to send.
def _unreadable_file(trader, monkeypatch, proposal_id):
    def held(self, path):
        raise duckdb.IOException('IO Error: Could not set lock on file "mmr.duckdb": Conflicting lock is held')
    monkeypatch.setattr(ProposalStore, '__init__', held)
    return proposal_id


def _unreadable_row(trader, monkeypatch, proposal_id):
    def held(self, proposal_id):
        raise duckdb.IOException('IO Error: Could not set lock on file "mmr.duckdb": Conflicting lock is held')
    monkeypatch.setattr(ProposalStore, 'get', held)
    return proposal_id


def _no_such_proposal(trader, monkeypatch, proposal_id):
    return proposal_id + 1000


def _no_proposal_named(trader, monkeypatch, proposal_id):
    return None


UNVERIFIABLE = [
    pytest.param(_unreadable_file, id='the store cannot be opened'),
    pytest.param(_unreadable_row, id='the row cannot be read'),
    pytest.param(_no_such_proposal, id='no such proposal'),
    pytest.param(_no_proposal_named, id='no proposal named'),
]


# --------------------------------------------------------------------------- holds today

@pytest.mark.parametrize('contract, action, quantity', EXITS)
@pytest.mark.parametrize('wrong', UNVERIFIABLE)
def test_an_exit_is_placed_whatever_is_wrong_with_the_proposal_it_names(
        tmp_path, monkeypatch, wrong, contract, action, quantity):
    async def main(loop):
        trader = _trader(tmp_path)
        try:
            proposal_id, _spec = _proposal(trader, contract, action, quantity)
            sent_id = wrong(trader, monkeypatch, proposal_id)
            if sent_id is None:
                result = await TraderServiceApi(trader).place_expressive_order(
                    contract, action, quantity, {'order_type': 'MARKET'})
            else:
                result = await _send(trader, contract, action, quantity, sent_id)
            assert result.is_success(), result.error
            assert _sent(trader) == [(action, float(quantity), contract.conId)]
        finally:
            close_trader(trader)

    run_on_virtual_clock(main)


@pytest.mark.parametrize('contract, action, quantity', EXITS)
def test_an_exit_is_placed_when_its_proposal_is_not_approved_or_is_for_another_order(
        tmp_path, contract, action, quantity):
    async def main(loop):
        trader = _trader(tmp_path)
        try:
            pending, _spec = _proposal(trader, contract, action, quantity, approved=False)
            other, _spec = _proposal(trader, UNHELD, 'BUY', 40)
            half = quantity // 2
            for proposal_id in (pending, other):
                result = await _send(trader, contract, action, half, proposal_id)
                assert result.is_success(), result.error
            assert _sent(trader) == [(action, float(half), contract.conId)] * 2
        finally:
            close_trader(trader)

    run_on_virtual_clock(main)


@pytest.mark.parametrize('wrong', UNVERIFIABLE)
def test_an_open_is_refused_whatever_is_wrong_with_the_proposal_it_names(tmp_path, monkeypatch, wrong):
    """The other half of the same branch: what cannot be verified authorises nothing."""
    async def main(loop):
        trader = _trader(tmp_path)
        try:
            proposal_id, spec = _proposal(trader, UNHELD, 'BUY', 40)
            sent_id = wrong(trader, monkeypatch, proposal_id)
            if sent_id is None:
                result = await TraderServiceApi(trader).place_expressive_order(UNHELD, 'BUY', 40, spec)
            else:
                result = await _send(trader, UNHELD, 'BUY', 40, sent_id, spec)
            assert not result.is_success()
            assert 'Opening authorization refused' in str(result.error)
            assert trader.sent == []
        finally:
            close_trader(trader)

    run_on_virtual_clock(main)


@pytest.mark.parametrize('wrong', ['still pending', 'approved for another instrument'])
def test_an_open_is_refused_when_its_proposal_is_not_approved_or_is_for_another_instrument(tmp_path, wrong):
    """The proposal can be read and does not authorise THIS order: it is still
    pending, or it is approved - same side, size and execution - for another
    instrument. (Every other way a proposal can fail to match is the match's
    own test, with the register's G25.)"""
    async def main(loop):
        trader = _trader(tmp_path)
        try:
            if wrong == 'still pending':
                proposal_id, spec = _proposal(trader, UNHELD, 'BUY', 40, approved=False)
            else:
                proposal_id, spec = _proposal(trader, LONG, 'BUY', 40)
            result = await _send(trader, UNHELD, 'BUY', 40, proposal_id, spec)
            assert trader.sent == [], f'a proposal that is {wrong} authorised an open'
            assert not result.is_success()
            assert 'Opening authorization refused' in str(result.error)
        finally:
            close_trader(trader)

    run_on_virtual_clock(main)


def test_the_same_open_is_placed_when_its_proposal_can_be_read_and_matches(tmp_path):
    """The control for the refusals above."""
    async def main(loop):
        trader = _trader(tmp_path)
        try:
            proposal_id, spec = _proposal(trader, UNHELD, 'BUY', 40)
            result = await _send(trader, UNHELD, 'BUY', 40, proposal_id, spec)
            assert result.is_success(), result.error
            assert _sent(trader) == [('BUY', 40.0, UNHELD.conId)]
        finally:
            close_trader(trader)

    run_on_virtual_clock(main)


@pytest.mark.parametrize('wrong', UNVERIFIABLE)
def test_an_order_through_zero_sends_its_reduction_and_not_its_opening_half(tmp_path, monkeypatch, wrong):
    async def main(loop):
        trader = _trader(tmp_path)
        try:
            proposal_id, spec = _proposal(trader, LONG, 'SELL', 130)
            sent_id = wrong(trader, monkeypatch, proposal_id)
            if sent_id is None:
                await TraderServiceApi(trader).place_expressive_order(LONG, 'SELL', 130, spec)
            else:
                await _send(trader, LONG, 'SELL', 130, sent_id, spec)
            assert _sent(trader) == [('SELL', 100.0, LONG.conId)]
        finally:
            close_trader(trader)

    run_on_virtual_clock(main)


@pytest.mark.parametrize('contract, action, quantity', EXITS)
def test_with_the_setting_off_the_proposal_store_is_not_touched(tmp_path, monkeypatch, contract, action, quantity):
    async def main(loop):
        trader = _trader(tmp_path)
        trader.require_proposal_approval = False
        try:
            proposal_id, _spec = _proposal(trader, contract, action, quantity)
            touched = _store_is_slow(monkeypatch, loop)
            result = await named('exit', _send(trader, contract, action, quantity, proposal_id))
            assert result.is_success(), result.error
            assert touched == []
            assert trader.sent == [(action, float(quantity), contract.conId, 0.0)]
        finally:
            close_trader(trader)

    run_on_virtual_clock(main)


@pytest.mark.asyncio
@pytest.mark.parametrize('contract, action, quantity', EXITS + [pytest.param(UNHELD, 'BUY', 40, id='an open')])
async def test_with_nobody_holding_the_file_nothing_sleeps_on_the_event_loop_while_the_proposal_is_read(
        tmp_path, monkeypatch, contract, action, quantity):
    """The real store on a real file. It waits for a held file by sleeping; here
    nothing holds it, so nothing may sleep on the loop thread."""
    trader = _trader(tmp_path)
    try:
        proposal_id, spec = _proposal(trader, contract, action, quantity)
        sleeps = SleepRecorder().install(monkeypatch)
        result = await _send(trader, contract, action, quantity, proposal_id, spec)
        assert result.is_success(), result.error
        assert sleeps.on_watched_thread() == []
    finally:
        close_trader(trader)


# --------------------------------------------------------------------------- BUG-93

_BUG_93 = ('BUG-93: with require_proposal_approval on, a pure exit waits for the proposal store - the '
           'store is opened and the row read (in a worker thread since D44) before the order is '
           'classified. Measured: 0.4 s to open the store + 0.8 s to read the row -> the exit at the '
           'broker after 1.2 s. decision needed: C15 of the stage D plan (owner decisions 16a / 16b) - '
           'reading the proposal only for an opening remainder is built and held back, because it '
           'changes the durable intent fingerprint of a close whose proposal does not authorise')


@pytest.mark.xfail(strict=True, raises=AssertionError, reason=_BUG_93)
@pytest.mark.parametrize('contract, action, quantity', EXITS)
def test_a_pure_exit_reaches_the_broker_without_waiting_for_the_proposal_store(
        tmp_path, monkeypatch, contract, action, quantity):
    async def main(loop):
        trader = _trader(tmp_path)
        try:
            proposal_id, _spec = _proposal(trader, contract, action, quantity)
            _store_is_slow(monkeypatch, loop)
            result = await named('exit', _send(trader, contract, action, quantity, proposal_id))
            assert result.is_success(), result.error
            assert trader.sent == [(action, float(quantity), contract.conId, 0.0)], (
                f'the exit reached the broker {trader.sent[0][3]:g} s late')
        finally:
            close_trader(trader)

    run_on_virtual_clock(main)


@pytest.mark.parametrize('contract, action, quantity', EXITS)
def test_an_exit_does_not_stall_the_event_loop_on_the_proposal_store(
        tmp_path, monkeypatch, contract, action, quantity):
    async def main(loop):
        trader = _trader(tmp_path)
        try:
            proposal_id, _spec = _proposal(trader, contract, action, quantity)
            _store_is_slow(monkeypatch, loop)
            gaps: list = []
            beat = asyncio.ensure_future(heartbeat(gaps))
            await asyncio.sleep(0.05)
            gaps.clear()
            await _send(trader, contract, action, quantity, proposal_id)
            await asyncio.sleep(0.05)
            beat.cancel()
            assert max(gaps) < CONSTRUCTOR_S, f'the event loop stood still for {max(gaps):g} s'
        finally:
            close_trader(trader)

    run_on_virtual_clock(main)
