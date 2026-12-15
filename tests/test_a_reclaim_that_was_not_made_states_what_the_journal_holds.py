"""A refused exit's intent that could not be claimed again: the reply states what the journal holds.

Two rules meet in ``Trader._run_order_intent``:

* an exit refused while a connection's setup was owed is claimed again at the repeat of its
  intent id, with the journal's two writes for it - the row finished RETRYABLE, then the claim
  (owner decision 17a; tests/test_exits_asked_while_a_setup_is_owed_are_not_refused_for_good.py);
* a reply states the status the journal holds for the request, ``journal_status``, and a
  replayed refusal states REJECTED (BUG-180; tests/test_refusal_outcome_in_fields.py).

When the first write is made and the second is not (the database is locked), the stored
refusal is replayed and nothing is sent - and the row is RETRYABLE by then. The reply said
REJECTED beside it. Measured through the suite's own stack (the real Container,
Trader.connect(), the RPC handler, the order path and ib_async; a broker read at the wire).

Nothing about an order changes: nothing is sent at that repeat, nothing is cancelled, and the
next repeat of the intent places the exit, as before.
"""
import asyncio
import sqlite3
import types

import pytest

import test_exits_asked_while_a_setup_is_owed_are_not_refused_for_good as setup_owed
from limits_file_harness import AMD, LOOSE, MSFT, STOP_ORDER_ID, Broker, instrument, on_the_wire
from review.test_review_order_contract import _coordinated_trader, _stock
from trader.common.reactivex import SuccessFail
from trader.container import Container
from trader.data.server_order_journal import ServerOrderJournal
from trader.trading.trading_runtime import Trader
from trader_connect_harness import Stage

INTENT = 'an-exit-whose-second-claim-could-not-be-written'
# name -> (the owner of the AMD stop, the instrument, the quantity, the owner of the request, what is cancelled)
EXITS = {
    'a close through the approve path': ('manual', MSFT, 60, 'proposal', []),
    "a strategy's close beside its own stop": ('orb_amd', AMD, 140, 'orb_amd', [STOP_ORDER_ID]),
}


def drive(tmp_path, name: str, state: str) -> dict:
    stop_owner, con_id, quantity, owner, _ = EXITS[name]
    with pytest.MonkeyPatch.context() as patch:
        stage = Stage(tmp_path, patch)
        try:
            stage.write_config(max_open_orders=LOOSE)
            stage.gateway = Broker(stop_owner)
            broker = stage.gateway
            bounds = setup_owed._Bounds(stage)
            stage.start_loop()
            backoff = setup_owed._Backoff(stage)
            trader = Container().resolve(Trader, simulation=False)
            setup_owed._enter(stage, trader, bounds, backoff, state)
            api = stage.endpoint('RPCServer').arguments['instance']
            seen = {'placed': 0, 'cancelled': 0}

            def ask() -> dict:
                async def hand_over():
                    return await api.place_expressive_order(
                        instrument(con_id), 'SELL', quantity, {'order_type': 'MARKET'}, algo_name=owner,
                        client_intent_id=INTENT)

                result = stage.run(hand_over())
                row = trader.server_order_journal().get(INTENT)
                record = {
                    'orders': [(order['contract']['symbol'], order['order']['action'],
                                float(order['order']['totalQuantity']), order['order']['orderType'])
                               for order in map(on_the_wire, broker.placed[seen['placed']:])],
                    'cancelled': list(broker.cancelled[seen['cancelled']:]),
                    'success': bool(result.is_success()), 'not_submitted': result.not_submitted,
                    'stated_by_the_reply': result.journal_status, 'journal': row['status'],
                    'reserved': len(row['orders']),
                }
                seen.update(placed=len(broker.placed), cancelled=len(broker.cancelled))
                return record

            got = {'first': ask()}
            assert setup_owed._let_a_setup_complete(stage, trader, bounds, backoff)
            # At the repeat the journal is asked to claim the id twice: the plain claim (the row
            # is REJECTED: not granted), and - the row finished RETRYABLE in between - the claim
            # of the exit that is judged again. The second finds the database locked.
            durable_claim, asked = ServerOrderJournal.claim, []

            def claim(self, *args, **kwargs):
                asked.append(1)
                if len(asked) == 2:
                    raise sqlite3.OperationalError('database is locked')
                return durable_claim(self, *args, **kwargs)

            patch.setattr(ServerOrderJournal, 'claim', claim)
            got['repeat'] = ask()
            got['claims_asked_at_the_repeat'] = len(asked)
            got['next'] = ask()
            return got
        finally:
            stage.close()


@pytest.fixture(scope='module')
def driven(tmp_path_factory):
    cache = {}

    def get(name, state):
        if (name, state) not in cache:
            cache[(name, state)] = drive(tmp_path_factory.mktemp('service'), name, state)
        return cache[(name, state)]
    return get


CASES = [pytest.param(name, state, id=f'{name}; {state}') for state in setup_owed.WINDOWS for name in EXITS]


@pytest.mark.parametrize('name, state', CASES)
def test_the_first_answer_is_the_refusal_filed_rejected(driven, name, state):
    first = driven(name, state)['first']
    assert first['orders'] == [] and first['cancelled'] == [] and first['success'] is False
    assert first['not_submitted'] is True
    assert (first['stated_by_the_reply'], first['journal'], first['reserved']) == ('REJECTED', 'REJECTED', 0)


@pytest.mark.parametrize('name, state', CASES)
def test_the_replayed_refusal_states_the_status_the_journal_holds(driven, name, state):
    """THE PIN. The row was finished RETRYABLE and the claim was not made: nothing is sent,
    the stored refusal is the answer, and the status it states is the row's."""
    got = driven(name, state)
    repeat = got['repeat']
    assert got['claims_asked_at_the_repeat'] == 2
    assert repeat['orders'] == [] and repeat['cancelled'] == [] and repeat['success'] is False
    assert repeat['not_submitted'] is True and repeat['reserved'] == 0
    assert repeat['journal'] == 'RETRYABLE'
    assert repeat['stated_by_the_reply'] == repeat['journal']


@pytest.mark.parametrize('name, state', CASES)
def test_the_exit_is_placed_when_its_intent_is_asked_once_more(driven, name, state):
    _, con_id, quantity, _, displaced = EXITS[name]
    following = driven(name, state)['next']
    symbol = instrument(con_id).symbol
    assert following['orders'] == [(symbol, 'SELL', float(quantity), 'MKT')] and following['cancelled'] == displaced
    assert following['success'] is True
    assert (following['stated_by_the_reply'], following['journal'], following['reserved']) == ('SUBMITTED', 'SUBMITTED', 1)


# ---------------------------------------------------------------------------
# The status is kept BESIDE the row that was read, not in it. Every repeat of a refused
# intent passes the replay - openings too - and until the label existed the row was only
# subscripted there. Both journals answer with a dict today. With a row that is not one,
# a label written into it, or read from it with ``.get``, raises inside the path of an
# exit: the claim that places the exit is skipped, or the replay is taken for a journal
# that cannot be asked. The real wrapper and the real durable journal (review harness).
# ---------------------------------------------------------------------------

class _RowsThatAreNotDicts:
    """The durable journal, its ``get`` answering with a row that can only be read."""

    def __init__(self, journal, subscript_only: bool):
        self._journal, self._subscript_only = journal, subscript_only

    def __getattr__(self, name):
        return getattr(self._journal, name)

    def get(self, intent_id):
        row = self._journal.get(intent_id)
        if row is None:
            return None
        if not self._subscript_only:
            return types.MappingProxyType(row)

        class Row:                                   # like sqlite3.Row: no .get, no assignment
            def __getitem__(self, key):
                return row[key]
        return Row()


def _refused_then_repeated(directory, action: str, quantity: int, remembered: bool, subscript_only: bool) -> dict:
    server = _coordinated_trader(directory, held=100)
    durable, ran = server.server_order_journal(), []

    async def placement(contract, action, quantity, allow_open=True):
        ran.append(action)
        if len(ran) == 1:
            return SuccessFail.fail(error='IB subscriptions are not set up')
        return SuccessFail.success(obj=[])

    async def ask():
        return await server._run_order_intent('expressive', INTENT, placement, (_stock(), action, quantity), {})

    async def both():
        if remembered:
            server._setup_refusal_is_not_final = lambda arguments: True
        first = await ask()
        assert (first.journal_status, first.not_submitted) == ('REJECTED', True)
        assert durable.get(INTENT)['status'] == 'REJECTED'
        assert bool(getattr(server, '_setup_owed_refusals', None)) is remembered
        server.__dict__.pop('_setup_refusal_is_not_final', None)
        server._server_order_journal = _RowsThatAreNotDicts(durable, subscript_only)
        return await ask()

    try:
        repeat = asyncio.run(both())
        return {'placements': len(ran), 'success': repeat.is_success(), 'error': str(repeat.error),
                'not_submitted': repeat.not_submitted, 'stated_by_the_reply': repeat.journal_status,
                'journal': durable.get(INTENT)['status'], 'degraded': getattr(server, '_journal_degraded', None)}
    finally:
        server.order_tracker.close(timeout=1)
        durable.journal.close()


ROWS = [pytest.param(False, id='a read-only mapping'), pytest.param(True, id='a row that is only subscripted')]


@pytest.mark.parametrize('subscript_only', ROWS)
def test_an_exit_is_claimed_again_and_placed_whatever_the_row_read_from_the_journal_is(tmp_path, subscript_only):
    got = _refused_then_repeated(tmp_path, 'SELL', 40, remembered=True, subscript_only=subscript_only)
    assert got == {'placements': 2, 'success': True, 'error': 'None', 'not_submitted': False,
                   'stated_by_the_reply': 'SUBMITTED', 'journal': 'SUBMITTED', 'degraded': None}


@pytest.mark.parametrize('action, quantity', [pytest.param('SELL', 40, id='an exit'),
                                              pytest.param('BUY', 5, id='an opening')])
@pytest.mark.parametrize('subscript_only', ROWS)
def test_a_plain_replay_asks_nothing_of_the_row_but_its_items(tmp_path, action, quantity, subscript_only):
    """A refusal made in any other state: the stored refusal, filed REJECTED, nothing placed,
    and the journal is not taken for one that cannot be asked."""
    got = _refused_then_repeated(tmp_path, action, quantity, remembered=False, subscript_only=subscript_only)
    assert got == {'placements': 1, 'success': False, 'error': 'IB subscriptions are not set up',
                   'not_submitted': True, 'stated_by_the_reply': 'REJECTED', 'journal': 'REJECTED',
                   'degraded': None}
