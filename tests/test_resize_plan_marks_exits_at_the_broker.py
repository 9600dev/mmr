"""What reaches the broker for an EXIT, in the states fix unit C73 newly reports or refuses, is
what reached it before - the differential of exits the unit owes.

Fix unit C73 (BUG-275, BUG-277, BUG-295) changes what `resize-positions` SHOWS before it asks
(the rows the server will defer; the rows of its total the positions read does not report) and
refuses a bound that is negative or not a number. It adds one read (`get_positions`) to the
plan and changes no order. So the states it newly creates are "a plan was drawn with a deferred
row", "a plan was drawn with an unconfirmed row" and "a resize was refused for its bound"; this
file makes each on the real stack and then sends an exit.

    THE STATES (``STATES``) - 100 AUDIT at 10 and 50 XOM at 50 are held in every one
      nothing before                    the control
      a protected row, shown deferred   a working stop for the 100 AUDIT; the plan is drawn (text
                                        and --json): AUDIT "will be DEFERRED"
      a remembered row, marked          the summary also lists 11 AIG nobody holds; the plan is
                                        drawn: AIG "not confirmed"
      another account's row, marked     ... and 300 AIG of another account
      a negative bound                  `resize-positions --max-bound -1 --yes`

    THE EXITS (``EXITS``)
      the resize trim itself; a plain close; a partial close; an exit beside a working stop;
      the reduction half of a position-crossing order; a strategy's close.

Everything is the real stack of tests/test_stale_portfolio_row_at_the_broker.py (the CLI parser
and dispatcher, ``MMR``, every RPC call bound against ``TraderServiceApi``, the real ``Trader``
with its risk gate, splitter, chokepoint and reduction coordination, ib_async's ``IB``): an
order is what its ``PlaceOrderRequest`` frame says, with what the SERVER called it.

WHAT IS COMPARED WITH THE BASE TREE. ``AS_THE_BASE_TREE_SENT`` was recorded on the tree before
the unit (473e4f1b, this file and tests/test_resize_plan_shown_before_consent.py's stage copied
into a scratch worktree of it; ``record_everything()``): for every state but the last and every
exit, every frame that places or cancels an order from the start of the stage (the state's own
stop included), and the orders left working. The test holds this tree to it: 24 runs, no
difference. (The same file run on the base tree passes those 24.)

The last state is the one place the unit changes an order, and the brief states it: on the base
tree `--max-bound -1 --yes` SOLD both positions (measured there: 'MKT SELL 100 AUDIT DAY [exit]',
'MKT SELL 50 XOM DAY [exit]') - trims nobody asked for, since a negative portfolio value means
nothing. It is refused now, before anything is read, and what is held to the table is that the
exit AFTER the refusal is the exit of an account nothing happened to: the row of 'nothing
before'. (On the base tree those six rows differ, as they must: the exit finds the account
already sold - the strategy's close there was DEFERRED behind the unasked SELL 50.)
"""
import asyncio
import pathlib
import tempfile

import pytest

from test_resize_plan_shown_before_consent import HALVE, OUR_XOM, _stage
from test_stale_portfolio_row_at_the_broker import AIG, OUR_AUDIT, STALE_AIG, THEM, XOM

THEIR_AIG = (THEM, AIG, '300', 79.0)
MARKET = {'order_type': 'MARKET'}


# --------------------------------------------------------------------------
# The states
# --------------------------------------------------------------------------

async def _draw_the_plan(stage):
    """The plan as the operator and as a program see it before consent. Nothing is sent."""
    await stage.run(HALVE + ' --dry-run', json_mode=False)
    await stage.run(HALVE + ' --dry-run')
    await stage.run(HALVE, json_mode=False)                 # no --yes and no terminal: it cannot ask


async def _nothing(stage):
    return None


async def _a_protected_row(stage):
    await stage.run('protect AUDIT --stop 8')
    stage.the_gateway_lists_its_working_orders()
    await _draw_the_plan(stage)


async def _a_negative_bound(stage):
    await stage.run('resize-positions --max-bound -1 --yes')
    await stage.run('resize-positions --min-bound -1 --yes', json_mode=False)


# name -> (the rows the summary remembers, what happens before the exit)
STATES = {
    'nothing before': ([OUR_AUDIT], _nothing),
    'a protected row, shown deferred': ([OUR_AUDIT], _a_protected_row),
    'a remembered row, marked': ([OUR_AUDIT, STALE_AIG], _draw_the_plan),
    "another account's row, marked": ([OUR_AUDIT, THEIR_AIG], _draw_the_plan),
    'a negative bound': ([OUR_AUDIT], _a_negative_bound),
}
SAME_AS = {'a negative bound': 'nothing before'}


# --------------------------------------------------------------------------
# The exits
# --------------------------------------------------------------------------

async def _the_resize_trim(stage):
    await stage.run(HALVE + ' --yes')


async def _a_plain_close(stage):
    await stage.run('close XOM --yes')


async def _a_partial_close(stage):
    await stage.run('close XOM --quantity 20 --yes')


async def _an_exit_beside_a_working_stop(stage):
    await stage.run('protect XOM --stop 40')
    await stage.run('sell XOM --market --quantity 20')


async def _the_reduction_half_of_a_crossing_order(stage):
    await stage.run('sell XOM --market --quantity 80')


async def _a_strategys_close(stage):
    await stage.trader_api.place_expressive_order(
        XOM, 'SELL', 50, MARKET, algo_name='momentum_strategy', client_intent_id='the-exit')
    for _ in range(3):
        await asyncio.sleep(0)


EXITS = {
    'the resize trim': _the_resize_trim,
    'a plain close': _a_plain_close,
    'a partial close': _a_partial_close,
    'an exit beside a working stop': _an_exit_beside_a_working_stop,
    'the reduction half of a position-crossing order': _the_reduction_half_of_a_crossing_order,
    "a strategy's close": _a_strategys_close,
}


def _make(state, exit_) -> dict:
    async def run(directory):
        cache, before = STATES[state]
        async with _stage(directory, cache=cache, also_held=[OUR_XOM]) as stage:
            stage.trader_api = stage.rpc.server._api
            await before(stage)
            await EXITS[exit_](stage)
            return {'sent': stage.sent_from_the_start(), 'working': stage.working()}

    with tempfile.TemporaryDirectory() as directory:
        return asyncio.run(run(pathlib.Path(directory)))


def record_everything() -> dict:
    """The table, as this tree sends it (run on the base tree to record ``AS_THE_BASE_TREE_SENT``)."""
    return {(state, exit_): _make(state, exit_)
            for state in STATES if state not in SAME_AS for exit_ in EXITS}


# Recorded on the base tree (473e4f1b). Not edited by hand.
AS_THE_BASE_TREE_SENT = {
    ('nothing before', 'the resize trim'): {
        'sent': ['MKT SELL 50 AUDIT DAY [exit]', 'MKT SELL 25 XOM DAY [exit]'],
        'working': [('AUDIT', 'MKT', 'SELL', 50.0, 'Submitted'), ('XOM', 'MKT', 'SELL', 25.0, 'Submitted')]},
    ('nothing before', 'a plain close'): {
        'sent': ['MKT SELL 50 XOM DAY for global [exit]'],
        'working': [('XOM', 'MKT', 'SELL', 50.0, 'Submitted')]},
    ('nothing before', 'a partial close'): {
        'sent': ['MKT SELL 20 XOM DAY for global [exit]'],
        'working': [('XOM', 'MKT', 'SELL', 20.0, 'Submitted')]},
    ('nothing before', 'an exit beside a working stop'): {
        'sent': ['STP SELL 50 XOM stop 40 GTC [exit]', 'cancel 0', 'MKT SELL 20 XOM DAY for global [exit]'],
        'working': [('XOM', 'MKT', 'SELL', 20.0, 'Submitted')]},
    ('nothing before', 'the reduction half of a position-crossing order'): {
        'sent': ['MKT SELL 50 XOM DAY for global [exit]', 'MKT SELL 30 XOM DAY for global [opening]'],
        'working': [('XOM', 'MKT', 'SELL', 30.0, 'Submitted'), ('XOM', 'MKT', 'SELL', 50.0, 'Submitted')]},
    ('nothing before', "a strategy's close"): {
        'sent': ['MKT SELL 50 XOM DAY for momentum_strategy [exit]'],
        'working': [('XOM', 'MKT', 'SELL', 50.0, 'Submitted')]},
    ('a protected row, shown deferred', 'the resize trim'): {
        'sent': ['STP SELL 100 AUDIT stop 8 GTC [exit]', 'MKT SELL 25 XOM DAY [exit]'],
        'working': [('AUDIT', 'STP', 'SELL', 100.0, 'Submitted'), ('XOM', 'MKT', 'SELL', 25.0, 'Submitted')]},
    ('a protected row, shown deferred', 'a plain close'): {
        'sent': ['STP SELL 100 AUDIT stop 8 GTC [exit]', 'MKT SELL 50 XOM DAY for global [exit]'],
        'working': [('AUDIT', 'STP', 'SELL', 100.0, 'Submitted'), ('XOM', 'MKT', 'SELL', 50.0, 'Submitted')]},
    ('a protected row, shown deferred', 'a partial close'): {
        'sent': ['STP SELL 100 AUDIT stop 8 GTC [exit]', 'MKT SELL 20 XOM DAY for global [exit]'],
        'working': [('AUDIT', 'STP', 'SELL', 100.0, 'Submitted'), ('XOM', 'MKT', 'SELL', 20.0, 'Submitted')]},
    ('a protected row, shown deferred', 'an exit beside a working stop'): {
        'sent': ['STP SELL 100 AUDIT stop 8 GTC [exit]', 'STP SELL 50 XOM stop 40 GTC [exit]', 'cancel 1',
                 'MKT SELL 20 XOM DAY for global [exit]'],
        'working': [('AUDIT', 'STP', 'SELL', 100.0, 'Submitted'), ('XOM', 'MKT', 'SELL', 20.0, 'Submitted')]},
    ('a protected row, shown deferred', 'the reduction half of a position-crossing order'): {
        'sent': ['STP SELL 100 AUDIT stop 8 GTC [exit]', 'MKT SELL 50 XOM DAY for global [exit]',
                 'MKT SELL 30 XOM DAY for global [opening]'],
        'working': [('AUDIT', 'STP', 'SELL', 100.0, 'Submitted'), ('XOM', 'MKT', 'SELL', 30.0, 'Submitted'),
                    ('XOM', 'MKT', 'SELL', 50.0, 'Submitted')]},
    ('a protected row, shown deferred', "a strategy's close"): {
        'sent': ['STP SELL 100 AUDIT stop 8 GTC [exit]', 'MKT SELL 50 XOM DAY for momentum_strategy [exit]'],
        'working': [('AUDIT', 'STP', 'SELL', 100.0, 'Submitted'), ('XOM', 'MKT', 'SELL', 50.0, 'Submitted')]},
    ('a remembered row, marked', 'the resize trim'): {
        'sent': ['MKT SELL 60 AUDIT DAY [exit]', 'MKT SELL 30 XOM DAY [exit]'],
        'working': [('AUDIT', 'MKT', 'SELL', 60.0, 'Submitted'), ('XOM', 'MKT', 'SELL', 30.0, 'Submitted')]},
    ('a remembered row, marked', 'a plain close'): {
        'sent': ['MKT SELL 50 XOM DAY for global [exit]'],
        'working': [('XOM', 'MKT', 'SELL', 50.0, 'Submitted')]},
    ('a remembered row, marked', 'a partial close'): {
        'sent': ['MKT SELL 20 XOM DAY for global [exit]'],
        'working': [('XOM', 'MKT', 'SELL', 20.0, 'Submitted')]},
    ('a remembered row, marked', 'an exit beside a working stop'): {
        'sent': ['STP SELL 50 XOM stop 40 GTC [exit]', 'cancel 0', 'MKT SELL 20 XOM DAY for global [exit]'],
        'working': [('XOM', 'MKT', 'SELL', 20.0, 'Submitted')]},
    ('a remembered row, marked', 'the reduction half of a position-crossing order'): {
        'sent': ['MKT SELL 50 XOM DAY for global [exit]', 'MKT SELL 30 XOM DAY for global [opening]'],
        'working': [('XOM', 'MKT', 'SELL', 30.0, 'Submitted'), ('XOM', 'MKT', 'SELL', 50.0, 'Submitted')]},
    ('a remembered row, marked', "a strategy's close"): {
        'sent': ['MKT SELL 50 XOM DAY for momentum_strategy [exit]'],
        'working': [('XOM', 'MKT', 'SELL', 50.0, 'Submitted')]},
    ("another account's row, marked", 'the resize trim'): {
        'sent': ['MKT SELL 94 AUDIT DAY [exit]', 'MKT SELL 47 XOM DAY [exit]'],
        'working': [('AUDIT', 'MKT', 'SELL', 94.0, 'Submitted'), ('XOM', 'MKT', 'SELL', 47.0, 'Submitted')]},
    ("another account's row, marked", 'a plain close'): {
        'sent': ['MKT SELL 50 XOM DAY for global [exit]'],
        'working': [('XOM', 'MKT', 'SELL', 50.0, 'Submitted')]},
    ("another account's row, marked", 'a partial close'): {
        'sent': ['MKT SELL 20 XOM DAY for global [exit]'],
        'working': [('XOM', 'MKT', 'SELL', 20.0, 'Submitted')]},
    ("another account's row, marked", 'an exit beside a working stop'): {
        'sent': ['STP SELL 50 XOM stop 40 GTC [exit]', 'cancel 0', 'MKT SELL 20 XOM DAY for global [exit]'],
        'working': [('XOM', 'MKT', 'SELL', 20.0, 'Submitted')]},
    ("another account's row, marked", 'the reduction half of a position-crossing order'): {
        'sent': ['MKT SELL 50 XOM DAY for global [exit]', 'MKT SELL 30 XOM DAY for global [opening]'],
        'working': [('XOM', 'MKT', 'SELL', 30.0, 'Submitted'), ('XOM', 'MKT', 'SELL', 50.0, 'Submitted')]},
    ("another account's row, marked", "a strategy's close"): {
        'sent': ['MKT SELL 50 XOM DAY for momentum_strategy [exit]'],
        'working': [('XOM', 'MKT', 'SELL', 50.0, 'Submitted')]},
}


@pytest.mark.parametrize('exit_', EXITS)
@pytest.mark.parametrize('state', STATES)
def test_every_exit_reaches_the_broker_as_it_did_on_the_base_tree(state, exit_):
    assert _make(state, exit_) == AS_THE_BASE_TREE_SENT[(SAME_AS.get(state, state), exit_)]


def test_the_table_of_the_base_tree_is_not_a_table_of_refusals():
    """Every exit of the table put an exit-class order at the broker, in every state."""
    for (state, exit_), seen in AS_THE_BASE_TREE_SENT.items():
        assert [line for line in seen['sent'] if line.endswith('[exit]') and line.startswith('MKT ')], (state, exit_)
    alone = {exit_: AS_THE_BASE_TREE_SENT[('nothing before', exit_)]['sent'] for exit_ in EXITS}
    assert alone['the resize trim'] == ['MKT SELL 50 AUDIT DAY [exit]', 'MKT SELL 25 XOM DAY [exit]']
    assert alone['a plain close'] == ['MKT SELL 50 XOM DAY for global [exit]']
    assert alone['a partial close'] == ['MKT SELL 20 XOM DAY for global [exit]']
    assert alone["a strategy's close"] == ['MKT SELL 50 XOM DAY for momentum_strategy [exit]']
