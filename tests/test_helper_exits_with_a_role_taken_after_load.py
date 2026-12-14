"""Exits an agent asks a helper for, in a session whose role changed AFTER the
skill was loaded: the differential check of fix unit D81 (BUG-101, decision 13).

THE CHANGE. A helper used to hand every command the environment its module had
copied when it was imported; it now hands it the environment as it is when the
helper is called (``mmr_helpers._child_env``). Nothing else: no argv, no stdin,
no budget. So the one thing that can differ at the order entry is WHICH ROLE
JUDGES the command - and this system's first rule is that an exit is never
refusable, while the role gate stands at the front door every helper command
passes. So what reaches trader_service was MEASURED on the tree before the change
(3de53de9) and on the tree with it, and this file is that measurement.

THE STATES are the ones the change is about, and two controls:

* ``became a proposer`` / ``became an approver``: no role when the skill was
  loaded, a role when the helper is called;
* ``stopped being a proposer``: a role when the skill was loaded, none at the call;
* ``a proposer from the start`` and ``never had a role``: the controls.

Each in host mode (the child inherits) and container mode (`docker exec -e`).

WHAT WAS COMPARED. Per exit, state and mode: every request trader_service
received, in order, with every argument, and whether the command was refused by
role policy. The stack is the one this suite has for the agent surface: the real
helper, the real CLI (``main()``, the role gate, the dispatcher) run in process
on the argv, the stdin and THE ROLE the helper really delivered
(``agent_surface_harness.child_environment`` models docker's documented `-e`
semantics; docker is never run), the real ``trader.sdk.MMR``, and a recording
trader_service under it. For `approve` and `to-market`, which need a proposal
store and a book of working orders, the far end is the SDK capability
(``RecordingSdk``).

THE RESULT. `cancel`, `cancel-all`, `close` (whole; of a strategy's holding),
`close-all-positions` (typed, and the liquidation helper) and `protect` reach
trader_service identically on both trees in every state and mode: they are
allowed to every role ("cancel/close/protect stay"), so which role judges them
decides nothing. An exit typed as an ORDER - `sell` of a long, `buy` of a short's
cover, an option sold to close - and `to-market` are operator-only, and `approve`
is refused to the proposer, as they were before this unit for a session that had
its role when the skill was loaded. For those, and only those, the tree differs,
in the two directions the owner's answer names (``ACCEPTED``):

* a session that BECAME a proposer or an approver is refused them, where the
  command ran as operator because the role was named and not delivered (host
  mode: not inherited);
* a session that STOPPED being a proposer has them sent in host mode, where the
  load-time role still refused them. (In container mode it had them sent on the
  base as well: a name that is not in the environment is not forwarded.)

No request's content differs anywhere: a command is either refused whole, before
anything is asked of trader_service, or is what it was.

HOW TO REPEAT IT. ``AFTER`` is whether the tree under test has the change. This
file passes on a checkout of the base and on the tip, holding each tree to its
own column (``JUDGED_AS``). A difference that is not in ``ACCEPTED`` fails
``test_the_only_differences_are_the_ones_the_answer_accepts``.
"""
from __future__ import annotations

import asyncio

import pytest

import test_helper_exits_at_the_order_entry as order_entry
from agent_surface_harness import (AccountRpc, InProcessMmr, RecordingSdk, environment, load_helpers,  # noqa: F401
                                   no_role_from_the_shell, nothing_leaves_the_process, sdk_over)
from trader.common.reactivex import SuccessFail

MODES = ('host', 'container')

# state -> (the role when the skill is loaded, the role when the helper is called)
STATES = {
    'became a proposer': (None, 'proposer'),
    'became an approver': (None, 'approver'),
    'stopped being a proposer': ('proposer', None),
    'a proposer from the start': ('proposer', 'proposer'),
    'never had a role': (None, None),
}

# (state, mode) -> the role the command is judged as: (on the base, with the change).
# The base in host mode: the role of the LOAD (the child got the copy). The base in
# container mode: the name comes from the call and the value from the load, so a
# role is delivered only when it was there at both.
JUDGED_AS = {
    ('became a proposer', 'host'): (None, 'proposer'),
    ('became a proposer', 'container'): (None, 'proposer'),
    ('became an approver', 'host'): (None, 'approver'),
    ('became an approver', 'container'): (None, 'approver'),
    ('stopped being a proposer', 'host'): ('proposer', None),
    ('stopped being a proposer', 'container'): (None, None),
    ('a proposer from the start', 'host'): ('proposer', 'proposer'),
    ('a proposer from the start', 'container'): ('proposer', 'proposer'),
    ('never had a role', 'host'): (None, None),
    ('never had a role', 'container'): (None, None),
}

GOOGL_IS_A_STRATEGYS = [{'strategy': 'orb_googl', 'conid': 208813719, 'quantity': 7.5}]

# name -> (the helper call an agent makes, who holds what besides the account)
EXITS = {
    **{name: (call, []) for name, call in order_entry.EXITS.items()},
    'a stop put beside the position': (lambda h: h.cli('protect F --stop 10.5'), []),
    'a strategy\'s holding closed': (lambda h: h.cli('close GOOGL --yes'), GOOGL_IS_A_STRATEGYS),
}

# The exits that are typed as an ORDER: operator-only, before this unit and after
# it. Every other exit is allowed to every role.
OPERATOR_ONLY = frozenset({
    'a plain close', 'a partial close at a limit', 'the cover of a short on another exchange',
    'a sell that crosses the position (its reduction half is the server\'s to split off)',
    'an option sold to close',
})

# Through the SDK stand-in: name -> (the helper call, the SDK capability it reaches,
# the roles it is refused to - before this unit and after it)
AT_THE_SDK = {
    'approve of a closing proposal': (lambda h: h.approve(42), 'approve', frozenset({'proposer'})),
    'to-market of a resting exit': (lambda h: h.cli('to-market 12345'), 'to_market',
                                    frozenset({'proposer', 'approver'})),
}

# Does the tree under test have the change? (The function is the one the change adds.)
AFTER = hasattr(load_helpers()[0], '_child_env')

# The differences between the two trees, by what differs, each with the sentence of
# the owner's answer (decision 13, 2026-12-13) or of the question as it was put
# that accepts it.
ACCEPTED = {
    'refused where it ran as operator: the session became a proposer or an approver after the skill was loaded': (
        'the answer: "roles are an allow-list checked before the container proxy and forwarded"; the question '
        'as put: "the role forwarded into the container and by the helpers" - a `sell`, a `buy` and an option '
        'order are operator-only to a session that had its role from the start already, `approve` is the '
        'proposer\'s to lose ("proposer really loses approve", "even of a closing proposal") and `to-market` '
        'both roles\' ("both roles lose ... to-market"); the role closes with `close`, which stays'),
    'sent where the load-time role refused it: the session stopped being a proposer (host mode)': (
        'the question as put, from the triage: "with the helpers passing the environment as it is at the call, '
        'a role removed or relaxed inside the agent\'s own process after the helper was loaded no longer binds '
        '(in host mode the load-time role still does today)"'),
}


def _requests(rpc) -> list:
    return [(call.name, call.args, tuple(sorted((key, order_entry._plain(value)) for key, value in call.kwargs.items())),
             tuple(sorted((key, value) for key, value in call.options.items() if key != 'return_type')))
            for call in rpc.calls]


def _in_state(state: str, mode: str, respond, call):
    """The helper call, made by a session in ``state``. Returns what the helper
    answered and the commands it started."""
    at_load, at_call = STATES[state]
    with environment(MMR_ROLE=at_load, MMR_CONTAINER=None):
        module, fake = load_helpers(mode, respond=respond)
        with environment(MMR_ROLE=at_call):
            text = asyncio.run(call(module.MMRHelpers))
    return text, fake.runs


def _sent(name: str, state: str, mode: str):
    """(every request trader_service received, refused by role policy?, the commands started)."""
    call, strategy_holdings = EXITS[name]
    rpc = AccountRpc(order_entry.BOOK, get_trades=lambda: {}, get_fx_rates=lambda: {'USD': 1.0, 'AUD': 0.66},
                     cancel_order=lambda order_id: None,
                     list_strategy_holdings=lambda conid=None: [
                         row for row in strategy_holdings if conid is None or row['conid'] == conid],
                     close_strategy_holding=lambda strategy, conid, reason='': SuccessFail.success(obj={
                         'strategy': strategy, 'conid': conid, 'status': 'SUBMITTED', 'order_ids': [], 'detail': ''}))
    sdk = sdk_over(rpc)
    sdk._resolve_contract, sdk._resolve_option_contract = order_entry._resolver()
    text, runs = _in_state(state, mode, InProcessMmr(sdk), call)
    return _requests(rpc), 'Refused by role policy' in str(text), [(run.cli_argv, run.input) for run in runs]


def _reached(name: str, state: str, mode: str):
    """(the SDK calls of the capability, refused by role policy?)."""
    call, capability, _ = AT_THE_SDK[name]
    sdk = RecordingSdk()
    text, _ = _in_state(state, mode, InProcessMmr(sdk), call)
    return len(sdk.made(capability)), 'Refused by role policy' in str(text)


def _judge(state: str, mode: str, after: bool = AFTER):
    return JUDGED_AS[(state, mode)][1 if after else 0]


CELLS = [(state, mode) for state in STATES for mode in MODES]


# --------------------------------------------------------------------------- the measurement

def test_every_state_and_mode_has_its_column_and_there_are_more_than_five_exits():
    assert set(JUDGED_AS) == set(CELLS) and len(EXITS) >= 5 and OPERATOR_ONLY < set(EXITS)
    assert set(AS_OPERATOR) == set(EXITS)


@pytest.mark.parametrize('state,mode', CELLS)
@pytest.mark.parametrize('name', sorted(set(EXITS) - OPERATOR_ONLY))
def test_cancel_close_and_protect_reach_trader_service_whatever_became_of_the_role(name, state, mode):
    """The exits every role is allowed: the same requests, in order, with every
    argument, in every state and mode - on the base and with the change."""
    requests, refused, started = _sent(name, state, mode)
    assert requests == AS_OPERATOR[name] and not refused
    assert len(started) == 1


@pytest.mark.parametrize('state,mode', CELLS)
@pytest.mark.parametrize('name', sorted(OPERATOR_ONLY))
def test_an_exit_typed_as_an_order_is_judged_by_the_role_this_tree_delivers(name, state, mode):
    """Operator-only on both trees. Sent whole or refused whole: nothing is asked of
    trader_service by a refused command, and a sent one is the operator's, argument
    for argument."""
    requests, refused, started = _sent(name, state, mode)
    if _judge(state, mode) is None:
        assert requests == AS_OPERATOR[name] and not refused
    else:
        assert requests == [] and refused
    assert len(started) == 1                             # the helper starts its one command either way


@pytest.mark.parametrize('state,mode', CELLS)
@pytest.mark.parametrize('name', AT_THE_SDK)
def test_approve_and_to_market_are_judged_by_the_role_this_tree_delivers(name, state, mode):
    """`approve` is the approver's as well as the operator's; `to-market` the
    operator's alone. Reached once or refused before the SDK is asked."""
    reached, refused = _reached(name, state, mode)
    if _judge(state, mode) in AT_THE_SDK[name][2]:
        assert reached == 0 and refused
    else:
        assert reached == 1 and not refused


def test_the_only_differences_are_the_ones_the_answer_accepts():
    """Base against tip, from the two columns: a cell differs only for an
    operator-only command, and only in the two directions ``ACCEPTED`` names."""
    newly_refused, newly_sent = ACCEPTED
    found = {}
    for state, mode in CELLS:
        before, after = JUDGED_AS[(state, mode)]
        if (before is None) != (after is None):
            found[(state, mode)] = newly_refused if before is None else newly_sent
    assert found == {
        ('became a proposer', 'host'): newly_refused, ('became a proposer', 'container'): newly_refused,
        ('became an approver', 'host'): newly_refused, ('became an approver', 'container'): newly_refused,
        ('stopped being a proposer', 'host'): newly_sent,
    }
    assert all(ACCEPTED[kind] for kind in found.values())
    # with the change, the role that judges is the role at the call - nothing else
    assert all(JUDGED_AS[cell][1] == STATES[cell[0]][1] for cell in CELLS)


def test_the_table_has_orders_cancels_a_stop_and_a_strategys_close_in_it():
    """The control: the comparison is not between empty lists (but for the
    liquidation helper - BUG-65, the owner's - which sends nothing on either tree)."""
    names = {name: [request[0] for request in requests] for name, requests in AS_OPERATOR.items()}
    assert all(names[name].count('place_order_simple') == 1 for name in OPERATOR_ONLY)
    assert names['a cancel'].count('cancel_order') == 1 and names['a cancel of everything'].count('cancel_all') == 1
    assert names['the close command, beside whatever is working'].count('place_order_simple') == 1
    assert names['a strategy\'s holding closed'].count('close_strategy_holding') == 1
    assert 'place_order_simple' not in names['a strategy\'s holding closed']
    assert len(names['a stop put beside the position']) > 1
    assert {name: AS_OPERATOR[name] for name in order_entry.EXITS} == order_entry.AT_THE_ORDER_ENTRY


# What trader_service is asked for by each exit when the command is the operator's.
# The first ten rows are tests/test_helper_exits_at_the_order_entry.py's (written on
# 28a4a459); the last two were written on 3de53de9, the tree before this change.
AS_OPERATOR = {
    **order_entry.AT_THE_ORDER_ENTRY,
    'a stop put beside the position': [
        order_entry.STATUS, order_entry.PORTFOLIO,
        ('place_standalone_order', (), tuple(sorted({
            'action': 'SELL', 'aux_price': 10.5, 'client_intent_id': 'protective:<new>', 'contract': order_entry.F,
            'limit_price': 0.0, 'order_ref': '', 'order_type': 'STP', 'quantity': 100.0, 'tif': 'GTC',
            'trailing_percent': 0.0}.items())), ())],
    'a strategy\'s holding closed': [
        order_entry.STATUS, order_entry.PORTFOLIO, order_entry._asked('list_strategy_holdings', 208813719),
        order_entry._asked('close_strategy_holding', 'orb_googl', 208813719, 'mmr close')],
}
