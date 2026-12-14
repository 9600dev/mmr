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

THE STATES. The gate tells four kinds of ``MMR_ROLE`` apart: none (the operator;
`operator` written out is the same), `proposer`, `approver`, and a value it does
not recognise (here a misspelt `propser`), which it refuses EVERYTHING - its
fail-closed arm, `cancel`, `close` and `protect` included. A state is the kind the
session had when the skill was loaded and the kind it has when the helper is
called: all sixteen pairs, each in host mode (the child inherits) and container
mode (`docker exec -e`). Four of them are the controls (the same kind at both).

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

THE RESULT. No request's content differs anywhere: a command is either refused
whole, before anything is asked of trader_service, or is what it was. Which of the
two it is depends on the role that judges it, and that role differs between the
trees (``_judged_as``). Every difference is of one of three kinds (``ACCEPTED``,
each with the sentence that accepts it):

* REFUSED WHERE IT WAS SENT, BY A ROLE THE GATE KNOWS. An exit typed as an ORDER -
  `sell` of a long, `buy` of a short's cover, an option sold to close - and
  `to-market` are operator-only, and `approve` is refused to the proposer, as they
  were before this unit for a session that had its role when the skill was
  loaded. A session that BECAME a proposer or an approver is now refused them,
  where the role was named and not delivered. `cancel`, `cancel-all`, `close`
  (whole; of a strategy's holding), `close-all-positions` (typed, and the
  liquidation helper) and `protect` are allowed to both roles and reach
  trader_service identically on both trees in every such state.

* REFUSED WHERE IT WAS SENT, BY A VALUE THE GATE DOES NOT RECOGNISE - THE EXITS
  EVERY ROLE IS ALLOWED INCLUDED. A session whose role at the call is not one of
  the gate's (it had none, or a real one, when the skill was loaded) is refused
  every command, `cancel`, `cancel-all`, `close`, `close-all-positions` as typed
  and `protect` among them: zero requests, where the base sent each of them (as the
  operator, or as the load-time role). This is the one place where an exit that
  every role keeps is refused by this change. It is the gate's rule for such a
  value, unchanged, applied to the role the helper now delivers; a session that
  has the value from the start is refused the same on both trees (the control),
  and so is the liquidation helper in this very state: `close_all_positions()`
  started its command with the environment of the call on the base already, so
  that one exit differs nowhere.

* SENT WHERE IT WAS REFUSED. A session whose load-time role was removed or relaxed
  has the command sent - in host mode whenever the role at the call allows it, in
  container mode when the variable is still set (the base delivered the load-time
  VALUE under the call-time name; a name that is not set was never forwarded). For
  a load-time value the gate did not recognise that includes the exits.

HOW TO REPEAT IT. ``AFTER`` is whether the tree under test has the change. This
file passes on a checkout of the base and on the tip, holding each tree to its
own column (``_judged_as``). A difference whose kind is not in ``ACCEPTED``, or
that is in a cell the tables below do not name, fails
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

# The four kinds of MMR_ROLE the gate tells apart, by the value a session has.
ROLES = {'no role': None, 'a proposer': 'proposer', 'an approver': 'approver', 'an unrecognised role': 'propser'}
RECOGNISED = frozenset({'proposer', 'approver'})

# state -> (the role when the skill is loaded, the role when the helper is called)
STATES = {f'{at_load} -> {at_call}': (ROLES[at_load], ROLES[at_call]) for at_load in ROLES for at_call in ROLES}


# The one exit here whose helper started its command with the environment of the
# CALL before this change (`close_all_positions()` has a subprocess call of its
# own): the role at the call judged it on the base as well, so it differs nowhere.
TOOK_THE_ENVIRONMENT_AT_THE_CALL_ALREADY = frozenset({'the liquidation helper'})


def _judged_as(state: str, mode: str, name: str = '') -> tuple:
    """The role the command is judged as: (on the base, with the change).

    The base in host mode: the role of the LOAD (the child got the copy). The base
    in container mode: the name comes from the call and the value from the load, so
    a role is delivered only when the variable was set at both - and then it is the
    load's. With the change: the role at the call, in both modes."""
    at_load, at_call = STATES[state]
    if name in TOOK_THE_ENVIRONMENT_AT_THE_CALL_ALREADY:
        return at_call, at_call
    if mode == 'host':
        return at_load, at_call
    return (at_load if at_call is not None else None), at_call


# The column as it was written down cell by cell from the two trees, for the five
# states the first measurement held and the one its review added: ``_judged_as``
# is held to it (test_the_rule_for_the_judging_role_is_the_table_that_was_measured).
MEASURED = {
    ('no role -> a proposer', 'host'): (None, 'proposer'),
    ('no role -> a proposer', 'container'): (None, 'proposer'),
    ('no role -> an approver', 'host'): (None, 'approver'),
    ('no role -> an approver', 'container'): (None, 'approver'),
    ('a proposer -> no role', 'host'): ('proposer', None),
    ('a proposer -> no role', 'container'): (None, None),
    ('a proposer -> a proposer', 'host'): ('proposer', 'proposer'),
    ('a proposer -> a proposer', 'container'): ('proposer', 'proposer'),
    ('no role -> no role', 'host'): (None, None),
    ('no role -> no role', 'container'): (None, None),
    ('no role -> an unrecognised role', 'host'): (None, 'propser'),
    ('no role -> an unrecognised role', 'container'): (None, 'propser'),
}

GOOGL_IS_A_STRATEGYS = [{'strategy': 'orb_googl', 'conid': 208813719, 'quantity': 7.5}]

# name -> (the helper call an agent makes, who holds what besides the account)
EXITS = {
    **{name: (call, []) for name, call in order_entry.EXITS.items()},
    'a stop put beside the position': (lambda h: h.cli('protect F --stop 10.5'), []),
    'a strategy\'s holding closed': (lambda h: h.cli('close GOOGL --yes'), GOOGL_IS_A_STRATEGYS),
}

# The exits that are typed as an ORDER: operator-only, before this unit and after
# it. Every other exit is allowed to both roles the gate knows.
OPERATOR_ONLY = frozenset({
    'a plain close', 'a partial close at a limit', 'the cover of a short on another exchange',
    'a sell that crosses the position (its reduction half is the server\'s to split off)',
    'an option sold to close',
})
EVERY_ROLE = frozenset(EXITS) - OPERATOR_ONLY

# Through the SDK stand-in: name -> (the helper call, the SDK capability it reaches,
# the roles it is refused to - before this unit and after it)
AT_THE_SDK = {
    'approve of a closing proposal': (lambda h: h.approve(42), 'approve', frozenset({'proposer'})),
    'to-market of a resting exit': (lambda h: h.cli('to-market 12345'), 'to_market',
                                    frozenset({'proposer', 'approver'})),
}

# Does the tree under test have the change? (The function is the one the change adds.)
AFTER = hasattr(load_helpers()[0], '_child_env')

# The differences between the two trees, by kind, each with the sentence of the
# owner's answer (decision 13, 2026-12-13) or of the question as it was put that
# accepts it.
REFUSED_BY_ITS_ROLE = 'refused where it was sent: the role at the call is a proposer\'s or an approver\'s and forbids it'
REFUSED_UNRECOGNISED = ('refused where it was sent, cancel / close / protect included: the role at the call is not '
                        'one the gate recognises')
SENT = 'sent where it was refused: the role of the load was removed or relaxed'
ACCEPTED = {
    REFUSED_BY_ITS_ROLE: (
        'the answer: "roles are an allow-list checked before the container proxy and forwarded"; the question '
        'as put: "the role forwarded into the container and by the helpers" - a `sell`, a `buy` and an option '
        'order are operator-only to a session that had its role from the start already, `approve` is the '
        'proposer\'s to lose ("proposer really loses approve", "even of a closing proposal") and `to-market` '
        'both roles\' ("both roles lose ... to-market"); the role closes with `close`, which stays'),
    REFUSED_UNRECOGNISED: (
        'the answer: "roles are an allow-list checked before the container proxy and forwarded" - a value that '
        'is on no list is allowed nothing; the question as put: "the role forwarded into the container and by '
        'the helpers", and of such a value: "an unrecognised role every DB-backed command" - what it names as '
        'newly lost, because every other command, `cancel`, `close` and `protect` among them, the gate refuses '
        'a role it does not recognise today (its fail-closed arm; the control cell of this file, and '
        'tests/test_cli_role_surface.py::test_an_unknown_role_is_refused_everything). "cancel, close and '
        'protect stay" is said there of the two roles ("both roles lose ...; cancel, close and protect stay"). '
        'On the base such a session ran every command as the operator, openings and `approve` included. The '
        'helper hands on the role it finds and rewrites none: the refusal names the three roles, and a '
        'corrected variable is judged at the next call'),
    SENT: (
        'the question as put, from the triage: "with the helpers passing the environment as it is at the call, '
        'a role removed or relaxed inside the agent\'s own process after the helper was loaded no longer binds '
        '(in host mode the load-time role still does today)"'),
}


def _refused_to(name: str, judged) -> bool:
    """Does the gate refuse the command to the role that judges it? The gate's
    own rule, the same on both trees: this unit changes none of it."""
    if judged is None:
        return False
    if judged not in RECOGNISED:
        return True                                      # fail-closed: every command, the exits included
    if name in AT_THE_SDK:
        return judged in AT_THE_SDK[name][2]
    return name in OPERATOR_ONLY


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


def _judge(state: str, mode: str, name: str = '', after: bool = AFTER):
    return _judged_as(state, mode, name)[1 if after else 0]


CELLS = [(state, mode) for state in STATES for mode in MODES]


# --------------------------------------------------------------------------- the measurement

def test_every_pair_of_role_kinds_is_a_state_and_there_are_more_than_five_exits():
    assert len(STATES) == len(ROLES) ** 2 == 16 and len(CELLS) == 32
    assert len(EXITS) >= 5 and OPERATOR_ONLY < set(EXITS) and len(EVERY_ROLE) >= 5
    assert set(AS_OPERATOR) == set(EXITS) and TOOK_THE_ENVIRONMENT_AT_THE_CALL_ALREADY < EVERY_ROLE
    assert ROLES['an unrecognised role'] not in RECOGNISED | {None, 'operator'}


def test_the_rule_for_the_judging_role_is_the_table_that_was_measured():
    assert {cell: _judged_as(*cell) for cell in MEASURED} == MEASURED
    # with the change, the role that judges is the role at the call - nothing else
    assert all(_judged_as(state, mode)[1] == STATES[state][1] for state, mode in CELLS)


@pytest.mark.parametrize('state,mode', CELLS)
@pytest.mark.parametrize('name', sorted(EVERY_ROLE))
def test_cancel_close_and_protect_are_refused_only_to_a_role_the_gate_does_not_recognise(name, state, mode):
    """The exits both roles are allowed. Under no role, a proposer's or an
    approver's: the same requests, in order, with every argument. Judged as a value
    the gate does not recognise - on the base when the session had it at the load,
    with the change when it has it at the call - refused whole: nothing is asked of
    trader_service."""
    requests, refused, started = _sent(name, state, mode)
    if _judge(state, mode, name) in RECOGNISED | {None}:
        assert requests == AS_OPERATOR[name] and not refused
    else:
        assert requests == [] and refused
    assert len(started) == 1                             # the helper starts its one command either way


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
    assert len(started) == 1


@pytest.mark.parametrize('state,mode', CELLS)
@pytest.mark.parametrize('name', AT_THE_SDK)
def test_approve_and_to_market_are_judged_by_the_role_this_tree_delivers(name, state, mode):
    """`approve` is the approver's as well as the operator's; `to-market` the
    operator's alone; neither is an unrecognised role's. Reached once or refused
    before the SDK is asked."""
    reached, refused = _reached(name, state, mode)
    if _refused_to(name, _judge(state, mode)):
        assert reached == 0 and refused
    else:
        assert reached == 1 and not refused


def _difference(name: str, state: str, mode: str):
    """The kind of difference between the base and the tip for one command in one
    cell, from the two columns; None when both trees do the same."""
    before, after = _judged_as(state, mode, name)
    was_refused, is_refused = _refused_to(name, before), _refused_to(name, after)
    if was_refused == is_refused:
        return None
    if not is_refused:
        return SENT
    return REFUSED_BY_ITS_ROLE if after in RECOGNISED else REFUSED_UNRECOGNISED


def _cells_that_differ(names) -> dict:
    """(state, mode) -> the kind, for a group of commands the gate treats alike."""
    found = {}
    for state, mode in CELLS:
        kinds = {_difference(name, state, mode) for name in names}
        assert len(kinds) == 1, (state, mode, kinds)     # alike in every cell
        if kinds != {None}:
            found[(state, mode)] = kinds.pop()
    return found


def test_the_only_differences_are_the_ones_the_answer_accepts():
    """Base against tip, from the two columns the measurement above holds each
    tree to: every cell that differs, written out, of a kind ``ACCEPTED`` names."""
    # the liquidation helper took the environment at the call on the base as well
    assert _cells_that_differ(TOOK_THE_ENVIRONMENT_AT_THE_CALL_ALREADY) == {}
    # cancel, cancel-all, close (also of a strategy's holding), close-all-positions typed, protect
    assert _cells_that_differ(EVERY_ROLE - TOOK_THE_ENVIRONMENT_AT_THE_CALL_ALREADY) == {
        ('no role -> an unrecognised role', 'host'): REFUSED_UNRECOGNISED,
        ('no role -> an unrecognised role', 'container'): REFUSED_UNRECOGNISED,
        ('a proposer -> an unrecognised role', 'host'): REFUSED_UNRECOGNISED,
        ('a proposer -> an unrecognised role', 'container'): REFUSED_UNRECOGNISED,
        ('an approver -> an unrecognised role', 'host'): REFUSED_UNRECOGNISED,
        ('an approver -> an unrecognised role', 'container'): REFUSED_UNRECOGNISED,
        ('an unrecognised role -> no role', 'host'): SENT,
        ('an unrecognised role -> a proposer', 'host'): SENT,
        ('an unrecognised role -> a proposer', 'container'): SENT,
        ('an unrecognised role -> an approver', 'host'): SENT,
        ('an unrecognised role -> an approver', 'container'): SENT,
    }
    # the exits typed as an order
    assert _cells_that_differ(OPERATOR_ONLY) == {
        ('no role -> a proposer', 'host'): REFUSED_BY_ITS_ROLE,
        ('no role -> a proposer', 'container'): REFUSED_BY_ITS_ROLE,
        ('no role -> an approver', 'host'): REFUSED_BY_ITS_ROLE,
        ('no role -> an approver', 'container'): REFUSED_BY_ITS_ROLE,
        ('no role -> an unrecognised role', 'host'): REFUSED_UNRECOGNISED,
        ('no role -> an unrecognised role', 'container'): REFUSED_UNRECOGNISED,
        ('a proposer -> no role', 'host'): SENT,
        ('an approver -> no role', 'host'): SENT,
        ('an unrecognised role -> no role', 'host'): SENT,
    }
    # `to-market` is refused to exactly the roles an order is; `approve` is the approver's too
    assert _cells_that_differ(['to-market of a resting exit']) == _cells_that_differ(OPERATOR_ONLY)
    assert _cells_that_differ(['approve of a closing proposal']) == {
        ('no role -> a proposer', 'host'): REFUSED_BY_ITS_ROLE,
        ('no role -> a proposer', 'container'): REFUSED_BY_ITS_ROLE,
        ('an approver -> a proposer', 'host'): REFUSED_BY_ITS_ROLE,
        ('an approver -> a proposer', 'container'): REFUSED_BY_ITS_ROLE,
        ('no role -> an unrecognised role', 'host'): REFUSED_UNRECOGNISED,
        ('no role -> an unrecognised role', 'container'): REFUSED_UNRECOGNISED,
        ('an approver -> an unrecognised role', 'host'): REFUSED_UNRECOGNISED,
        ('an approver -> an unrecognised role', 'container'): REFUSED_UNRECOGNISED,
        ('a proposer -> no role', 'host'): SENT,
        ('a proposer -> an approver', 'host'): SENT,
        ('a proposer -> an approver', 'container'): SENT,
        ('an unrecognised role -> no role', 'host'): SENT,
        ('an unrecognised role -> an approver', 'host'): SENT,
        ('an unrecognised role -> an approver', 'container'): SENT,
    }
    every_kind = {_difference(name, state, mode) for name in [*EXITS, *AT_THE_SDK] for state, mode in CELLS} - {None}
    assert every_kind == set(ACCEPTED) and all(ACCEPTED.values())


def test_an_exit_every_role_keeps_is_refused_by_this_change_only_under_an_unrecognised_role():
    """The one place the change refuses `cancel`, `close` or `protect`: the role at
    the call is not the gate's, and the base did not judge the command as one
    either. A session with no role, a proposer's or an approver's at the call has
    every one of them sent on both trees, whatever it had at the load."""
    through_invoke = EVERY_ROLE - TOOK_THE_ENVIRONMENT_AT_THE_CALL_ALREADY
    newly_refused = {cell for cell, kind in _cells_that_differ(through_invoke).items() if kind != SENT}
    assert newly_refused == {(state, mode) for state, mode in CELLS
                             if STATES[state][1] == ROLES['an unrecognised role']
                             and STATES[state][0] != ROLES['an unrecognised role']}
    assert all(not _refused_to(name, _judged_as(state, mode, name)[1])
               for name in EVERY_ROLE for state, mode in CELLS if STATES[state][1] in RECOGNISED | {None})
    # the control: the value from the start is refused the same on both trees
    assert all(_judged_as('an unrecognised role -> an unrecognised role', mode) == ('propser', 'propser')
               for mode in MODES)


def test_the_table_has_orders_cancels_a_stop_and_a_strategys_close_in_it():
    """The control: the comparison is not between empty lists (but for the
    liquidation helper - BUG-65, the owner's - which places nothing on either tree)."""
    names = {name: [request[0] for request in requests] for name, requests in AS_OPERATOR.items()}
    assert all(names[name].count('place_order_simple') == 1 for name in OPERATOR_ONLY)
    assert names['a cancel'].count('cancel_order') == 1 and names['a cancel of everything'].count('cancel_all') == 1
    assert names['the close command, beside whatever is working'].count('place_order_simple') == 1
    assert names['a strategy\'s holding closed'].count('close_strategy_holding') == 1
    assert 'place_order_simple' not in names['a strategy\'s holding closed']
    assert len(names['a stop put beside the position']) > 1
    assert all(AS_OPERATOR[name] for name in EXITS)      # a refused command's empty list is never the operator's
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
