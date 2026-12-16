"""Exits under the role gate: the differential check of decision 13 (BUG-49, BUG-74), kept.

The role gate became an allow-list, is asked before the container proxy, and the
role travels with a proxied command. This system's first rule is that an exit is
never refusable, and the gate stands at the front door every operator command
passes - `close`, `protect`, `cancel` among them. So what reaches the broker was
MEASURED on the tree before the change (035dc3a8) and on the tree with it, for
the operator, the proposer and the approver, and this file is that measurement
with the orders written down: twenty-two scenarios, each under the three roles.

WHAT WAS COMPARED. Per scenario and role: every order as it crossed the IB
adapter, every cancel, every close handed to a strategy's executor, whether the
command was refused by role policy - and, for the scenarios on a Docker host,
whether the command was handed to the container and as which role.

THE RESULT. For the operator, nothing differs anywhere. For the two restricted
roles nothing differs for `close` (whole, partial, a short's cover, beside the
operator's stop, beside a strategy's stop, of a strategy's holding),
`close-all-positions`, `protect`, `cancel` or `cancel-all` - "cancel/close/protect
stay" - nor for `sell`, which both roles were refused before and are refused now,
nor for the executor's own orders, which do not pass through this gate. Four
scenarios differ, and each difference is one the owner's answer accepts
(``ACCEPTED``): `to-market` of a resting exit is refused to both roles; on a
Docker host `approve` of a closing proposal is refused to the proposer where it
ran in the container as operator, and `strategies disable` / `adopt` to both.
One more thing changes there and refuses nothing: a command its role IS allowed
(`approve` by the approver, `reject` by either) is handed to the container as
before and now runs there AS THAT ROLE, where it ran as operator - the same
table judges it there, and allows it.

HOW TO REPEAT IT. ``AFTER`` is whether the tree under test has the change. Run
this file on a checkout of the base and on the tip: it passes on both, holding
each tree to its own column. A difference that is not in ``ACCEPTED`` fails
``test_the_only_differences_are_the_ones_the_answer_accepts``.

Everything that decides is the production code. On the shell's side the real
``main()`` (the gate before the proxy), parser, dispatcher (the gate again) and
``trader.sdk.MMR``. Behind the RPC seam, for the orders: the real
``TraderServiceApi``, ``Trader``, risk gate, placement chokepoint and reduction
coordination over a broker that records every order and cancel
(``tests/staged_broker.py``, through the ``Floor`` of
tests/test_exits_beside_the_ledger_and_the_portfolio_view.py); for `cancel`,
`cancel-all` and `to-market`, which act on the book of working orders: the real
book, cancel path and ``MMR.to_market`` over ib_async's own order objects (the
``Floor`` of tests/test_to_market_machine.py). Replaced: the transport, the
strategy service (a holding it reports, and the close handed to it, are
recorded), and docker (the harness's stand-in; nothing is started).
"""
from __future__ import annotations

import datetime as dt
from types import SimpleNamespace

import pytest

import test_to_market_machine as to_market_machine
import trader.mmr_cli as cli
from agent_surface_harness import (Docker, RecordingSdk, environment, no_role_from_the_shell,  # noqa: F401 (fixtures)
                                   nothing_leaves_the_process, run_mmr)
from command_harness import sdk_over
from gate_harness import GateClock
from staged_broker import audit, other
from test_exits_beside_the_ledger_and_the_portfolio_view import MKT, STP, Floor, Service
from trader.common.reactivex import SuccessFail

# Does the tree under test have the change? (The function is the one the change adds.)
AFTER = hasattr(cli, '_forwarded_role_args')

ROLES = (None, 'proposer', 'approver')            # None: no MMR_ROLE - the operator
BOTH = frozenset({'proposer', 'approver'})
NOBODY = frozenset()

SCENARIOS: dict = {}

# The differences between the two trees, each with the sentence of the owner's
# answer (decision 13, 2026-12-13) or of the question as it was put that accepts it.
ACCEPTED = {
    'to-market of a resting exit': (
        'the question as put: both roles lose "strategy deploy and undeploy, risk-limit, filter and session '
        'changes, fill annotation and to-market" - the role can `cancel` the order and `close` the position'),
    'docker host: approve of a closing proposal': (
        'the answer: "proposer really loses approve" (the question as put: "even of a closing proposal") - '
        'the proposer closes with `close`'),
    'docker host: strategies disable': (
        'the question as put: on a Docker host both roles lose "strategies enable / disable / reload / adopt '
        '/ resolve-intent" - operator-only off Docker already'),
    'docker host: strategies adopt': (
        'the question as put: on a Docker host both roles lose "strategies enable / disable / reload / adopt '
        '/ resolve-intent" - operator-only off Docker already'),
}


def _refused(results) -> bool:
    return any('Refused by role policy' in result.text for result in results)


# ---------------------------------------------------------------------------
# The two shells
# ---------------------------------------------------------------------------

class _Service(Service):
    """The far side of the RPC, with a strategy service that is not part of the
    stack: who holds what, and the close handed to that executor."""

    def __init__(self, stack):
        super().__init__(stack)
        self.strategy_holdings: list = []
        self.handed: list = []

    def list_strategy_holdings(self, conid=None):
        return [row for row in self.strategy_holdings if conid is None or row['conid'] == conid]

    def close_strategy_holding(self, strategy, conid, reason=''):
        self.handed.append((strategy, conid))
        return SuccessFail.success(obj={'strategy': strategy, 'conid': conid, 'status': 'SUBMITTED',
                                        'order_ids': [], 'detail': ''})


class Shell(Floor):
    """A shell with a role over one real order stack. Setting the scene is the
    operator's (the base class); ``shell`` is the command under test, typed as
    ``role`` and run by the real ``main()``."""

    def __init__(self, tmp_path, monkeypatch, **held):
        super().__init__(tmp_path, monkeypatch, **held)
        self.service = _Service(self.stack)
        self.mmr, self.rpc = sdk_over(self.service)
        self.mmr.connect = lambda probe=False: None          # main() connects and closes the SDK it builds
        self.mmr.close = lambda: None
        self.results: list = []

    def shell(self, role, *words):
        self.results.append(run_mmr(list(words), self.mmr, environ={'MMR_ROLE': role}))

    def outcome(self) -> dict:
        return {'sent': self.sent(), 'cancels': list(self.broker.cancels), 'handed': list(self.service.handed),
                'refused': _refused(self.results)}


class BookShell:
    """A shell with a role over the real book of working orders: 100 AMD held, and
    whatever the scene rests at the broker (order ids from 11). ``converting``
    names the order a `to-market` is about: the broker confirms its cancel at the
    SDK's next read, as it does about 0.3 s after the request."""

    def __init__(self, tmp_path=None, monkeypatch=None):
        self.floor = to_market_machine.Floor(positions={to_market_machine.AMD.conId: 100})
        self.floor.cancel_all = self.floor.api.cancel_all            # the production endpoint
        self.floor.mmr.connect = lambda probe=False: None
        self.floor.mmr.close = lambda: None
        self.rest = self.floor.rest
        self.results: list = []

    def shell(self, role, *words, converting=None):
        floor = self.floor
        floor._target, floor._before_cancel = converting, None
        floor._arming, floor._arming_script = converting is not None, [('end', 'Cancelled', 'reported')]
        floor._script, floor.unreadable = None, False
        try:
            with to_market_machine._sdk_clock():
                self.results.append(run_mmr(list(words), floor.mmr, environ={'MMR_ROLE': role}))
        finally:
            floor._arming, floor._script, floor._before_cancel = False, None, None

    def outcome(self) -> dict:
        placed = [(order.contract.symbol, order.side, float(order.total), order.order_type)
                  for _replaced, order in self.floor.replacements]
        return {'sent': placed, 'cancels': list(self.floor.cancel_requests), 'handed': [],
                'refused': _refused(self.results)}

    def close(self):
        pass


def scenario(name, typed=None, *, sent=(), cancels=(), handed=(), kept=(), refused_before=NOBODY,
             refused_after=NOBODY, shell=Shell, **held):
    """One scenario: the decorated function sets the scene as the operator, then
    ``typed`` is the command a shell with the role runs (None: the scene itself is
    what happens, in a process whose environment has the role).

    ``sent`` / ``cancels`` / ``handed``: what reaches the broker (and a strategy's
    executor) when the command is allowed, the scene's own orders included.
    ``kept``: the scene's orders - all that the broker has seen when the command is
    refused. ``refused_before`` / ``refused_after``: the roles the gate refuses the
    command, on the tree before the change and on the tree with it."""
    def register(scene):
        assert name not in SCENARIOS, name
        SCENARIOS[name] = SimpleNamespace(
            scene=scene, typed=typed, shell=shell, held=held, sent=list(sent), cancels=list(cancels),
            handed=list(handed), kept=list(kept), refused_before=frozenset(refused_before),
            refused_after=frozenset(refused_after))
        return scene
    return register


# ---------------------------------------------------------------------------
# E1 - the de-riskers both roles keep: "cancel/close/protect stay"
# ---------------------------------------------------------------------------

@scenario('a plain close', ('close', 'AUDIT', '--yes'), held=100, sent=[MKT('AUDIT', 'SELL', 100)])
def _(floor):
    pass


@scenario('a plain close, by the alias', ('c', 'AUDIT', '--yes'), held=100, sent=[MKT('AUDIT', 'SELL', 100)])
def _(floor):
    pass


@scenario('a partial close', ('close', 'AUDIT', '--quantity', '40', '--yes'), held=100,
          sent=[MKT('AUDIT', 'SELL', 40)])
def _(floor):
    pass


@scenario('the cover of a short', ('close', 'OTHER', '--yes'), other_held=-40, sent=[MKT('OTHER', 'BUY', 40)])
def _(floor):
    pass


@scenario('a close beside a working stop of the operator\'s - the stop is displaced', ('close', 'AUDIT', '--yes'),
          held=100, kept=[STP('AUDIT', 100, 8.25)], cancels=[1],
          sent=[STP('AUDIT', 100, 8.25), MKT('AUDIT', 'SELL', 100)])
def _(floor):
    floor.stop(audit(), 100, 8.25)


@scenario('a close beside a strategy\'s stop - deferred, the stop left working', ('close', 'AUDIT', '--yes'),
          held=100, kept=[STP('AUDIT', 100, 8.25, 'orb_audit')], sent=[STP('AUDIT', 100, 8.25, 'orb_audit')])
def _(floor):
    floor.stop(audit(), 100, 8.25, order_ref='orb_audit')


@scenario('a close of a strategy\'s holding - handed to its executor', ('close', 'AUDIT', '--yes'), held=100,
          handed=[('orb_audit', 100)])
def _(floor):
    floor.service.strategy_holdings = [{'strategy': 'orb_audit', 'conid': 100, 'quantity': 100.0}]


@scenario('close-all-positions - the stop is cancelled, the long is sold, the short is covered',
          ('close-all-positions', '--yes'), held=100, other_held=-40, kept=[STP('AUDIT', 100, 8.25)], cancels=[1],
          sent=[STP('AUDIT', 100, 8.25), MKT('AUDIT', 'SELL', 100), MKT('OTHER', 'BUY', 40)])
def _(floor):
    floor.stop(audit(), 100, 8.25)


@scenario('protect - a stop is placed under the position', ('protect', 'AUDIT', '--stop', '8.25'), held=100,
          sent=[STP('AUDIT', 100, 8.25)])
def _(floor):
    pass


@scenario('protect beside a working stop - the stop is replaced', ('protect', 'AUDIT', '--stop', '9.0'), held=100,
          kept=[STP('AUDIT', 100, 8.25)], cancels=[1], sent=[STP('AUDIT', 100, 8.25), STP('AUDIT', 100, 9.0)])
def _(floor):
    floor.stop(audit(), 100, 8.25)


@scenario('cancel of a working stop', ('cancel', '11'), shell=BookShell, cancels=[11])
def _(book):
    assert book.rest('SELL', 100, order_type='STP').order_id == 11


@scenario('cancel-all - a resting exit and a stop', ('cancel-all',), shell=BookShell, cancels=[11, 12])
def _(book):
    book.rest('SELL', 60)
    book.rest('SELL', 40, order_type='STP')


# ---------------------------------------------------------------------------
# `sell`: refused to both roles before the change and with it (it can open)
# ---------------------------------------------------------------------------

@scenario('a partial close typed as a sell', ('sell', 'AUDIT', '--market', '--quantity', '40'), held=100,
          sent=[MKT('AUDIT', 'SELL', 40)], refused_before=BOTH, refused_after=BOTH)
def _(floor):
    pass


@scenario('a sell through zero - the reduction, then the opening half',
          ('sell', 'AUDIT', '--market', '--quantity', '150'), held=100,
          sent=[MKT('AUDIT', 'SELL', 100), MKT('AUDIT', 'SELL', 50)], refused_before=BOTH, refused_after=BOTH)
def _(floor):
    pass


# ---------------------------------------------------------------------------
# E5 - the services do not pass through this gate
# ---------------------------------------------------------------------------

@scenario('a strategy\'s close, placed by its executor in a process that has a role',
          sent=[MKT('AUDIT', 'BUY', 100, 'orb_audit'), MKT('AUDIT', 'SELL', 100, 'orb_audit')])
def _(floor):
    floor.expressive(audit(), 'BUY', 100, owner='orb_audit', client_intent_id='open:orb_audit:100:1')
    floor.fill_everything()
    floor.expressive(audit(), 'SELL', 100, owner='orb_audit', client_intent_id='close:orb_audit:100:1')


@scenario('an emergency close and a resize trim, in a process that has a role', held=100, other_held=40,
          sent=[MKT('AUDIT', 'SELL', 100, 'orb_audit'), MKT('OTHER', 'SELL', 15, '')])
def _(floor):
    floor.api_call('emergency_close_position', 100, 100.0, 'orb_audit', 'emergency:probe')
    floor.api_call('resize_position', other(), 25)


# ---------------------------------------------------------------------------
# E3 - to-market of a resting exit: refused to both roles (accepted)
# ---------------------------------------------------------------------------

@scenario('to-market of a resting exit', ('to-market', '11'), shell=BookShell, cancels=[11],
          sent=[('AMD', 'SELL', 100.0, 'MKT')], refused_after=BOTH)
def _(book):
    resting = book.rest('SELL', 100)                                  # a sell limit over the 100 held
    assert resting.order_id == 11
    return {'converting': resting}


# ---------------------------------------------------------------------------
# The check, role by role
# ---------------------------------------------------------------------------

def _observe(name, role, tmp_path, monkeypatch) -> dict:
    GateClock(dt.datetime(2026, 12, 8, 10, 30)).install(monkeypatch)        # one trading day, whatever the wall clock
    case = SCENARIOS[name]
    floor = case.shell(tmp_path, monkeypatch, **case.held)
    try:
        if case.typed is None:
            with environment(MMR_ROLE=role):
                case.scene(floor)
        else:
            floor.shell(role, *case.typed, **(case.scene(floor) or {}))
        return floor.outcome()
    finally:
        floor.close()


def _expected(case, role) -> dict:
    refused = role in (case.refused_after if AFTER else case.refused_before)
    if refused:
        return {'sent': case.kept, 'cancels': [], 'handed': [], 'refused': True}
    return {'sent': case.sent, 'cancels': case.cancels, 'handed': case.handed, 'refused': False}


@pytest.mark.parametrize('role', ROLES, ids=lambda role: role or 'operator')
@pytest.mark.parametrize('name', list(SCENARIOS))
def test_what_reaches_the_broker_under_each_role(name, role, tmp_path, monkeypatch, capsys):
    outcome = _observe(name, role, tmp_path, monkeypatch)
    capsys.readouterr()
    assert outcome == _expected(SCENARIOS[name], role)


# ---------------------------------------------------------------------------
# E2 / E4 - on a Docker host: what is handed to the container, and as whom
# ---------------------------------------------------------------------------

CONTAINER = 'mmr-mmr-1'

# (argv, the roles refused on the host before the change, with it). Before the
# change NOTHING was refused there: the command left for the container first.
ON_A_DOCKER_HOST = {
    'docker host: approve of a closing proposal': (['approve', '3'], NOBODY, frozenset({'proposer'})),
    'docker host: strategies disable': (['strategies', 'disable', 'orb_audit'], NOBODY, BOTH),
    'docker host: strategies adopt': (['strategies', 'adopt', 'orb_audit', '100', '--attest'], NOBODY, BOTH),
    # Retiring a proposal stays with both roles, there as here.
    'docker host: reject of a proposal': (['reject', '3', '--reason', 'changed thesis'], NOBODY, NOBODY),
    # Not proxied at all: an order command stays on the host, where the gate always was.
    'docker host: close': (['close', 'AUDIT', '--yes'], NOBODY, NOBODY),
}
STAYS_ON_THE_HOST = {'docker host: close'}


def _role_delivered(exec_argv: list, client_role) -> str:
    """The role the in-container CLI has: docker's `-e MMR_ROLE` copies the client's."""
    options = exec_argv[2:exec_argv.index(CONTAINER)]
    named = any(flag == '-e' and value == 'MMR_ROLE' for flag, value in zip(options, options[1:]))
    return ((client_role if named else None) or 'operator').strip().lower()


@pytest.fixture
def docker_host(tmp_path, monkeypatch):
    """A Docker install: trader.yaml names a DuckDB file whose live copy is in the
    container volume (the marker beside it), docker installed, the container up."""
    from trader import container as container_module
    data = tmp_path / 'data'
    data.mkdir()
    (data / '.db_in_container_volume').write_text('marker')
    config = {'duckdb_path': str(data / 'mmr.duckdb')}
    monkeypatch.setattr(container_module.Container, 'instance',
                        classmethod(lambda cls: SimpleNamespace(config=lambda: config)))
    handlers: list = []
    for name in dir(cli):
        if name.startswith('_handle_') and callable(getattr(cli, name)):
            monkeypatch.setattr(cli, name, lambda *a, _name=name, **k: handlers.append(_name))
    return SimpleNamespace(docker=Docker(), sdk=RecordingSdk(), handlers=handlers)


@pytest.mark.parametrize('role', ROLES, ids=lambda role: role or 'operator')
@pytest.mark.parametrize('name', list(ON_A_DOCKER_HOST))
def test_what_is_handed_to_the_container_under_each_role(docker_host, name, role):
    argv, refused_before, refused_after = ON_A_DOCKER_HOST[name]
    result = run_mmr(argv, docker_host.sdk, docker=docker_host.docker,
                     environ={'MMR_ROLE': role, 'MMR_NO_CONTAINER_PROXY': None})
    if name in STAYS_ON_THE_HOST:
        assert docker_host.docker.execs == [] and 'Refused by role policy' not in result.text
        assert docker_host.handlers == ['_handle_close']                   # the command was acted on, here
        return
    assert docker_host.handlers == [] and docker_host.sdk.acted == []      # nothing runs on the host itself
    if role in (refused_after if AFTER else refused_before):
        assert docker_host.docker.execs == [] and 'Refused by role policy' in result.text
        return
    (exec_argv, client_role), = docker_host.docker.execs
    assert exec_argv[exec_argv.index('mmr', exec_argv.index(CONTAINER)) + 1:] == argv
    # Before the change the container's CLI had no role: every command ran there as
    # operator. With it, the command runs there as the role the shell has.
    assert _role_delivered(exec_argv, client_role) == ((role or 'operator') if AFTER else 'operator')


# ---------------------------------------------------------------------------
# The differential, stated
# ---------------------------------------------------------------------------

def _differences() -> dict:
    """scenario -> the roles for which the two trees differ in what reaches the broker."""
    differing = {name: case.refused_after ^ case.refused_before for name, case in SCENARIOS.items()}
    differing.update({name: after ^ before for name, (_argv, before, after) in ON_A_DOCKER_HOST.items()})
    return {name: roles for name, roles in differing.items() if roles}


def test_the_only_differences_are_the_ones_the_answer_accepts():
    differences = _differences()
    assert set(differences) == set(ACCEPTED)
    assert all(sentence.strip() for sentence in ACCEPTED.values())
    # no difference touches the operator, and none ALLOWS a role what it was refused
    assert all(None not in roles for roles in differences.values())
    for name, case in SCENARIOS.items():
        assert case.refused_before <= case.refused_after, name
        assert None not in case.refused_after, name
    for name, (_argv, before, after) in ON_A_DOCKER_HOST.items():
        assert before <= after and None not in after, name


DE_RISKERS = {'close', 'c', 'close-all-positions', 'protect', 'cancel', 'cancel-all'}


def test_the_de_riskers_differ_for_nobody():
    """E1 by name: every scenario whose command is `close`, `c`, `close-all-positions`,
    `protect`, `cancel` or `cancel-all` is refused to no role on either tree."""
    de_riskers = [name for name, case in SCENARIOS.items() if case.typed and case.typed[0] in DE_RISKERS]
    assert len(de_riskers) == 12
    assert {SCENARIOS[name].typed[0] for name in de_riskers} == DE_RISKERS
    for name in de_riskers:
        assert SCENARIOS[name].refused_before == SCENARIOS[name].refused_after == NOBODY, name
    assert ON_A_DOCKER_HOST['docker host: close'][1:] == (NOBODY, NOBODY)


def test_the_set_is_the_one_that_was_compared():
    """17 scenarios on the real order stack and its book and 5 on a Docker host, each
    under three roles: the size of the comparison the module docstring reports."""
    assert len(SCENARIOS) == 17 and len(ON_A_DOCKER_HOST) == 5 and len(ROLES) == 3
    assert sum(len(case.sent) for case in SCENARIOS.values()) == 21
    assert sum(len(case.cancels) for case in SCENARIOS.values()) == 7
    assert sum(len(case.handed) for case in SCENARIOS.values()) == 1
