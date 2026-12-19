"""The approver key, hop by hop.

The server-side notional tier (``approver_required_above_usd``) lets an
exposure-increasing order above the threshold through only when the request
carries the operator's out-of-band key. The tier itself is tested where it
lives (``tests/test_approver_tier.py``, ``tests/invariants/test_gate_
properties.py``). Until this file, no test carried a NON-EMPTY key through any
hop that delivers it, so every hop could be deleted:

    mmr approve N --approver-key K      (mmr_cli._handle_approve / _approve_one)
      -> MMR.approve(approver_key=K)    (explicit argument, else the process env)
      -> place_expressive_order(approver_key=...)   over RPC
      -> Trader.enforce_approver_tier   compares with Trader.approver_key,
                                        which Trader.__init__ takes from the
                                        process env, else from trader.yaml.

The other direction matters as much: only a deliberate approver may carry the
key. ``MMR.approve`` falls back to the PROCESS environment when it is given no
key, and the AutoExecutor and the dashboard give it none - so in a process
whose environment holds ``MMR_APPROVER_KEY`` (start_services.sh exports
~/.config/mmr/secrets.env to every service it launches) a strategy's own
approval is a keyed approval. That is BUG-29, pinned here ``xfail(strict)``
three ways: the two call sites structurally, and the harm end to end through
the real AutoExecutor, SDK, RPC API and tier.
"""
from __future__ import annotations

import ast
import datetime as dt
import functools
import itertools
import json
import pathlib

import pytest

from approve_pipeline_fakes import AMD, BHP, BHP_ADR, NVDA, SHOP, RecordingRpc, backdate, make_sdk, sent
from test_auto_executor import _freeze_clock, native_submit_owner  # noqa: F401  (fixtures)
from test_sdk_submission_receipt_persistence import _receipt_proposal, receipt_owner  # noqa: F401  (fixture)

REPO = pathlib.Path(__file__).resolve().parent.parent
ENV = 'MMR_APPROVER_KEY'
OPERATOR_KEY = 'k3y-typed-by-the-operator'
ENV_KEY = 'k3y-from-the-environment'
SERVER_KEY = 'k3y-the-server-expects'


def _set_env(monkeypatch, value):
    if value is None:
        monkeypatch.delenv(ENV, raising=False)
    else:
        monkeypatch.setenv(ENV, value)


# --------------------------------------------------------------------------
# MMR.approve -> the RPC request
# --------------------------------------------------------------------------

_EXPLICIT = [None, '', OPERATOR_KEY]
_ENVIRONMENT = [None, '', ENV_KEY]


@pytest.mark.parametrize('explicit, environment', list(itertools.product(_EXPLICIT, _ENVIRONMENT)))
def test_the_key_on_the_wire_is_the_explicit_one_else_the_environments_else_empty(
        tmp_duckdb_path, monkeypatch, explicit, environment):
    """All nine combinations of (explicit argument, process environment). The
    explicit argument wins whenever one is given - INCLUDING an explicit empty
    string, which is how a caller says "this approval carries no key"."""
    _set_env(monkeypatch, environment)
    rpc = RecordingRpc()
    sdk = make_sdk(tmp_duckdb_path, rpc)
    proposal_id, _, _ = sdk.propose('BHP', 'BUY', quantity=40.0, **BHP.hints)

    reply = sdk.approve(proposal_id) if explicit is None else sdk.approve(proposal_id, approver_key=explicit)

    assert reply.is_success(), reply.error
    (request,) = sent(rpc)
    expected = explicit if explicit is not None else (environment or '')
    assert request['approver_key'] == expected
    assert isinstance(request['approver_key'], str)


@pytest.mark.parametrize('outcome', ['placed', 'refused', 'reply lost'])
@pytest.mark.parametrize('source', ['explicit', 'environment'])
def test_the_key_is_never_written_to_the_proposal_store(tmp_duckdb_path, monkeypatch, outcome, source):
    """The proposal store is a surface the proposer reads (`mmr proposals
    show`): whatever happens to the approval, the key is not in the row."""
    key = OPERATOR_KEY if source == 'explicit' else ENV_KEY
    _set_env(monkeypatch, ENV_KEY if source == 'environment' else None)
    rpc = RecordingRpc()
    sdk = make_sdk(tmp_duckdb_path, rpc)
    proposal_id, _, _ = sdk.propose('SHOP', 'BUY', quantity=12.0, **SHOP.hints,
                                    metadata={'strategy': 'llm', 'note': 'momentum'})
    if outcome == 'refused':
        rpc.trader.refusal = 'approver key missing or incorrect'
    elif outcome == 'reply lost':
        rpc.lose_replies.append(TimeoutError('no reply within the RPC timeout'))

    sdk.approve(proposal_id, **({'approver_key': key} if source == 'explicit' else {}))

    assert sent(rpc)[0]['approver_key'] == key
    row = sdk._proposal_store().db.execute(
        'SELECT * FROM trade_proposals WHERE id = ?', [proposal_id], fetch='one')
    assert key not in json.dumps([str(column) for column in row])
    assert key not in json.dumps(sdk.proposal_detail(proposal_id), default=str)


def test_a_resume_sends_the_key_given_to_the_resume_not_a_remembered_one(tmp_duckdb_path, monkeypatch):
    """The key authorizes an ATTEMPT; nothing about it is persisted with the
    payload. A resume without a key carries none."""
    _set_env(monkeypatch, None)
    rpc = RecordingRpc()
    sdk = make_sdk(tmp_duckdb_path, rpc)
    proposal_id, _, _ = sdk.propose('NVDA', 'SELL', quantity=7.0, **NVDA.hints)
    rpc.faults['place_expressive_order'] = TimeoutError('no reply within the RPC timeout')
    sdk.approve(proposal_id, approver_key=OPERATOR_KEY)
    rpc.faults.clear()

    assert sdk.approve(proposal_id, resume=True).is_success()

    assert [request['approver_key'] for request in sent(rpc)] == [OPERATOR_KEY, '']


@pytest.mark.parametrize('explicit, environment, expected', [
    (OPERATOR_KEY, None, OPERATOR_KEY),
    (OPERATOR_KEY, ENV_KEY, OPERATOR_KEY),
    (None, ENV_KEY, ENV_KEY),
    ('', ENV_KEY, ''),
], ids=['explicit', 'explicit over the environment', 'the environment', 'explicitly none'])
def test_a_resume_carries_the_key_it_is_given_like_a_first_attempt(
        tmp_duckdb_path, monkeypatch, explicit, environment, expected):
    """The other half: the retry of an approval above the threshold needs the
    key as much as the first attempt did, and gets it by the same rule - the
    explicit argument, else the process environment, else none. Being a resume
    changes nothing about which key leaves."""
    _set_env(monkeypatch, None)
    rpc = RecordingRpc()
    sdk = make_sdk(tmp_duckdb_path, rpc)
    proposal_id, _, _ = sdk.propose('BHP', 'BUY', quantity=40.0, **BHP.hints)
    rpc.faults['place_expressive_order'] = TimeoutError('no reply within the RPC timeout')
    sdk.approve(proposal_id, approver_key='the-first-attempts-key')
    rpc.faults.clear()
    _set_env(monkeypatch, environment)

    resumed = (sdk.approve(proposal_id, resume=True) if explicit is None
               else sdk.approve(proposal_id, approver_key=explicit, resume=True))

    assert resumed.is_success(), resumed.error
    assert [request['approver_key'] for request in sent(rpc)] == ['the-first-attempts-key', expected]


# --------------------------------------------------------------------------
# The whole way: SDK -> RPC API -> the real tier
# --------------------------------------------------------------------------
# `receipt_owner` is the existing native fixture: a real SDK approval over the
# real TraderServiceApi and the coordinated Trader of the review harness (real
# splitter, risk gate, journals; a fake broker transport). Its stock trades at
# 10.00 and the account holds 2 shares, so BUY 100 is an opening worth 1,000.

def _with_the_tier(ctx, threshold=500.0):
    ctx.server.approver_required_above_usd = threshold
    ctx.server.approver_key = SERVER_KEY
    return ctx


def _placed(ctx):
    return [(trade.order.action, float(trade.order.totalQuantity)) for trade in ctx.server.placed]


@pytest.mark.parametrize('supplied, placed', [
    (SERVER_KEY, True),
    (SERVER_KEY + ' ', False),
    (SERVER_KEY[:-1], False),
    ('', False),
    (None, False),
], ids=['the key', 'padded', 'truncated', 'empty', 'no argument'])
def test_an_open_above_the_threshold_is_placed_only_with_the_servers_key(
        receipt_owner, monkeypatch, supplied, placed):
    """BUY 100 at 10.00 = 1,000 against a 500 threshold: through the real SDK,
    RPC API and tier, only the server's own key gets the order placed."""
    _set_env(monkeypatch, None)
    ctx = _with_the_tier(receipt_owner)
    proposal_id = _receipt_proposal(ctx, action='BUY', quantity=100)

    reply = (ctx.sdk.approve(proposal_id) if supplied is None
             else ctx.sdk.approve(proposal_id, approver_key=supplied))

    assert reply.is_success() is placed, reply.error
    assert _placed(ctx) == ([('BUY', 100.0)] if placed else [])
    assert ctx.calls[0]['approver_key'] == (supplied or '')
    assert ctx.proposals.get(proposal_id).status == ('EXECUTED' if placed else 'FAILED')
    if not placed:
        assert reply.not_submitted is True and 'approver' in str(reply.error).lower()


def test_the_environment_key_is_what_a_keyless_approval_carries(receipt_owner, monkeypatch):
    """The documented fallback (`--approver-key` help: "falls back to
    MMR_APPROVER_KEY env"): an approval given no argument, in a process whose
    environment holds the server's key, passes the real tier."""
    _set_env(monkeypatch, SERVER_KEY)
    ctx = _with_the_tier(receipt_owner)
    proposal_id = _receipt_proposal(ctx, action='BUY', quantity=100)

    assert ctx.sdk.approve(proposal_id).is_success()
    assert _placed(ctx) == [('BUY', 100.0)] and ctx.calls[0]['approver_key'] == SERVER_KEY


def test_below_the_threshold_no_key_is_needed(receipt_owner, monkeypatch):
    _set_env(monkeypatch, None)
    ctx = _with_the_tier(receipt_owner)
    proposal_id = _receipt_proposal(ctx, action='BUY', quantity=49)       # 490 < 500

    assert ctx.sdk.approve(proposal_id).is_success()
    assert _placed(ctx) == [('BUY', 49.0)] and ctx.calls[0]['approver_key'] == ''


def test_an_exit_above_the_threshold_needs_no_key(receipt_owner, monkeypatch):
    """The tier gates OPENS: selling the 2 shares held is never asked for a key,
    however low the threshold."""
    _set_env(monkeypatch, None)
    ctx = _with_the_tier(receipt_owner, threshold=1.0)
    proposal_id = _receipt_proposal(ctx, action='SELL', quantity=2)

    assert ctx.sdk.approve(proposal_id).is_success()
    assert _placed(ctx) == [('SELL', 2.0)]


# --------------------------------------------------------------------------
# mmr approve --approver-key
# --------------------------------------------------------------------------

def _cli(argv):
    from trader import mmr_cli as cli
    return cli, cli.build_parser().parse_args(argv)


def test_cli_approver_key_reaches_the_rpc_request(tmp_duckdb_path, monkeypatch):
    _set_env(monkeypatch, ENV_KEY)                      # the typed key must win over it
    rpc = RecordingRpc()
    sdk = make_sdk(tmp_duckdb_path, rpc)
    proposal_id, _, _ = sdk.propose('BHP', 'SELL', quantity=15.0, **BHP_ADR.hints)
    cli, args = _cli(['approve', str(proposal_id), '--approver-key', OPERATOR_KEY])

    cli._handle_approve(sdk, args)

    (request,) = sent(rpc)
    assert request['approver_key'] == OPERATOR_KEY and request['proposal_id'] == proposal_id
    assert sdk._proposal_store().get(proposal_id).status == 'EXECUTED'


def test_cli_approve_all_carries_the_key_on_every_approval(tmp_duckdb_path, monkeypatch):
    _set_env(monkeypatch, None)
    rpc = RecordingRpc()
    sdk = make_sdk(tmp_duckdb_path, rpc)
    ids = [sdk.propose(i.symbol, 'BUY', quantity=3.0, **i.hints)[0] for i in (AMD, BHP, SHOP)]
    cli, args = _cli(['approve', '--all', '--approver-key', OPERATOR_KEY])

    cli._handle_approve(sdk, args)

    assert sorted(request['proposal_id'] for request in sent(rpc)) == ids
    assert {request['approver_key'] for request in sent(rpc)} == {OPERATOR_KEY}


@pytest.mark.parametrize('environment, expected', [(None, ''), (ENV_KEY, ENV_KEY)])
def test_cli_without_the_flag_passes_no_key_of_its_own(tmp_duckdb_path, monkeypatch, environment, expected):
    _set_env(monkeypatch, environment)
    rpc = RecordingRpc()
    sdk = make_sdk(tmp_duckdb_path, rpc)
    proposal_id, _, _ = sdk.propose('NVDA', 'BUY', quantity=2.0, **NVDA.hints)
    cli, args = _cli(['approve', str(proposal_id)])
    assert args.approver_key is None

    cli._handle_approve(sdk, args)

    assert sent(rpc)[0]['approver_key'] == expected


def test_cli_reports_a_tier_refusal_and_places_nothing(receipt_owner, monkeypatch, capsys):
    _set_env(monkeypatch, None)
    ctx = _with_the_tier(receipt_owner)
    proposal_id = _receipt_proposal(ctx, action='BUY', quantity=100)
    cli, args = _cli(['approve', str(proposal_id), '--approver-key', 'not-the-key'])

    cli._handle_approve(ctx.sdk, args)

    assert ctx.server.placed == [] and ctx.calls[0]['approver_key'] == 'not-the-key'
    assert 'failed' in capsys.readouterr().out.lower()
    assert ctx.proposals.get(proposal_id).status == 'FAILED'


def test_cli_with_the_servers_key_places_the_order(receipt_owner, monkeypatch):
    _set_env(monkeypatch, None)
    ctx = _with_the_tier(receipt_owner)
    proposal_id = _receipt_proposal(ctx, action='BUY', quantity=100)
    cli, args = _cli(['approve', str(proposal_id), '--approver-key', SERVER_KEY])

    cli._handle_approve(ctx.sdk, args)

    assert _placed(ctx) == [('BUY', 100.0)]
    assert ctx.proposals.get(proposal_id).status == 'EXECUTED'


# --------------------------------------------------------------------------
# The key the server expects: Trader.__init__
# --------------------------------------------------------------------------

def _construct_trader(tmp_path, **overrides):
    from trader.trading.trading_runtime import Trader
    arguments = dict(
        ib_server_address='127.0.0.1', ib_server_port=7497, trading_runtime_ib_client_id=5,
        ib_account='DU_KEY_TEST', duckdb_path=str(tmp_path / 'trader.duckdb'), universe_library='Universes',
        zmq_pubsub_server_address='tcp://127.0.0.1', zmq_pubsub_server_port=42002,
        zmq_rpc_server_address='tcp://127.0.0.1', zmq_rpc_server_port=42001,
        zmq_strategy_rpc_server_address='tcp://127.0.0.1', zmq_strategy_rpc_server_port=42005,
        zmq_messagebus_server_address='tcp://127.0.0.1', zmq_messagebus_server_port=42006,
        paper_trading=True, approver_required_above_usd=5_000.0)
    arguments.update(overrides)
    return Trader(**arguments)


_YAML = ['', 'k3y-in-trader-yaml']


@pytest.mark.parametrize('environment, yaml_key', list(itertools.product(_ENVIRONMENT, _YAML)))
def test_the_servers_key_is_the_environments_when_set_else_the_configured_one(
        tmp_path, monkeypatch, environment, yaml_key):
    """All six combinations through the real constructor. The process
    environment wins whenever the variable is SET - an empty value included,
    which therefore switches a YAML key off rather than falling back to it
    (and with no key the tier refuses every open above the threshold)."""
    _set_env(monkeypatch, environment)

    trader = _construct_trader(tmp_path, approver_key=yaml_key)

    assert trader.approver_key == (environment if environment is not None else yaml_key)
    assert trader.approver_required_above_usd == 5_000.0


def test_the_servers_key_precedence_holds_when_the_service_is_built_from_trader_yaml(
        tmp_path, monkeypatch, test_config_file):
    """The way trader_service builds it: ``Container.resolve(Trader)`` from a
    trader.yaml that carries ``approver_key``. The environment still wins."""
    from trader.container import Container
    from trader.trading.trading_runtime import Trader
    config = pathlib.Path(test_config_file)
    config.write_text(config.read_text() + 'approver_key: k3y-in-trader-yaml\n'
                                           'approver_required_above_usd: 5000\n')
    monkeypatch.delenv('TRADER_CONFIG', raising=False)
    monkeypatch.delenv('APPROVER_KEY', raising=False)

    _set_env(monkeypatch, None)
    from_yaml = Container(str(config)).resolve(Trader)
    _set_env(monkeypatch, ENV_KEY)
    from_env = Container(str(config)).resolve(Trader)

    assert (from_yaml.approver_key, from_env.approver_key) == ('k3y-in-trader-yaml', ENV_KEY)
    assert from_yaml.approver_required_above_usd == from_env.approver_required_above_usd == 5000.0


def test_a_malformed_proposal_ttl_refuses_to_construct_the_trader(tmp_path, monkeypatch):
    """The constructor line beside the key: a typo in ``proposal_ttl_hours``
    must not silently disable proposal expiry."""
    _set_env(monkeypatch, None)
    assert _construct_trader(tmp_path, proposal_ttl_hours=6).proposal_ttl.total_seconds() == 6 * 3600
    assert _construct_trader(tmp_path, proposal_ttl_hours=0).proposal_ttl is None
    for bad in ('soon', float('nan'), True):
        with pytest.raises(ValueError):
            _construct_trader(tmp_path, proposal_ttl_hours=bad)


def test_a_trader_built_without_a_proposal_ttl_has_the_24_hour_one(tmp_path, monkeypatch):
    """The other end of that constructor line: no ``proposal_ttl_hours`` at
    all - what an installation whose trader.yaml predates the setting hands
    the constructor. The answer is the documented default of 24 hours, not
    "expiry disabled".

    And it is held where the server uses it: the pulse's sweep expires a
    PENDING proposal thirty hours old and reports a claim of that age; at
    twenty hours it touches neither."""
    from trader.data.proposal_store import ProposalStore
    from trader.trading.proposal import ExecutionSpec, TradeProposal
    _set_env(monkeypatch, None)

    trader = _construct_trader(tmp_path)

    assert trader.proposal_ttl == dt.timedelta(hours=24)
    store = ProposalStore(trader.duckdb_path)

    def a_row(instrument, hours_old, claimed=False):
        proposal_id = store.add(TradeProposal(symbol=instrument.symbol, action='BUY', quantity=40.0,
                                              execution=ExecutionSpec(), metadata={'con_id': instrument.con_id}))
        if claimed:
            assert store.try_transition(proposal_id, 'PENDING', 'APPROVED')
        backdate(store, proposal_id, dt.timedelta(hours=hours_old))
        return proposal_id

    old, young = a_row(BHP, 30), a_row(SHOP, 20)
    old_claim, young_claim = a_row(NVDA, 30, claimed=True), a_row(AMD, 20, claimed=True)

    assert trader.sweep_stale_proposals() == {'expired': [old], 'stale_approved': [old_claim]}
    assert [store.get(proposal_id).status for proposal_id in (old, young, old_claim, young_claim)] == [
        'EXPIRED', 'PENDING', 'APPROVED', 'APPROVED']


def test_a_trader_resolved_from_a_trader_yaml_without_the_key_has_the_24_hour_ttl(
        monkeypatch, test_config_file):
    """The way trader_service builds it: ``Container.resolve(Trader)``. From a
    trader.yaml with no ``proposal_ttl_hours`` line, and from one where the
    line is there with nothing after the colon, the server's TTL is 24 hours;
    a number on the line is that number."""
    from trader.container import Container
    from trader.trading.trading_runtime import Trader
    config = pathlib.Path(test_config_file)
    assert 'proposal_ttl' not in config.read_text(), 'the scenario: the file predates the setting'
    for name in ('TRADER_CONFIG', 'PROPOSAL_TTL_HOURS'):
        monkeypatch.delenv(name, raising=False)
    _set_env(monkeypatch, None)

    without_the_key = Container(str(config)).resolve(Trader)
    config.write_text(config.read_text() + 'proposal_ttl_hours:\n')
    with_the_key_left_empty = Container(str(config)).resolve(Trader)
    config.write_text(config.read_text().replace('proposal_ttl_hours:\n', 'proposal_ttl_hours: 6\n'))
    with_six_hours = Container(str(config)).resolve(Trader)

    assert without_the_key.proposal_ttl == dt.timedelta(hours=24)
    assert with_the_key_left_empty.proposal_ttl == dt.timedelta(hours=24)
    assert with_six_hours.proposal_ttl == dt.timedelta(hours=6)


def _proposals_thirty_and_twenty_hours_old(trader) -> tuple:
    """In the server's own store: a PENDING proposal thirty hours old and one
    twenty hours old, then a claim (an APPROVED row) of each age. Returns the
    store and the four ids in that order."""
    from trader.data.proposal_store import ProposalStore
    from trader.trading.proposal import ExecutionSpec, TradeProposal
    store = ProposalStore(trader.duckdb_path)

    def a_row(instrument, hours_old, claimed=False):
        proposal_id = store.add(TradeProposal(symbol=instrument.symbol, action='SELL', quantity=15.0,
                                              execution=ExecutionSpec(), metadata={'con_id': instrument.con_id}))
        if claimed:
            assert store.try_transition(proposal_id, 'PENDING', 'APPROVED')
        backdate(store, proposal_id, dt.timedelta(hours=hours_old))
        return proposal_id

    return (store, a_row(BHP_ADR, 30), a_row(SHOP, 20), a_row(NVDA, 30, claimed=True),
            a_row(AMD, 20, claimed=True))


def _the_servers_sweep_runs_on_the_24_hour_rule(trader) -> None:
    """Where the server uses its TTL: the pulse's sweep expires a PENDING
    proposal thirty hours old and reports a claim of that age; at twenty
    hours it touches neither. (With no rule it would report nothing at all.)"""
    store, old, young, old_claim, young_claim = _proposals_thirty_and_twenty_hours_old(trader)

    assert trader.sweep_stale_proposals() == {'expired': [old], 'stale_approved': [old_claim]}
    assert [store.get(proposal_id).status for proposal_id in (old, young, old_claim, young_claim)] == [
        'EXPIRED', 'PENDING', 'APPROVED', 'APPROVED']


@pytest.mark.parametrize('empty', ['', None], ids=["proposal_ttl_hours=''", 'proposal_ttl_hours=None'])
def test_a_trader_handed_an_empty_proposal_ttl_has_the_24_hour_one(tmp_path, monkeypatch, empty):
    """An EMPTY value that reaches the constructor is not "no rule" either.
    The empty string is what the Container hands it for a trader.yaml line
    ``proposal_ttl_hours: ''`` (the bare ``proposal_ttl_hours:`` of the test
    above never gets this far: the Container replaces it by the default
    itself); None is what a caller passes that has no value to give. Both are
    the documented default of 24 hours - "a missing TTL means the default,
    never disabled" - and the server's sweep runs on it."""
    _set_env(monkeypatch, None)

    trader = _construct_trader(tmp_path, proposal_ttl_hours=empty)

    assert trader.proposal_ttl == dt.timedelta(hours=24)
    _the_servers_sweep_runs_on_the_24_hour_rule(trader)


class _NoHours:
    """An object that is nothing in particular - and falsy, as an empty
    container is."""

    def __bool__(self):
        return False

    def __repr__(self):
        return '<a falsy object>'


@pytest.mark.parametrize('value, means', [
    ('', '24 hours'), (None, '24 hours'),
    (0, 'off'), (0.0, 'off'), (-0.0, 'off'), ('0', 'off'), (-3, 'off'),
    (False, 'refused'), (' ', 'refused'), ([], 'refused'), ((), 'refused'), ({}, 'refused'), (b'', 'refused'),
    (_NoHours(), 'refused'), ('none', 'refused'), ('null', 'refused'), ('off', 'refused'), ('false', 'refused'),
], ids=repr)
def test_what_each_value_that_looks_like_nothing_means_to_the_trader(tmp_path, monkeypatch, value, means):
    """Every value Python reads as false, and the words a person reads as
    "none". Exactly three kinds are answers. An EMPTY value - the empty
    string, None - is the default of 24 hours. The NUMBER zero, or one below
    it, is the documented off switch. Everything else is not a number of
    hours and refuses to construct the Trader, naming the setting.

    "If a TTL was given, parse it; else none" - `if proposal_ttl_hours:` in
    the constructor - reads ALL of these as "off": the empty ones, where the
    rule is the default, and the malformed ones, where a typo must not
    silently disable it."""
    _set_env(monkeypatch, None)
    if means == 'refused':
        with pytest.raises(ValueError, match='proposal_ttl_hours'):
            _construct_trader(tmp_path, proposal_ttl_hours=value)
        return

    trader = _construct_trader(tmp_path, proposal_ttl_hours=value)

    assert trader.proposal_ttl == (dt.timedelta(hours=24) if means == '24 hours' else None)
    if means == '24 hours':
        _the_servers_sweep_runs_on_the_24_hour_rule(trader)
    else:
        # The off switch is off where the server uses it: nothing expires, nothing is reported.
        store, *the_four = _proposals_thirty_and_twenty_hours_old(trader)
        assert trader.sweep_stale_proposals() == {'expired': [], 'stale_approved': []}
        assert [store.get(proposal_id).status for proposal_id in the_four] == [
            'PENDING', 'PENDING', 'APPROVED', 'APPROVED']


@pytest.mark.parametrize('line, reaches_the_constructor', [
    ("proposal_ttl_hours: ''", True), ('proposal_ttl_hours: ""', True),
    ('proposal_ttl_hours:', False), ('proposal_ttl_hours: ~', False), ('proposal_ttl_hours: null', False),
])
def test_a_trader_resolved_from_a_trader_yaml_whose_ttl_line_is_empty_has_the_24_hour_ttl(
        monkeypatch, test_config_file, line, reaches_the_constructor):
    """The way trader_service builds it, for every way a trader.yaml can hold
    the line with nothing on it. An empty STRING on the line is a value: the
    Container hands it to the constructor (a YAML null it replaces by the
    default itself, as in the test further up). Either way the server's TTL
    is 24 hours and its sweep expires what is older - an operator who blanks
    the line has not switched proposal expiry off; ``proposal_ttl_hours: 0``
    is how that is said."""
    from trader.container import Container
    from trader.trading.trading_runtime import Trader
    config = pathlib.Path(test_config_file)
    config.write_text(config.read_text() + line + '\n')
    for name in ('TRADER_CONFIG', 'PROPOSAL_TTL_HOURS'):
        monkeypatch.delenv(name, raising=False)
    _set_env(monkeypatch, None)
    handed_over = []
    real_init = Trader.__init__

    @functools.wraps(real_init)            # the Container reads the constructor's signature
    def init(self, *args, **kwargs):
        handed_over.append(kwargs.get('proposal_ttl_hours', 'not passed'))
        real_init(self, *args, **kwargs)

    monkeypatch.setattr(Trader, '__init__', init)

    trader = Container(str(config)).resolve(Trader)

    assert handed_over == ['' if reaches_the_constructor else 'not passed'], (
        'the scenario: what the Container gives the constructor')
    assert trader.proposal_ttl == dt.timedelta(hours=24)
    _the_servers_sweep_runs_on_the_24_hour_rule(trader)


@pytest.mark.parametrize('line, hours', [('', 24), ('proposal_ttl_hours: 6\n', 6)],
                         ids=['no line in trader.yaml', 'six hours in trader.yaml'])
def test_an_empty_environment_override_neither_disables_nor_replaces_the_servers_ttl(
        monkeypatch, test_config_file, line, hours):
    """``PROPOSAL_TTL_HOURS=`` in the service's environment (a compose file
    that passes the variable through unset) is no value: the Trader resolved
    from trader.yaml has the file's TTL, or the default of 24 hours when the
    file has none - never "expiry disabled"."""
    from trader.container import Container
    from trader.trading.trading_runtime import Trader
    config = pathlib.Path(test_config_file)
    config.write_text(config.read_text() + line)
    monkeypatch.delenv('TRADER_CONFIG', raising=False)
    monkeypatch.setenv('PROPOSAL_TTL_HOURS', '')
    _set_env(monkeypatch, None)

    assert Container(str(config)).resolve(Trader).proposal_ttl == dt.timedelta(hours=hours)


# --------------------------------------------------------------------------
# BUG-29: only a deliberate approver carries the key
# --------------------------------------------------------------------------

def _approve_calls(relative_path: str) -> list[ast.Call]:
    """Every ``<something>.approve(...)`` call in a source file."""
    tree = ast.parse((REPO / relative_path).read_text())
    return [node for node in ast.walk(tree)
            if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)
            and node.func.attr == 'approve']


def _passes_an_empty_key(call: ast.Call) -> bool:
    return any(keyword.arg == 'approver_key' and isinstance(keyword.value, ast.Constant)
               and keyword.value.value == '' for keyword in call.keywords)


@pytest.mark.parametrize('relative_path, expected_calls', [
    pytest.param('trader/strategy/auto_executor.py', 2, id='auto_executor', marks=pytest.mark.xfail(
        strict=True, reason=(
            'BUG-29: AutoExecutor calls sdk.approve(proposal_id) with no approver_key '
            '(auto_executor.py::AutoExecutor._submit_intent), so it inherits MMR_APPROVER_KEY from the '
            'process environment'))),
    pytest.param('web/app.py', 1, id='dashboard', marks=pytest.mark.xfail(
        strict=True, reason=(
            'BUG-29: the dashboard calls m.approve(pid) with no approver_key (web/app.py::approve), '
            'so every click is a keyed approval when the process environment holds the key'))),
])
def test_an_automated_approval_states_that_it_carries_no_key(relative_path, expected_calls):
    """``MMR.approve`` falls back to the process environment unless it is told
    otherwise, so a call site that must never carry the operator's key has to
    say so: ``approver_key=''``."""
    calls = _approve_calls(relative_path)
    assert len(calls) == expected_calls, 'an approve call site was added or removed: review it here'
    keyless = [call.lineno for call in calls if not _passes_an_empty_key(call)]
    assert not keyless, f'{relative_path}: approve() without approver_key=\'\' at lines {keyless}'


def _auto_open_above_the_threshold(ctx, threshold=30.0):
    """A strategy signal sized 4 x 10.00 = 40 against a 30 threshold."""
    ctx.server.approver_required_above_usd = threshold
    ctx.server.approver_key = SERVER_KEY
    ctx.manager._process_signal(ctx.work())
    opening, = ctx.manager.intents.all(strategy=ctx.owner, conid=ctx.contract.conId, kind='OPEN')
    return opening


def test_control_an_auto_open_above_the_threshold_is_refused_without_a_key(native_submit_owner, monkeypatch):
    """True today: no key in the environment, real AutoExecutor -> SDK -> RPC
    API -> tier. The open is refused and nothing reaches the broker."""
    _set_env(monkeypatch, None)
    ctx = native_submit_owner

    _auto_open_above_the_threshold(ctx)

    assert ctx.server.placed == []
    assert [call['approver_key'] for call in ctx.rpc_calls] == ['']


@pytest.mark.parametrize('threshold', [41.0, 0.0], ids=['the threshold is above the order', 'the tier is off'])
def test_control_the_same_auto_open_is_placed_when_the_tier_does_not_apply(
        native_submit_owner, monkeypatch, threshold):
    """The other half of the control above: that refusal is the TIER's and
    nothing else's. With the threshold one above the order's 40.00, or with
    the tier switched off, the same signal through the same fixture is placed
    - so the BUG-29 regression below cannot pass because the open is refused
    for some unrelated reason."""
    _set_env(monkeypatch, None)
    ctx = native_submit_owner

    _auto_open_above_the_threshold(ctx, threshold=threshold)

    assert [(trade.order.action, float(trade.order.totalQuantity)) for trade in ctx.server.placed] == [('BUY', 4.0)]
    assert [call['approver_key'] for call in ctx.rpc_calls] == ['']


@pytest.mark.xfail(strict=True, reason=(
    'BUG-29: sdk.approve sends the process environment\'s MMR_APPROVER_KEY with the '
    'AutoExecutor\'s own approval (sdk.py::MMR.approve, auto_executor.py::AutoExecutor._submit_intent), '
    'so a strategy open above the approver threshold passes the tier with no human involved'))
def test_an_auto_open_above_the_threshold_is_refused_whatever_the_environment_holds(
        native_submit_owner, monkeypatch):
    """The same signal in a service whose environment holds the server's key -
    what start_services.sh produces when the key is in ~/.config/mmr/secrets.env."""
    _set_env(monkeypatch, SERVER_KEY)
    ctx = native_submit_owner

    _auto_open_above_the_threshold(ctx)

    assert ctx.server.placed == [], 'an open above the threshold was placed without an approver'
    assert [call['approver_key'] for call in ctx.rpc_calls] == [''], 'the executor carries no credential'
