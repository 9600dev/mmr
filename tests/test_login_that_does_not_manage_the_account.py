"""After a reconnect, a login that does not manage the account is said, and opens are refused.

Owner decision 66 (2026-12-13): "Say so, refuse opens (recommended): one ERROR per connection +
status field; opens refused while the login does not manage the account; exits not held back".
BUG-120: at START a login that does not manage the configured account is refused outright
(``Trader._assert_account_pinned``); after a reconnect nothing looked again, so a gateway that
came back on another login left the trader connected, subscribed and green, reading its account
as flat, and silent.

WHERE IT IS JUDGED (``Trader._note_login``), once per IB object:

    * at ``connected_event``: a list that HOLDS the account is the judgement "managed" (the
      paper measurement of 2026-12-15: populated at that instant on five of five clean
      connections);
    * a list that is EMPTY or lacks the account at that instant is not taken for a wrong login
      there (what the list holds at that instant after a gateway container restart and on the
      forced 1101 path was not measured): the first PULSE at which the list is not empty judges
      it. An empty list is never a wrong login.

WHAT FOLLOWS: one ERROR per connection whose login does not manage the account, one WARNING when
a later connection's login manages it again; ``status`` carries ``ib_account_managed`` and, when
it is False, ``ib_managed_accounts``; `mmr verify` has a FAIL row; and while the finding stands
for the CONNECTED session every order the server classifies as an OPENING is refused - in the
shared opening policy (``Trader.margin_checks``) and at the placement chokepoint for a non-exit
token. An exit is never asked. Exits through the real stack, on the tree before the change and
on this one: tests/test_exits_on_a_login_that_does_not_manage_the_account.py.

Every account name here is invented.
"""
import itertools
import json
import logging
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

import trader.mmr_cli as mmr_cli
from reconnect_harness import LinkWorld, stock
from review.test_review_order_contract import _coordinated_trader, _stock
from test_chokepoint_sink_evidence import _REAL_RECORD, _REASONS, _close_coordinated, _opening_orders, _spend
from test_gateway_recovery_cli import _checks
from trader.common.ib_compat import new_limit_order, new_market_order
from trader.trading.approved_order import ExitReason, mint_approved_order
from trader.trading.config_findings import FILING_WORDS
from trader.trading.trading_runtime import Trader

MINE = 'DU7700219'
ITS_LOGIN = ['DF_HOLDING', 'DU_NORTH', MINE, 'DU_SOUTH']
ANOTHER_LOGIN = ['DF_ESTATE', 'DU_EAST', 'DU_WEST']
A_THIRD_LOGIN = ['DU_ISLAND']
SENTENCE = ('the IB login of this session does not manage account {account} (it manages {managed}); '
            'new exposure is disabled until a session whose login manages it')


def sentence(managed, account=MINE) -> str:
    return SENTENCE.format(account=account, managed=', '.join(managed))


# ═════════════════════════════════════════════════════════════════════════════════════════════
# 1. The judgement, on sessions that are nothing but a socket state and an account list
# ═════════════════════════════════════════════════════════════════════════════════════════════

class Session:
    """What ``_note_login`` reads of an ib_async IB object."""

    def __init__(self, managed, connected=True):
        self.managed, self.connected = list(managed), connected

    def isConnected(self):
        return self.connected

    def managedAccounts(self):
        return list(self.managed)


def a_trader(account=MINE) -> Trader:
    trader = object.__new__(Trader)
    trader.ib_account = account
    trader.client = SimpleNamespace(ib=None)
    return trader


def connects(trader: Trader, session: Session) -> Session:
    """A new connection: ``connected_event`` runs twice for it (the event and the loop)."""
    trader.client.ib = session
    trader._note_login(session)
    trader._note_login(session)
    return session


def pulse(trader: Trader) -> None:
    trader._note_login(trader.client.ib, at_pulse=True)


def said(caplog, level) -> list:
    return [record.getMessage() for record in caplog.records if record.levelno == level]


class TestTheSentenceIsInExactlyOneCell:
    @pytest.mark.parametrize('connected', [True, False], ids=['connected', 'the socket is down'])
    @pytest.mark.parametrize('managed', [ITS_LOGIN, ANOTHER_LOGIN, []],
                             ids=['the account is listed', 'the account is not listed', 'the list is empty'])
    def test_connected_and_a_list_that_is_there_and_lacks_the_account(self, connected, managed):
        trader = a_trader()
        session = connects(trader, Session(managed))
        pulse(trader)
        session.connected = connected
        pulse(trader)
        expected = sentence(managed) if (connected and managed == ANOTHER_LOGIN) else None
        assert trader.opening_login_error() == expected
        assert trader._login_not_managing() == (list(managed) if expected else None)

    def test_a_socket_that_was_down_when_it_was_judged_is_never_blamed_on_the_login(self, caplog):
        trader = a_trader()
        with caplog.at_level(logging.WARNING):
            connects(trader, Session(ANOTHER_LOGIN, connected=False))
            pulse(trader)
        assert trader.opening_login_error() is None and caplog.records == []

    def test_the_finding_of_one_session_is_not_the_next_ones(self):
        """Judging once, at one connection, and never again would keep it - or miss it."""
        trader = a_trader()
        connects(trader, Session(ANOTHER_LOGIN))
        pulse(trader)
        assert trader.opening_login_error() == sentence(ANOTHER_LOGIN)
        connects(trader, Session(ITS_LOGIN))
        assert trader.opening_login_error() is None
        connects(trader, Session(A_THIRD_LOGIN))
        assert trader.opening_login_error() is None            # not judged yet: the pulse does
        pulse(trader)
        assert trader.opening_login_error() == sentence(A_THIRD_LOGIN)

    def test_from_one_such_login_straight_to_another_the_new_session_is_judged_for_itself(self, caplog):
        """The finding is the session's it was made on: the next one is not refused on it
        before its own pulse has judged it, and it gets an ERROR of its own."""
        trader = a_trader()
        connects(trader, Session(ANOTHER_LOGIN))
        pulse(trader)
        caplog.clear()
        with caplog.at_level(logging.WARNING):
            connects(trader, Session(A_THIRD_LOGIN))
            assert trader.opening_login_error() is None and caplog.records == []
            pulse(trader)
        assert trader.opening_login_error() == sentence(A_THIRD_LOGIN)
        errors = said(caplog, logging.ERROR)
        assert len(errors) == 1 and ', '.join(A_THIRD_LOGIN) in errors[0] and said(caplog, logging.WARNING) == []

    def test_the_first_connection_is_judged_like_every_other(self):
        """A trader whose FIRST session is one that manages the account, then one that does
        not: a judgement made once at the first connection would never refuse."""
        trader = a_trader()
        connects(trader, Session(ITS_LOGIN))
        pulse(trader)
        connects(trader, Session(ANOTHER_LOGIN))
        pulse(trader)
        assert trader.opening_login_error() == sentence(ANOTHER_LOGIN)

    def test_what_cannot_be_read_refuses_nothing(self, caplog):
        trader = a_trader()

        class Unreadable(Session):
            def managedAccounts(self):
                raise RuntimeError('the list could not be read')

        with caplog.at_level(logging.WARNING):
            connects(trader, Unreadable(ANOTHER_LOGIN))
            pulse(trader)
        assert trader.opening_login_error() is None
        assert said(caplog, logging.ERROR) == []
        assert all('could not be judged' in line for line in said(caplog, logging.WARNING))

    def test_a_trader_configured_with_no_account_is_not_judged(self, caplog):
        trader = a_trader(account='')
        with caplog.at_level(logging.WARNING):
            connects(trader, Session(ANOTHER_LOGIN))
            pulse(trader)
        assert trader.opening_login_error() is None and caplog.records == []


class TestWhenItIsJudged:
    def test_at_the_instant_of_the_connection_a_list_that_lacks_the_account_is_not_a_wrong_login(self, caplog):
        """The cautious arm: the first pulse judges it."""
        trader = a_trader()
        with caplog.at_level(logging.WARNING):
            connects(trader, Session(ANOTHER_LOGIN))
            assert trader.opening_login_error() is None and caplog.records == []
            pulse(trader)
        assert trader.opening_login_error() == sentence(ANOTHER_LOGIN)
        assert len(said(caplog, logging.ERROR)) == 1

    def test_an_empty_list_is_never_a_wrong_login_and_is_asked_again_at_every_pulse(self, caplog):
        trader = a_trader()
        with caplog.at_level(logging.WARNING):
            session = connects(trader, Session([]))
            for _ in range(4):
                pulse(trader)
            assert trader.opening_login_error() is None and caplog.records == []
            session.managed = list(ANOTHER_LOGIN)              # the list arrives, and it is another login's
            assert trader.opening_login_error() is None        # ... which the next pulse judges
            pulse(trader)
        assert trader.opening_login_error() == sentence(ANOTHER_LOGIN)
        assert len(said(caplog, logging.ERROR)) == 1

    def test_a_list_that_arrives_late_on_the_right_login_says_and_refuses_nothing(self, caplog):
        trader = a_trader()
        with caplog.at_level(logging.WARNING):
            session = connects(trader, Session([]))
            pulse(trader)
            session.managed = list(ITS_LOGIN)
            for _ in range(3):
                pulse(trader)
        assert trader.opening_login_error() is None and caplog.records == []

    def test_one_error_per_session_however_often_it_is_looked_at(self, caplog):
        """``connected_event`` runs twice per reconnect and the pulse every 30 s."""
        trader = a_trader()
        with caplog.at_level(logging.WARNING):
            session = connects(trader, Session(ANOTHER_LOGIN))
            for _ in range(5):
                pulse(trader)
                trader._note_login(session)
        errors = said(caplog, logging.ERROR)
        assert len(errors) == 1 and MINE in errors[0] and ', '.join(ANOTHER_LOGIN) in errors[0]
        assert said(caplog, logging.WARNING) == []

    def test_one_warning_when_a_later_session_manages_the_account_again(self, caplog):
        trader = a_trader()
        connects(trader, Session(ANOTHER_LOGIN))
        pulse(trader)
        caplog.clear()
        with caplog.at_level(logging.WARNING):
            connects(trader, Session(ITS_LOGIN))
            for _ in range(3):
                pulse(trader)
        warnings = said(caplog, logging.WARNING)
        assert len(warnings) == 1 and MINE in warnings[0] and 'again' in warnings[0]
        assert ', '.join(ANOTHER_LOGIN) in warnings[0] and said(caplog, logging.ERROR) == []

    def test_a_trader_that_was_never_on_another_login_is_told_nothing(self, caplog):
        trader = a_trader()
        with caplog.at_level(logging.DEBUG):
            for _ in range(3):
                connects(trader, Session(ITS_LOGIN))
                pulse(trader)
        assert caplog.records == []


class TestTheWords:
    @pytest.mark.parametrize('managed', [ANOTHER_LOGIN, A_THIRD_LOGIN])
    def test_the_sentence_is_the_fixed_one_and_carries_no_word_a_reply_is_filed_by(self, managed):
        trader = a_trader()
        connects(trader, Session(managed))
        pulse(trader)
        text = trader.opening_login_error()
        assert text == sentence(managed)
        assert not [word for word in FILING_WORDS if word in text.lower()]
        assert 'connection' not in text.lower()


# ═════════════════════════════════════════════════════════════════════════════════════════════
# 2. The real trader on the reconnect harness: connected_event, the pulse, status
# ═════════════════════════════════════════════════════════════════════════════════════════════

HELD = stock(272093, 'MSFT')
LOGINS = {'its own': ITS_LOGIN, 'another': ANOTHER_LOGIN, 'a third': A_THIRD_LOGIN}
SEQUENCES = list(itertools.product(LOGINS, repeat=3))


def _lines(caplog, level, since) -> list:
    return [record.getMessage() for record in caplog.records[since:]
            if record.levelno == level and MINE in record.getMessage() and 'login' in record.getMessage()]


@pytest.mark.parametrize('sequence', SEQUENCES, ids=[' > '.join(sequence) for sequence in SEQUENCES])
def test_every_reconnect_onto_a_login_is_judged_for_itself(tmp_path, monkeypatch, caplog, sequence):
    """Three reconnects, each onto one of three logins (all 27 sequences): one ERROR per connection
    whose login does not manage the account - through both ``connected_event`` calls of the
    reconnect and two heartbeats - none per connection that does, one WARNING at each return,
    and ``status`` agrees with the connected login at every step."""
    world = LinkWorld(tmp_path, monkeypatch, account=MINE, client_id=31, host='ib-gateway', port=4004)
    try:
        world.gateway.managed = list(ITS_LOGIN)
        world.hold(HELD, 60.0, 401.12)
        world.start()
        trader, before = world.trader, 'its own'
        status = trader.status()
        assert status['ib_account_managed'] is True and 'ib_managed_accounts' not in status
        with caplog.at_level(logging.WARNING):
            for login in sequence:
                managed, since = LOGINS[login], len(caplog.records)
                world.gateway.managed = list(managed)
                world.drop()
                # the socket is down: an outage is not the login's doing
                assert trader.opening_login_error() is None and trader.status()['ib_account_managed'] is True
                world.reconnected()
                assert world.ib.isConnected() and world.ib.managedAccounts() == managed
                # At the instant of the reconnect, before any heartbeat: a list that holds the
                # account is judged there and then (the return is said at once); one that lacks
                # it is not taken for a wrong login yet - nothing said, nothing refused.
                assert _lines(caplog, logging.ERROR, since) == []
                assert len(_lines(caplog, logging.WARNING, since)) == (
                    1 if login == 'its own' and before != 'its own' else 0)
                assert trader.opening_login_error() is None and trader.status()['ib_account_managed'] is True
                world.advance(61)                               # two heartbeats on that login
                errors, warnings = _lines(caplog, logging.ERROR, since), _lines(caplog, logging.WARNING, since)
                status = trader.status()
                if login == 'its own':
                    assert errors == [] and len(warnings) == (1 if before != 'its own' else 0), (errors, warnings)
                    assert status['ib_account_managed'] is True and 'ib_managed_accounts' not in status
                    assert trader.opening_login_error() is None
                else:
                    assert len(errors) == 1 and warnings == [], (errors, warnings)
                    assert ', '.join(managed) in errors[0]
                    assert status['ib_account_managed'] is False and status['ib_managed_accounts'] == managed
                    assert trader.opening_login_error() == sentence(managed)
                # nothing else changed: the service is up, set up, and asks for its own account only
                assert world.set_up() and status['ib_connected'] is True
                assert set(world.gateway.session.accounts_named('accountUpdates', 'pnl', 'pnlSingle')) <= {MINE}
                before = login
        assert world.errors == []
    finally:
        world.close()


def test_status_says_so_within_its_one_second_cache(tmp_path, monkeypatch):
    """The two fields are among the values the cached answer is compared on."""
    world = LinkWorld(tmp_path, monkeypatch, account=MINE, client_id=31, host='ib-gateway', port=4004)
    try:
        world.gateway.managed = list(ITS_LOGIN)
        world.start()
        trader = world.trader
        world.gateway.managed = list(ANOTHER_LOGIN)
        world.drop()
        world.reconnected()
        assert trader.status()['ib_account_managed'] is True     # the cached answer of this second, too
        trader._note_login(world.ib, at_pulse=True)              # what the pulse does; no time has passed
        status = trader.status()
        assert status['ib_account_managed'] is False and status['ib_managed_accounts'] == ANOTHER_LOGIN
        world.ib.wrapper.accounts = list(A_THIRD_LOGIN)          # ... and the list it names is the one read now
        assert trader.status()['ib_managed_accounts'] == A_THIRD_LOGIN
    finally:
        world.close()


def test_at_start_such_a_login_is_still_refused_outright(tmp_path, monkeypatch):
    from trader.trading.trading_runtime import AccountNotPinnedError
    world = LinkWorld(tmp_path, monkeypatch, account=MINE, client_id=31, host='ib-gateway', port=4004)
    try:
        world.gateway.managed = list(ANOTHER_LOGIN)
        with pytest.raises(AccountNotPinnedError):
            world.start()
    finally:
        world.close()


def test_at_start_the_login_is_read_by_the_account_pin_alone(tmp_path, monkeypatch, caplog):
    """At start nothing changes: ``connected_event`` does not read the list a second time
    (tests/test_trader_connect_composition.py counts the reads of a start); the connection of
    the start is noted by its first heartbeat, without a word."""
    world = LinkWorld(tmp_path, monkeypatch, account=MINE, client_id=31, host='ib-gateway', port=4004)
    try:
        world.gateway.managed = list(ITS_LOGIN)
        with caplog.at_level(logging.WARNING):
            world.start()
            trader = world.trader
            assert getattr(trader, '_login_noted_ib', None) is None
            world.advance(31)                                   # the first heartbeat
            assert trader._login_noted_ib is world.ib
        assert _lines(caplog, logging.ERROR, 0) == [] and _lines(caplog, logging.WARNING, 0) == []
        assert trader.status()['ib_account_managed'] is True
    finally:
        world.close()


# ═════════════════════════════════════════════════════════════════════════════════════════════
# 3. The two places an opening is asked; an exit is asked at neither
# ═════════════════════════════════════════════════════════════════════════════════════════════

@pytest.fixture
def elsewhere(tmp_path):
    """A coordinated trader (the real executioner and sink, holding 100) whose connected
    session's login does not manage its account - judged by a pulse, as in production."""
    trader = _coordinated_trader(tmp_path)
    broker = trader.client.ib
    broker.isConnected = lambda: True
    broker.managedAccounts = lambda: list(ANOTHER_LOGIN)
    trader._note_login(broker)
    trader._note_login(broker, at_pulse=True)
    assert trader.opening_login_error() == sentence(ANOTHER_LOGIN, trader.ib_account)
    yield trader
    _close_coordinated(trader)


class TestInTheSharedOpeningPolicy:
    @pytest.mark.asyncio
    async def test_an_opening_is_refused_with_the_check_named(self, elsewhere):
        order = new_limit_order('BUY', 7, 9.5, account=elsewhere.ib_account, tif='DAY')
        result = await elsewhere.margin_checks(_stock(), order)
        assert result.approved is False and result.reason == elsewhere.opening_login_error()
        assert result.checks == {'broker_login': 'unevaluable:account-not-managed'}
        assert elsewhere.placed == []

    @pytest.mark.asyncio
    async def test_with_the_socket_down_the_policy_does_not_blame_the_login(self, elsewhere):
        elsewhere.client.ib.isConnected = lambda: False
        order = new_limit_order('BUY', 7, 9.5, account=elsewhere.ib_account, tif='DAY')
        result = await elsewhere.margin_checks(_stock(), order)
        assert 'login' not in (result.reason or '') and 'broker_login' not in result.checks


class TestAtThePlacementChokepoint:
    @pytest.mark.asyncio
    async def test_an_opening_token_is_refused_at_the_sink_itself_whatever_reason_it_states(self, elsewhere):
        """A token minted with a complete passing record never met ``Trader.margin_checks``."""
        refusal = elsewhere.opening_login_error()
        for reason in _REASONS:
            for contract, order in _opening_orders(elsewhere.ib_account):
                sent, error = await _spend(elsewhere, mint_approved_order(
                    contract, order, is_exit=False, checks=dict(_REAL_RECORD), exit_reason=reason))
                assert sent == [] and type(error) is ValueError and str(error) == refusal, reason
        assert elsewhere.placed == []
        # the same order on a session whose login manages the account: placed
        elsewhere.client.ib.managedAccounts = lambda: [elsewhere.ib_account]
        contract, order = _opening_orders(elsewhere.ib_account)[0]
        sent, error = await _spend(elsewhere, mint_approved_order(
            contract, order, is_exit=False, checks=dict(_REAL_RECORD), exit_reason=ExitReason.POSITION_CLASSIFIED))
        assert error is None and [t.order for t in sent] == [order]

    @pytest.mark.asyncio
    @pytest.mark.parametrize('reason', [ExitReason.POSITION_CLASSIFIED, ExitReason.VALIDATED_STANDALONE,
                                        ExitReason.PROTECTIVE_CHILD])
    async def test_an_exit_token_is_never_asked(self, elsewhere, reason):
        asked = []
        real = elsewhere.opening_login_error
        elsewhere.opening_login_error = lambda: asked.append(1) or real()
        order = new_market_order('SELL', 37.5, account=elsewhere.ib_account, tif='DAY', orderRef='global')
        sent, error = await _spend(elsewhere, mint_approved_order(_stock(), order, is_exit=True, exit_reason=reason))
        assert error is None and [float(t.order.totalQuantity) for t in sent] == [37.5]
        assert asked == []


# ═════════════════════════════════════════════════════════════════════════════════════════════
# 4. Who is told: `mmr verify`, `mmr status`
# ═════════════════════════════════════════════════════════════════════════════════════════════

HEALTHY = {'ib_connected': True, 'ib_upstream_connected': True}
ELSEWHERE = {**HEALTHY, 'ib_account_managed': False, 'ib_managed_accounts': list(ANOTHER_LOGIN)}


def _mmr_status(monkeypatch, capsys, service_status, argv=('status',)) -> str:
    monkeypatch.delenv('MMR_ROLE', raising=False)
    monkeypatch.setattr(mmr_cli, '_json_mode', mmr_cli._json_mode)      # dispatch leaves --json behind
    mmr = Mock()
    mmr.status.return_value = {'connected': True, 'account': MINE, 'positions': 0}
    mmr.link_status.return_value = service_status
    capsys.readouterr()
    assert mmr_cli.dispatch(mmr, mmr_cli.build_parser().parse_args(list(argv))) is True
    return ' '.join(capsys.readouterr().out.split())


class TestWhoIsTold:
    def test_verify_has_a_failing_row_that_names_the_accounts_the_login_manages(self, monkeypatch, tmp_path):
        rows = [row for row in _checks(monkeypatch, tmp_path, dict(ELSEWHERE)) if row['check'] == 'ib_account']
        assert len(rows) == 1 and rows[0]['status'] == 'FAIL'
        assert ', '.join(ANOTHER_LOGIN) in rows[0]['detail'] and 'cannot open' in rows[0]['detail']

    @pytest.mark.parametrize('stated', [{}, {'ib_account_managed': True}, {'ib_account_managed': None},
                                        {'ib_account_managed': 0}, {'ib_managed_accounts': list(ANOTHER_LOGIN)}],
                             ids=['an older service', 'managed', 'None', 'zero is not False', 'a list alone'])
    def test_verify_has_no_such_row_unless_the_flag_is_the_boolean_false(self, monkeypatch, tmp_path, stated):
        checks = _checks(monkeypatch, tmp_path, {**HEALTHY, **stated})
        assert [row for row in checks if row['check'] == 'ib_account'] == []
        assert mmr_cli.login_account_stated({**HEALTHY, **stated}) == {}

    def test_status_prints_the_line_and_the_json_view_carries_the_two_fields(self, monkeypatch, capsys):
        printed = _mmr_status(monkeypatch, capsys, dict(ELSEWHERE))
        assert 'IB account: the IB login of the gateway session does not manage the account' in printed
        assert ', '.join(ANOTHER_LOGIN) in printed
        document = json.loads(_mmr_status(monkeypatch, capsys, dict(ELSEWHERE), argv=('--json', 'status')))
        data = document.get('data') if isinstance(document.get('data'), dict) else document
        assert data['ib_account_managed'] is False and data['ib_managed_accounts'] == ANOTHER_LOGIN

    def test_status_prints_no_line_for_a_login_that_manages_the_account(self, monkeypatch, capsys):
        for stated in ({}, {'ib_account_managed': True}):
            assert 'IB account:' not in _mmr_status(monkeypatch, capsys, {**HEALTHY, **stated})

    def test_a_malformed_answer_states_nothing(self):
        assert mmr_cli.login_account_stated(None) == {} and mmr_cli.login_account_row('status') is None
        assert mmr_cli.login_account_stated({'ib_account_managed': False, 'ib_managed_accounts': 'DU_EAST'}) == {
            'ib_account_managed': False, 'ib_managed_accounts': []}
