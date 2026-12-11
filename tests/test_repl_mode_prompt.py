"""The REPL prompt says which account its commands act on: ``[paper] mmr> `` / ``[live] mmr> ``.

What it shows is what the trader_service it is CONNECTED to reports - never this
process's own ``trading_mode`` setting, because a CLI configured for paper can
be pointed at a live service and a prompt that says "paper" there is worse than
no prompt. When the service cannot be asked the prompt says ``[offline]``.

The mode is read from the account the service is pinned to, by the same rule
the service pins itself with (paper accounts start with "D"). The second class
below holds the two rules together, against the real pin.

Every account id here is made up.
"""

from __future__ import annotations

import itertools

import pytest

from trader import mmr_cli
from trader.sdk import MMR, account_trading_mode
from trader.trading.trading_runtime import AccountNotPinnedError, Trader

PAPER_ACCOUNTS = ['DU0000001', 'DF0000002', 'D', 'DU0000001F']
LIVE_ACCOUNTS = ['U0000001', 'F0000002', 'I0000003', 'u0000004', 'du0000005', ' DU0000006', 'X']
NOT_ACCOUNTS = ['', None, 0, 12345, b'DU0000001', ['DU0000001'], object()]


class TestAccountTradingMode:
    @pytest.mark.parametrize('account', PAPER_ACCOUNTS)
    def test_an_account_that_starts_with_d_is_paper(self, account):
        assert account_trading_mode(account) == 'paper'

    @pytest.mark.parametrize('account', LIVE_ACCOUNTS)
    def test_any_other_account_is_live(self, account):
        """Including a lower-case or padded id: the service's pin compares the
        text as it is, and so does this."""
        assert account_trading_mode(account) == 'live'

    @pytest.mark.parametrize('account', NOT_ACCOUNTS, ids=repr)
    def test_what_is_not_an_account_id_has_no_mode(self, account):
        assert account_trading_mode(account) is None


class TestTheRuleIsTheOneTheServicePinsItselfWith:
    """A service in mode M starts only on an account the prompt would label M."""

    @staticmethod
    def _starts(account: str, mode: str) -> bool:
        trader = object.__new__(Trader)
        trader.paper_trading = (mode == 'paper')
        trader.ib_account = account
        try:
            return trader._assert_account_pinned([account]) == account
        except AccountNotPinnedError:
            return False

    @pytest.mark.parametrize('account, mode', list(itertools.product(PAPER_ACCOUNTS + LIVE_ACCOUNTS, ['paper', 'live'])))
    def test_a_service_runs_in_a_mode_only_on_an_account_read_as_that_mode(self, account, mode):
        assert self._starts(account, mode) == (account_trading_mode(account) == mode)

    def test_every_account_a_service_can_be_pinned_to_reads_as_exactly_one_mode(self):
        for account in PAPER_ACCOUNTS + LIVE_ACCOUNTS:
            started = [mode for mode in ('paper', 'live') if self._starts(account, mode)]
            assert started == [account_trading_mode(account)], account


class _Client:
    """Stands in for the RPC client: records the call, answers or raises."""

    is_setup = True

    def __init__(self, answer=None, error=None):
        self.answer, self.error, self.calls = answer, error, []

    def rpc(self, return_type=None, *, timeout=None):
        self.calls.append({'return_type': return_type, 'timeout': timeout})
        return self

    def get_ib_account(self):
        if self.error is not None:
            raise self.error
        return self.answer


def _sdk(client) -> MMR:
    sdk = object.__new__(MMR)
    sdk._client = client
    return sdk


class TestSdkTradingMode:
    def test_a_service_on_a_paper_account(self):
        assert _sdk(_Client('DU0000001')).trading_mode() == 'paper'

    def test_a_service_on_a_live_account(self):
        assert _sdk(_Client('U0000001')).trading_mode() == 'live'

    def test_the_service_is_asked_with_a_short_timeout(self):
        """The prompt must not hang for the default RPC budget when the service is slow."""
        client = _Client('DU0000001')
        _sdk(client).trading_mode()
        assert client.calls == [{'return_type': str, 'timeout': 2.0}]
        _sdk(client).trading_mode(timeout=0.5)
        assert client.calls[-1]['timeout'] == 0.5

    @pytest.mark.parametrize('error', [TimeoutError('get_ib_account timed out'), ConnectionError('refused'), RuntimeError('boom')])
    def test_a_service_that_cannot_be_asked_has_no_mode(self, error):
        assert _sdk(_Client(error=error)).trading_mode() is None

    def test_no_connection_at_all_has_no_mode(self):
        assert _sdk(None).trading_mode() is None

    @pytest.mark.parametrize('answer', ['', None, 0])
    def test_an_answer_that_is_not_an_account_has_no_mode(self, answer):
        assert _sdk(_Client(answer)).trading_mode() is None

    def test_local_configuration_is_never_consulted(self):
        """The SDK object here has no container and no configuration at all:
        the answer can only have come from the service."""
        sdk = _sdk(_Client('U0000001'))
        assert not hasattr(sdk, '_container')
        assert sdk.trading_mode() == 'live'


def _text(fragments) -> str:
    return ''.join(text for _style, text in fragments)


class TestPromptFragments:
    def test_paper(self):
        assert _text(mmr_cli.repl_prompt_fragments('paper')) == '[paper] mmr> '

    def test_live(self):
        assert _text(mmr_cli.repl_prompt_fragments('live')) == '[live] mmr> '

    @pytest.mark.parametrize('mode', [None, '', 'unknown', 'PAPER', 'Live', 0])
    def test_anything_else_is_offline_never_a_guess(self, mode):
        assert _text(mmr_cli.repl_prompt_fragments(mode)) == '[offline] mmr> '

    def test_the_vi_tag_follows_the_mode(self):
        assert _text(mmr_cli.repl_prompt_fragments('paper', ('fg:ansigreen', 'I'))) == '[paper] [I] mmr> '
        assert _text(mmr_cli.repl_prompt_fragments('live', ('fg:ansiyellow', 'N'))) == '[live] [N] mmr> '
        assert _text(mmr_cli.repl_prompt_fragments(None, ('fg:ansired', 'R'))) == '[offline] [R] mmr> '

    def test_live_cannot_be_mistaken_for_paper_or_offline(self):
        styles = {mode: mmr_cli.repl_prompt_fragments(mode)[0][0] for mode in ('paper', 'live', None)}
        assert len(set(styles.values())) == 3
        assert 'bg:ansired' in styles['live']
        assert 'red' not in styles['paper'] and 'red' not in styles[None]

    def test_the_mode_is_the_first_thing_on_the_line(self):
        for mode in ('paper', 'live', None):
            first_style, first_text = mmr_cli.repl_prompt_fragments(mode, ('fg:ansigreen', 'I'))[0]
            assert first_text.startswith('[') and first_text.endswith(']')


class _Clock:
    def __init__(self):
        self.now = 1000.0

    def __call__(self):
        return self.now


class TestReplMode:
    def _mode(self, answers, ttl=10.0):
        clock = _Clock()
        asked = []

        def ask():
            asked.append(clock.now)
            answer = answers[min(len(asked), len(answers)) - 1]
            if isinstance(answer, Exception):
                raise answer
            return answer

        return mmr_cli.ReplMode(ask, ttl=ttl, clock=clock), clock, asked

    def test_nothing_is_known_before_the_first_refresh(self):
        mode, _clock, asked = self._mode(['paper'])
        assert mode.current() is None and asked == []

    def test_reading_the_current_mode_never_asks_the_service(self):
        """prompt_toolkit redraws the prompt on every key press."""
        mode, _clock, asked = self._mode(['paper'])
        mode.refresh()
        for _ in range(500):
            assert mode.current() == 'paper'
        assert len(asked) == 1

    def test_a_refresh_inside_the_ttl_does_not_ask_again(self):
        mode, clock, asked = self._mode(['paper', 'live'])
        assert mode.refresh() == 'paper'
        clock.now += 9.9
        assert mode.refresh() == 'paper'
        assert len(asked) == 1

    def test_a_refresh_after_the_ttl_asks_again_and_follows_the_service(self):
        """A service restarted on the other account shows in the next prompt."""
        mode, clock, asked = self._mode(['paper', 'live'])
        mode.refresh()
        clock.now += 10.0
        assert mode.refresh() == 'live'
        assert mode.current() == 'live'
        assert len(asked) == 2

    def test_force_asks_at_once(self):
        mode, _clock, asked = self._mode(['paper', 'live'])
        mode.refresh()
        assert mode.refresh(force=True) == 'live'
        assert len(asked) == 2

    def test_a_service_that_goes_away_reads_offline_and_is_asked_again_later(self):
        mode, clock, asked = self._mode(['live', ConnectionError('gone'), 'live'])
        assert mode.refresh() == 'live'
        clock.now += 10.0
        assert mode.refresh() is None          # not the stale 'live'
        assert mode.current() is None
        clock.now += 10.0
        assert mode.refresh() == 'live'
        assert len(asked) == 3

    @pytest.mark.parametrize('answer', [None, '', 'PAPER', 'demo', 42])
    def test_an_answer_that_is_not_a_mode_reads_offline(self, answer):
        mode, _clock, _asked = self._mode([answer])
        assert mode.refresh() is None

    def test_a_failing_question_never_raises_into_the_repl(self):
        mode, _clock, _asked = self._mode([RuntimeError('boom')])
        assert mode.refresh() is None


class _App:
    """Stands in for prompt_toolkit's running application: only the vi input mode is read."""

    def __init__(self, input_mode):
        self.vi_state = type('ViState', (), {'input_mode': input_mode})()


def _known(mode):
    service_mode = mmr_cli.ReplMode(lambda: mode)
    service_mode.refresh()
    return service_mode


class TestTheFunctionTheReplDraws:
    """repl_prompt is what prompt_toolkit calls on every redraw - call it as it does."""

    def test_emacs_mode(self):
        assert _text(mmr_cli.repl_prompt(_known('paper'), False)) == '[paper] mmr> '
        assert _text(mmr_cli.repl_prompt(_known('live'), False)) == '[live] mmr> '
        assert _text(mmr_cli.repl_prompt(_known(None), False)) == '[offline] mmr> '

    def test_vi_mode_shows_the_service_mode_and_then_the_input_mode(self):
        from prompt_toolkit.key_binding.vi_state import InputMode

        cases = {InputMode.INSERT: 'I', InputMode.NAVIGATION: 'N', InputMode.REPLACE: 'R', InputMode.REPLACE_SINGLE: 'R'}
        for input_mode, letter in cases.items():
            drawn = mmr_cli.repl_prompt(_known('live'), True, get_app=lambda m=input_mode: _App(m))
            assert _text(drawn) == f'[live] [{letter}] mmr> ', input_mode

    def test_vi_mode_with_no_running_application_still_shows_the_service_mode(self):
        def no_app():
            raise RuntimeError('no application is running')

        assert _text(mmr_cli.repl_prompt(_known('paper'), True, get_app=no_app)) == '[paper] [I] mmr> '

    def test_drawing_never_asks_the_service(self):
        asked = []
        service_mode = mmr_cli.ReplMode(lambda: asked.append(1) or 'paper')
        service_mode.refresh()
        from prompt_toolkit.key_binding.vi_state import InputMode

        for _ in range(200):
            mmr_cli.repl_prompt(service_mode, True, get_app=lambda: _App(InputMode.INSERT))
            mmr_cli.repl_prompt(service_mode, False)
        assert asked == [1]


HEALTHY = {'ib_connected': True, 'ib_upstream_connected': True, 'ib_answering': True, 'ib_farms_down': []}
UPSTREAM_LOST = {'ib_connected': True, 'ib_upstream_connected': False, 'ib_answering': True,
                 'ib_upstream_error': 'Connectivity between IBKR and Trader Workstation has been lost.',
                 'ib_farms_down': ['afarm', 'apachmds', 'secdefil', 'usfarm', 'ushmds']}


class _Sdk:
    """Stands in for the SDK object the REPL is given: answers which mode the
    service is in and what it says about its link to IB."""

    def __init__(self, *modes, links=(HEALTHY,)):
        self.modes = list(modes)
        self.links = list(links)
        self.asked = 0
        self.link_asked = 0

    def link_status(self, timeout: float = 2.0):
        self.link_asked += 1
        link = self.links[min(self.link_asked, len(self.links)) - 1]
        if isinstance(link, Exception):
            raise link
        return link

    def trading_mode(self, timeout: float = 2.0):
        self.asked += 1
        mode = self.modes[min(self.asked, len(self.modes)) - 1]
        if isinstance(mode, Exception):
            raise mode
        return mode


def _run_repl(sdk, keys: str, tmp_path, monkeypatch) -> str:
    """Run the REAL repl() on a pipe: type ``keys``, return everything it drew."""
    import io

    from prompt_toolkit.application import create_app_session
    from prompt_toolkit.input import create_pipe_input
    from prompt_toolkit.output.plain_text import PlainTextOutput

    monkeypatch.setenv('HOME', str(tmp_path))            # the REPL keeps its history under ~
    monkeypatch.setattr(mmr_cli, '_interactive', False)   # repl() sets it; restore afterwards
    drawn = io.StringIO()
    banner = io.StringIO()
    monkeypatch.setattr(mmr_cli, 'console', type(mmr_cli.console)(file=banner, force_terminal=False, width=200))
    with create_pipe_input() as pipe:
        pipe.send_text(keys)
        with create_app_session(input=pipe, output=PlainTextOutput(drawn)):
            mmr_cli.repl(sdk)
    return banner.getvalue() + drawn.getvalue()


CTRL_D = '\x04'
ALT_V = '\x1bv'


class TestTheRealRepl:
    """The whole loop, with prompt_toolkit drawing to a buffer. This is the test
    that fails when the prompt function is broken in a way its parts are not."""

    def test_a_paper_service(self, tmp_path, monkeypatch):
        out = _run_repl(_Sdk('paper'), CTRL_D, tmp_path, monkeypatch)
        assert '[paper] [I] mmr> ' in out
        assert 'on a paper account' in out
        assert '[live]' not in out and '[offline]' not in out

    def test_a_live_service(self, tmp_path, monkeypatch):
        out = _run_repl(_Sdk('live'), CTRL_D, tmp_path, monkeypatch)
        assert '[live] [I] mmr> ' in out
        assert 'LIVE' in out
        assert '[paper]' not in out

    def test_a_service_that_cannot_be_asked(self, tmp_path, monkeypatch):
        out = _run_repl(_Sdk(ConnectionError('refused')), CTRL_D, tmp_path, monkeypatch)
        assert '[offline] [I] mmr> ' in out
        assert '[paper]' not in out and '[live]' not in out

    def test_emacs_mode_keeps_the_service_mode(self, tmp_path, monkeypatch):
        out = _run_repl(_Sdk('paper'), ALT_V + CTRL_D, tmp_path, monkeypatch)
        assert 'Input mode: emacs' in out
        assert '[paper] mmr> ' in out

    def test_a_service_restarted_on_the_other_account_shows_in_the_next_prompt(self, tmp_path, monkeypatch):
        """The mode is asked again before each prompt once the last answer is
        stale: paper at the first prompt, live at the one after Enter."""
        monkeypatch.setattr(mmr_cli, 'REPL_MODE_TTL_S', 0.0)
        sdk = _Sdk('paper', 'paper', 'live')
        out = _run_repl(sdk, '\r' + CTRL_D, tmp_path, monkeypatch)
        # (a line that was entered is redrawn without its trailing space)
        assert '[paper] [I] mmr>' in out and '[live] [I] mmr>' in out
        assert out.index('[paper] [I] mmr>') < out.index('[live] [I] mmr>')
        assert sdk.asked >= 3

    def test_inside_the_ttl_the_service_is_asked_once(self, tmp_path, monkeypatch):
        sdk = _Sdk('paper', 'live')
        out = _run_repl(sdk, '\r\r' + CTRL_D, tmp_path, monkeypatch)
        assert sdk.asked == 1
        assert '[live]' not in out

    def test_the_history_file_went_under_the_redirected_home(self, tmp_path, monkeypatch):
        _run_repl(_Sdk('paper'), CTRL_D, tmp_path, monkeypatch)
        assert (tmp_path / '.local' / 'share' / 'mmr').is_dir()


class TestShortDuration:
    @pytest.mark.parametrize('seconds, text', [
        (0, '0s'), (0.4, '0s'), (59.9, '59s'), (60, '1m'), (119, '1m'), (12 * 60 + 5, '12m'),
        (3599, '59m'), (3600, '1h00m'), (2 * 3600 + 5 * 60 + 30, '2h05m'), (49 * 3600, '49h00m'),
    ])
    def test_a_duration(self, seconds, text):
        assert mmr_cli._short_duration(seconds) == text

    @pytest.mark.parametrize('value', [None, '', 'soon', -1, float('nan'), float('inf'), [], {}])
    def test_what_is_not_a_duration_is_empty(self, value):
        assert mmr_cli._short_duration(value) == ''


def _label(status):
    warning = mmr_cli.ib_link_warning(status)
    return None if warning is None else (warning.kind, warning.label, warning.lasted_s)


class TestIbLinkWarning:
    def test_a_healthy_link_is_no_warning(self):
        assert mmr_cli.ib_link_warning(HEALTHY) is None

    def test_the_state_of_2026_12_10_is_ib_down(self):
        """The gateway logged out of IBKR with its API port up: 1100 seen, every
        farm broken, the gateway still answering locally."""
        assert _label(UPSTREAM_LOST) == ('down', 'IB DOWN', None)

    def test_the_gateway_socket_gone_is_ib_down(self):
        status = dict(HEALTHY, ib_connected=False, ib_upstream_connected=False, ib_upstream_error='IB Gateway socket disconnected')
        assert _label(status) == ('down', 'IB DOWN', None)

    def test_requests_unanswered_is_ib_silent_with_the_services_own_figure(self):
        status = dict(HEALTHY, ib_answering=False, ib_silent_s=95.4, ib_answering_error='timed out')
        assert _label(status) == ('silent', 'IB SILENT', 95.4)

    def test_broken_farms_alone_are_a_milder_warning(self):
        """Every flag healthy and every farm broken is the gateway cut off from
        IBKR before 1100 arrives (measured 2026-12-09: 1100 came only after the
        network returned)."""
        status = dict(HEALTHY, ib_farms_down=['usfarm', 'ushmds', 'secdefil'])
        warning = mmr_cli.ib_link_warning(status)
        assert (warning.kind, warning.label, warning.lasted_s) == ('farms', 'farms down: 3', None)
        assert warning.style != mmr_cli.ib_link_warning(UPSTREAM_LOST).style

    def test_down_outranks_silent_and_silent_outranks_farms(self):
        everything = dict(UPSTREAM_LOST, ib_answering=False, ib_silent_s=30.0)
        assert _label(everything)[0] == 'down'
        silent_with_farms = dict(HEALTHY, ib_answering=False, ib_silent_s=30.0, ib_farms_down=['usfarm'])
        assert _label(silent_with_farms)[0] == 'silent'

    def test_a_service_that_says_how_long_upstream_has_been_down_is_believed(self):
        assert _label(dict(UPSTREAM_LOST, ib_upstream_down_s=725.0)) == ('down', 'IB DOWN', 725.0)

    @pytest.mark.parametrize('status', [
        None, 'down', 0, [], {},                                           # no status / not a status / an older service
        {'ib_connected': None, 'ib_upstream_connected': None, 'ib_answering': None},   # nothing probed yet
        {'ib_connected': 0, 'ib_upstream_connected': '', 'ib_answering': 0},           # falsy is not False
        {'ib_farms_down': None}, {'ib_farms_down': 'usfarm'}, {'ib_farms_down': 3},    # not a list of farms
    ], ids=repr)
    def test_what_is_not_a_clear_statement_is_never_a_warning(self, status):
        assert mmr_cli.ib_link_warning(status) is None

    @pytest.mark.parametrize('lasted', [None, 'long', True, -5, float('nan'), float('inf')])
    def test_a_duration_that_is_not_one_is_not_believed(self, lasted):
        assert _label(dict(UPSTREAM_LOST, ib_upstream_down_s=lasted)) == ('down', 'IB DOWN', None)
        assert _label(dict(HEALTHY, ib_answering=False, ib_silent_s=lasted)) == ('silent', 'IB SILENT', None)


class TestReplLink:
    def _link(self, answers, ttl=10.0):
        clock = _Clock()
        asked = []

        def ask():
            asked.append(clock.now)
            answer = answers[min(len(asked), len(answers)) - 1]
            if isinstance(answer, Exception):
                raise answer
            return answer

        return mmr_cli.ReplLink(ask, ttl=ttl, clock=clock), clock, asked

    def test_a_healthy_link_draws_nothing(self):
        link, _clock, _asked = self._link([HEALTHY])
        assert link.refresh() is None and link.current() is None

    def test_drawing_never_asks_the_service(self):
        link, _clock, asked = self._link([UPSTREAM_LOST])
        link.refresh()
        for _ in range(300):
            link.current()
        assert len(asked) == 1

    def test_an_outage_shows_how_long_this_repl_has_seen_it_as_a_lower_bound(self):
        link, clock, asked = self._link([UPSTREAM_LOST])
        assert link.refresh()[0] == 'IB DOWN 0s+'
        clock.now += 45
        assert link.current()[0] == 'IB DOWN 45s+'            # redrawn without asking
        clock.now += 11 * 60
        assert link.refresh()[0] == 'IB DOWN 11m+'
        assert len(asked) == 2

    def test_the_services_own_figure_wins_and_carries_no_plus(self):
        link, clock, _asked = self._link([dict(HEALTHY, ib_answering=False, ib_silent_s=95.0)])
        assert link.refresh()[0] == 'IB SILENT 1m'
        clock.now += 500
        assert link.current()[0] == 'IB SILENT 1m'             # the service's figure, as last told

    def test_a_service_that_times_the_lost_session_is_shown_without_the_plus(self):
        """Since 2026-12-11 trader_service says how long IB's 1100 has gone
        unanswered (``ib_upstream_down_s``), so the prompt no longer has to
        show its own lower bound for the state of 2026-12-10."""
        link, clock, _asked = self._link([dict(UPSTREAM_LOST, ib_upstream_down_s=725.0)])
        assert link.refresh()[0] == 'IB DOWN 12m'
        clock.now += 500
        assert link.current()[0] == 'IB DOWN 12m'              # the service's figure, as last told
        assert mmr_cli.repl_prompt_fragments('paper', None, link=link.current())[2] == \
            (mmr_cli.ib_link_warning(UPSTREAM_LOST).style, '[IB DOWN 12m]')

    def test_a_closed_socket_has_no_figure_and_keeps_the_lower_bound(self):
        """``ib_upstream_down_s`` times an unanswered 1100 on a CONNECTED
        socket; with the socket gone the service sends none."""
        gone = dict(HEALTHY, ib_connected=False, ib_upstream_connected=False,
                    ib_upstream_error='IB Gateway socket disconnected')
        link, clock, _asked = self._link([gone])
        assert link.refresh()[0] == 'IB DOWN 0s+'
        clock.now += 95
        assert link.current()[0] == 'IB DOWN 1m+'

    def test_broken_farms_carry_no_duration(self):
        link, clock, _asked = self._link([dict(HEALTHY, ib_farms_down=['usfarm', 'ushmds'])])
        assert link.refresh()[0] == 'farms down: 2'
        clock.now += 900
        assert link.current()[0] == 'farms down: 2'

    def test_recovery_clears_the_warning_and_a_new_outage_starts_a_new_count(self):
        link, clock, _asked = self._link([UPSTREAM_LOST, HEALTHY, UPSTREAM_LOST])
        link.refresh()
        clock.now += 600
        assert link.refresh() is None
        clock.now += 600
        assert link.refresh()[0] == 'IB DOWN 0s+'             # not 20 minutes

    def test_a_change_of_kind_restarts_the_count(self):
        link, clock, _asked = self._link([dict(HEALTHY, ib_farms_down=['usfarm']), UPSTREAM_LOST])
        link.refresh()
        clock.now += 300
        assert link.refresh()[0] == 'IB DOWN 0s+'

    def test_the_same_outage_across_refreshes_keeps_its_count(self):
        link, clock, _asked = self._link([UPSTREAM_LOST])
        link.refresh()
        for _ in range(5):
            clock.now += 60
            link.refresh()
        assert link.current()[0] == 'IB DOWN 5m+'

    def test_a_question_that_fails_draws_nothing_and_never_raises(self):
        link, _clock, _asked = self._link([RuntimeError('boom')])
        assert link.refresh() is None

    def test_clear_forgets_the_outage(self):
        link, clock, asked = self._link([UPSTREAM_LOST])
        link.refresh()
        link.clear()
        assert link.current() is None
        assert link.refresh()[0] == 'IB DOWN 0s+'             # asked again at once, counted afresh
        assert len(asked) == 2


class TestPromptWithALinkWarning:
    def test_the_warning_sits_between_the_mode_and_the_vi_letter(self):
        drawn = mmr_cli.repl_prompt_fragments('paper', ('fg:ansigreen', 'I'), link=('IB DOWN 12m+', 'bold'))
        assert _text(drawn) == '[paper] [IB DOWN 12m+] [I] mmr> '
        assert _text(mmr_cli.repl_prompt_fragments('live', link=('IB SILENT 95s', 'bold'))) == '[live] [IB SILENT 95s] mmr> '

    def test_a_healthy_link_adds_nothing(self):
        assert _text(mmr_cli.repl_prompt_fragments('paper', link=None)) == '[paper] mmr> '

    def test_offline_shows_no_link_warning(self):
        """Nothing is known about a service that cannot be asked."""
        assert _text(mmr_cli.repl_prompt_fragments(None, link=('IB DOWN', 'bold'))) == '[offline] mmr> '

    def test_the_function_the_repl_draws_includes_it(self):
        link = mmr_cli.ReplLink(lambda: UPSTREAM_LOST)
        link.refresh()
        assert _text(mmr_cli.repl_prompt(_known('paper'), False, service_link=link)).startswith('[paper] [IB DOWN ')


class TestSdkLinkStatus:
    class _StatusClient(_Client):
        def get_status(self):
            if self.error is not None:
                raise self.error
            return self.answer

    def test_the_services_status_comes_back_as_sent(self):
        client = self._StatusClient(UPSTREAM_LOST)
        assert _sdk(client).link_status() == UPSTREAM_LOST
        assert client.calls == [{'return_type': dict, 'timeout': 2.0}]

    @pytest.mark.parametrize('error', [TimeoutError('get_status timed out'), ConnectionError('refused')])
    def test_a_service_that_cannot_be_asked_is_none(self, error):
        assert _sdk(self._StatusClient(error=error)).link_status() is None

    @pytest.mark.parametrize('answer', [None, 'ok', 0, []])
    def test_an_answer_that_is_not_a_status_is_none(self, answer):
        assert _sdk(self._StatusClient(answer)).link_status() is None

    def test_no_connection_is_none(self):
        assert _sdk(None).link_status() is None


class TestTheRealReplWithALinkWarning:
    def test_an_outage_is_in_the_prompt_and_in_the_banner(self, tmp_path, monkeypatch):
        out = _run_repl(_Sdk('paper', links=[UPSTREAM_LOST]), CTRL_D, tmp_path, monkeypatch)
        assert '[paper] [IB DOWN ' in out and '] [I] mmr>' in out
        assert 'link to IB is not healthy: IB DOWN' in out

    def test_a_healthy_service_shows_only_the_mode(self, tmp_path, monkeypatch):
        out = _run_repl(_Sdk('paper'), CTRL_D, tmp_path, monkeypatch)
        assert '[paper] [I] mmr> ' in out
        assert 'IB DOWN' not in out and 'farms down' not in out and 'not healthy' not in out

    def test_an_outage_that_begins_during_the_session_shows_at_the_next_prompt(self, tmp_path, monkeypatch):
        monkeypatch.setattr(mmr_cli, 'REPL_MODE_TTL_S', 0.0)
        out = _run_repl(_Sdk('paper', links=[HEALTHY, HEALTHY, UPSTREAM_LOST]), '\r' + CTRL_D, tmp_path, monkeypatch)
        assert '[paper] [I] mmr>' in out and '[paper] [IB DOWN ' in out
        assert out.index('[paper] [I] mmr>') < out.index('[paper] [IB DOWN ')

    def test_a_recovery_during_the_session_clears_it(self, tmp_path, monkeypatch):
        monkeypatch.setattr(mmr_cli, 'REPL_MODE_TTL_S', 0.0)
        out = _run_repl(_Sdk('paper', links=[UPSTREAM_LOST, UPSTREAM_LOST, HEALTHY]), '\r' + CTRL_D, tmp_path, monkeypatch)
        assert out.rindex('[paper] [I] mmr>') > out.rindex('[paper] [IB DOWN ')

    def test_a_service_that_cannot_be_asked_is_asked_one_question_not_two(self, tmp_path, monkeypatch):
        """Each question can cost its whole timeout when the service is down."""
        sdk = _Sdk(ConnectionError('refused'), links=[UPSTREAM_LOST])
        out = _run_repl(sdk, CTRL_D, tmp_path, monkeypatch)
        assert '[offline] [I] mmr> ' in out and 'IB DOWN' not in out
        assert sdk.asked >= 1 and sdk.link_asked == 0

    def test_broken_farms_show_as_the_milder_warning(self, tmp_path, monkeypatch):
        out = _run_repl(_Sdk('live', links=[dict(HEALTHY, ib_farms_down=['usfarm'])]), CTRL_D, tmp_path, monkeypatch)
        assert '[live] [farms down: 1] [I] mmr> ' in out
