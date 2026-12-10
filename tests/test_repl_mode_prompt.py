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


class _Sdk:
    """Stands in for the SDK object the REPL is given: answers which mode the service is in."""

    def __init__(self, *modes):
        self.modes = list(modes)
        self.asked = 0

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
