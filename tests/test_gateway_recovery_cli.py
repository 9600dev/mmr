"""What `mmr verify` / `mmr preflight` / `mmr status` say about the gateway recovery.

2026-12-10: the gateway was logged out of IBKR for 1 h 45 min with its API
port up and nothing recovered it. The recovery has three parts that can each
be missing without anything else looking wrong - trader_service stating what
it hears, a watchdog in the gateway container reading it, a policy that lets
it act - so one row says whether it is in place and, if not, which part is
not. It is a PASS or a WARN, never a FAIL: the stack trades without it.
"""

from __future__ import annotations

import socket
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from trader import mmr_cli
from trader.mmr_cli import gateway_recovery_row, gateway_recovery_status_lines

NOW = 1_796_924_700


def _watchdog(**kw):
    state = {'at': NOW - 12, 'gateway': 'paper', 'policy': 'restart', 'reason': 'armed', 'interval': 300,
             'checks': 0, 'verdict': 'says-ok', 'age_s': 12}
    state.update(kw)
    return state


def _block(watchdog=True, **kw):
    block = {'state': 'ok', 'held_s': 0, 'need_s': 600, 'why': '', 'statement': 'written', 'hold': False,
             'unanswered_s': None, 'prospect': 'the watchdog restarts the gateway container once it has read this '
                                               'at 3 consecutive checks (one every 300s; at most one restart per '
                                               '30 minutes)'}
    if watchdog is True:
        block['watchdog'] = _watchdog()
    elif watchdog:
        block['watchdog'] = watchdog
    block.update(kw)
    return block


LIVE_UNARMED = _watchdog(gateway='live', policy='report', reason='live-not-armed')
NO_CLOCK = ("the gateway watchdog has no clock (the gateway container's `date` failed, or did not answer with a time, "
            'when it last wrote its state): neither of its triggers restarts the gateway until it has one')

# The twelve rows of the design, in order, and the two added on 2026-12-11
# (3b, 5b): the first that matches wins.
ROWS = [
    # 1. nothing to read
    (None, 'WARN', 'not assessed: gateway_lost_after_s is 0, or this trader_service predates the IBKR-session '
                   'recovery'),
    # 2. the trader cannot state it
    (_block(statement='off'), 'WARN',
     'the statement for the gateway watchdog is not being written (off): a gateway logged out of IBKR will not be '
     'restarted'),
    (_block(statement='unwritable: PermissionError: Permission denied: /x'), 'WARN',
     'the statement for the gateway watchdog is not being written (unwritable: PermissionError: Permission denied: '
     '/x): a gateway logged out of IBKR will not be restarted'),
    # 3. nobody is reading it (mixed versions: new trader, old watchdog)
    (_block(watchdog=False), 'WARN',
     'no gateway watchdog is reading the statement: `docker restart` the ib-gateway container to load the new '
     'monitor (on live that is a full login)'),
    (_block(watchdog=_watchdog(age_s=961)), 'WARN',
     'no gateway watchdog is reading the statement: `docker restart` the ib-gateway container to load the new '
     'monitor (on live that is a full login)'),
    # 3b. a monitor that has no clock (added by the final review of 2026-12-11). It writes `at=0` because it has
    #     no time to write: that is its word, not a line from 1970 - until then this was row 3, advising a
    #     restart of the gateway "to load the new monitor" beside one that had just said why it does nothing.
    #     Whatever verdict stands beside it: while it counts closed checks, when it declines, when all is well.
    (_block(watchdog=_watchdog(at=0, age_s=NOW, verdict='clock')), 'WARN', NO_CLOCK),
    (_block(watchdog=_watchdog(at=0, age_s=NOW, verdict='api-port-closed')), 'WARN', NO_CLOCK),
    (_block(watchdog=_watchdog(at=0, age_s=NOW, verdict='no-statement')), 'WARN', NO_CLOCK),
    (_block(watchdog=_watchdog(at=0, age_s=NOW, gateway='live', policy='report', reason='live-not-armed')), 'WARN',
     NO_CLOCK),
    #     ... and while a loss stands, the trader's prospect is where it is said (row 4)
    (_block(state='lost', held_s=630, prospect='P', watchdog=_watchdog(at=0, age_s=NOW, verdict='clock')), 'WARN',
     'IB reported the IBKR session lost (lost, 630s): P'),
    # 4. it is happening now
    (_block(state='lost', held_s=630, prospect='the watchdog restarts the gateway container once ...'), 'WARN',
     'IB reported the IBKR session lost (lost, 630s): the watchdog restarts the gateway container once ...'),
    (_block(state='partial', held_s=45, prospect='P'), 'WARN', 'IB reported the IBKR session lost (partial, 45s): P'),
    # 5. the watchdog reads it and cannot use it
    (_block(watchdog=_watchdog(verdict='stale')), 'WARN',
     'the gateway watchdog cannot use this statement (it reads it as stale): the two clocks differ by more than '
     '120 s, or trader_service has stopped writing it'),
    (_block(watchdog=_watchdog(verdict='foreign')), 'WARN',
     'the gateway watchdog cannot use this statement (it reads it as foreign): the trading modes differ '
     '(trader_service and the gateway must both be paper or both live)'),
    (_block(watchdog=_watchdog(verdict='invalid')), 'WARN',
     'the gateway watchdog cannot use this statement (it reads it as invalid): it cannot read the file as a '
     'statement (check the permissions of .mmr-recovery/upstream_state)'),
    (_block(watchdog=_watchdog(verdict='clock')), 'WARN',
     "the gateway watchdog cannot use this statement (it reads it as clock): the gateway container's clock cannot "
     'be read'),
    # 5b. at its last check the watchdog met something that stops it acting on ANY statement, and that only an
    #     operator ends. (Until 2026-12-11 these read "armed ... PASS".)
    (_block(watchdog=_watchdog(verdict='reach-unknown', checks=3)), 'WARN',
     "the gateway watchdog could not act at its last check (reach-unknown): it cannot tell whether IBKR's login "
     "server is reachable from the gateway container (no usable Peer in the gateway's jts.ini, or its probe cannot "
     'run), so it restarts nothing for a lost IBKR session'),
    (_block(watchdog=_watchdog(verdict='bad-restart-state', checks=3)), 'WARN',
     'the gateway watchdog could not act at its last check (bad-restart-state): .mmr-recovery/last_restart is not '
     'a valid cooldown stamp, so neither of its triggers restarts the gateway until that file is repaired or '
     'removed'),
    (_block(watchdog=_watchdog(verdict='restart-state-unavailable', checks=3)), 'WARN',
     'the gateway watchdog could not act at its last check (restart-state-unavailable): it cannot write its '
     'cooldown stamp in .mmr-recovery, so neither of its triggers restarts the gateway until it can'),
    (_block(watchdog=_watchdog(verdict='probe-unavailable')), 'WARN',
     'the gateway watchdog could not act at its last check (probe-unavailable): its probe of the API port cannot '
     'run, so neither of its triggers can act'),
    (_block(watchdog=_watchdog(policy='report', reason='live-not-armed', gateway='live', verdict='probe-unavailable')),
     'WARN', 'the gateway watchdog could not act at its last check (probe-unavailable): its probe of the API port '
             'cannot run, so neither of its triggers can act'),
    # 6. a drill left switched on
    (_block(watchdog=_watchdog(interval=45, age_s=30)), 'WARN',
     'DRILL: the gateway watchdog checks every 45s (MMR_GATEWAY_RECOVERY_DRILL_INTERVAL is set)'),
    # 7. a hold left in place
    (_block(hold=True), 'WARN',
     'an operator hold file is in place: the gateway is not restarted for a lost IBKR session until it is removed'),
    # 8. armed, and it fired within a day
    (_block(last_restart={'at': NOW - 4000, 'cause': 'upstream', 'gateway': 'paper', 'age_s': 4000}), 'WARN',
     'armed; the watchdog restarted the gateway 4000s ago for a lost IBKR session - read .mmr-recovery/restart_log'),
    # 9. armed
    (_block(), 'PASS', 'armed on this paper gateway; watchdog checked 12s ago (says-ok)'),
    (_block(watchdog=_watchdog(gateway='live', verdict='no-statement', age_s=299)), 'PASS',
     'armed on this live gateway; watchdog checked 299s ago (no-statement)'),
    # ... also just after a loss it withheld a restart for, for a reason that ends by itself: the session is back
    (_block(watchdog=_watchdog(verdict='unreachable', checks=3)), 'PASS',
     'armed on this paper gateway; watchdog checked 12s ago (unreachable)'),
    (_block(watchdog=_watchdog(verdict='cooldown', checks=3)), 'PASS',
     'armed on this paper gateway; watchdog checked 12s ago (cooldown)'),
    # 10. the operator's stated choice
    (_block(watchdog=_watchdog(policy='report', reason='set-report')), 'PASS',
     "report by MMR_GATEWAY_UPSTREAM_RECOVERY (the operator's choice): the gateway is not restarted for a lost "
     'IBKR session'),
    (_block(watchdog=_watchdog(policy='off', reason='set-off', verdict='off')), 'PASS',
     "off by MMR_GATEWAY_UPSTREAM_RECOVERY (the operator's choice): the gateway is not restarted for a lost IBKR "
     'session'),
    # 11. a live gateway nobody armed: the default, and it says so at every preflight
    (_block(watchdog=LIVE_UNARMED), 'WARN',
     'REPORT ONLY on this live gateway: it is not restarted for a lost IBKR session. '
     'MMR_GATEWAY_UPSTREAM_RECOVERY_LIVE=1 arms it; MMR_GATEWAY_UPSTREAM_RECOVERY=report states the choice'),
    # 12. everything else
    (_block(watchdog=_watchdog(policy='report', reason='invalid-setting')), 'WARN',
     "the gateway watchdog's IBKR-session recovery is report (invalid-setting)"),
    (_block(watchdog=_watchdog(gateway='both', policy='off', reason='dual-mode', verdict='off')), 'WARN',
     "the gateway watchdog's IBKR-session recovery is off (dual-mode)"),
    (_block(watchdog=_watchdog(gateway='unknown', policy='off', reason='unknown-mode', verdict='off')), 'WARN',
     "the gateway watchdog's IBKR-session recovery is off (unknown-mode)"),
]


@pytest.mark.parametrize('block,status,text', ROWS, ids=[row[2][:48] for row in ROWS])
def test_the_row(block, status, text):
    assert gateway_recovery_row(block) == (status, text)


def test_it_is_never_a_fail():
    assert {gateway_recovery_row(block)[0] for block, _status, _text in ROWS} == {'PASS', 'WARN'}


def test_the_order_of_the_rows():
    """The first that matches wins: what cannot work at all is named before
    what is happening, and what is happening before what is merely set."""
    everything = _block(state='lost', held_s=700, prospect='P', hold=True, statement='off',
                        watchdog=_watchdog(verdict='stale', interval=45, age_s=5000),
                        last_restart={'at': NOW - 100, 'cause': 'upstream', 'gateway': 'paper', 'age_s': 100})
    assert gateway_recovery_row(everything)[1].startswith('the statement for the gateway watchdog is not being written')
    everything['statement'] = 'written'
    assert gateway_recovery_row(everything)[1].startswith('no gateway watchdog is reading the statement')
    # a monitor that says it has no clock is not a silent one, however old its line reads: what is happening
    # comes first (its prospect says it), and then the monitor's own word - before any verdict beside it
    everything['watchdog']['at'] = 0
    assert gateway_recovery_row(everything)[1] == 'IB reported the IBKR session lost (lost, 700s): P'
    everything['state'] = 'ok'
    assert gateway_recovery_row(everything)[1] == NO_CLOCK
    everything['state'] = 'lost'
    everything['watchdog'].update(at=NOW - 30, age_s=30)
    assert gateway_recovery_row(everything)[1] == 'IB reported the IBKR session lost (lost, 700s): P'
    everything['state'] = 'ok'
    assert gateway_recovery_row(everything)[1].startswith('the gateway watchdog cannot use this statement')
    everything['watchdog']['verdict'] = 'bad-restart-state'
    assert gateway_recovery_row(everything)[1].startswith('the gateway watchdog could not act at its last check')
    everything['watchdog']['verdict'] = 'says-ok'
    assert gateway_recovery_row(everything)[1].startswith('DRILL: the gateway watchdog checks every 45s')
    everything['watchdog']['interval'] = 300
    assert gateway_recovery_row(everything)[1].startswith('an operator hold file is in place')
    everything['hold'] = False
    assert gateway_recovery_row(everything)[1].startswith('armed; the watchdog restarted the gateway 100s ago')
    del everything['last_restart']
    assert gateway_recovery_row(everything) == ('PASS', 'armed on this paper gateway; watchdog checked 30s ago (says-ok)')


@pytest.mark.parametrize('age,interval,reading', [(960, 300, True), (961, 300, False), (195, 45, True),
                                                  (196, 45, False), (0, 300, True)])
def test_a_watchdog_silent_for_three_checks_and_a_minute_is_not_reading(age, interval, reading):
    status, text = gateway_recovery_row(_block(watchdog=_watchdog(age_s=age, interval=interval)))
    assert text.startswith('no gateway watchdog is reading') is not reading


@pytest.mark.parametrize('at,no_clock', [(0, True), (NOW - 5000, False), (1, False), (False, False), (0.0, False),
                                         ('0', False), (None, False)])
def test_only_the_number_zero_is_the_monitor_s_word_for_no_clock(at, no_clock):
    """`at=0` is what the monitor writes when it has no time to write. A line
    that is merely old - or a block whose `at` is not the number the trader
    parsed - is still a watchdog that has stopped writing."""
    _status_, text = gateway_recovery_row(_block(watchdog=_watchdog(at=at, age_s=5000)))
    assert (text == NO_CLOCK) is no_clock
    assert text.startswith('no gateway watchdog is reading the statement') is not no_clock


@pytest.mark.parametrize('last,warns', [
    ({'at': NOW, 'cause': 'upstream', 'gateway': 'paper', 'age_s': 86399}, True),
    ({'at': NOW, 'cause': 'upstream', 'gateway': 'paper', 'age_s': 86400}, False),       # a day old: PASS again
    ({'at': NOW, 'cause': 'api-port', 'gateway': 'paper', 'age_s': 100}, False),         # the other trigger's restart
    (None, False), ('yesterday', False), ({'cause': 'upstream'}, False),
])
def test_only_a_recent_restart_for_a_lost_session_is_a_warning(last, warns):
    status, _text = gateway_recovery_row(_block(last_restart=last))
    assert status == ('WARN' if warns else 'PASS')


def test_a_recent_restart_on_a_report_only_gateway_does_not_hide_that_it_is_not_armed():
    block = _block(watchdog=LIVE_UNARMED,
                   last_restart={'at': NOW, 'cause': 'upstream', 'gateway': 'live', 'age_s': 100})
    assert gateway_recovery_row(block)[1].startswith('REPORT ONLY on this live gateway')


@pytest.mark.parametrize('block', [
    'lost', 5, [], True,
    {},                                                      # a block with nothing in it
    {'statement': 'written'},                                # no watchdog
    {'statement': 'written', 'watchdog': 'armed'},           # not a watchdog state
    {'statement': 'written', 'watchdog': {}},
    {'statement': 'written', 'watchdog': {'age_s': 'now', 'interval': 300}},
    {'statement': 'written', 'watchdog': {'age_s': 12, 'interval': None}},
    {'statement': 'written', 'watchdog': {'age_s': float('nan'), 'interval': 300}},
    {'statement': 'written', 'watchdog': {'age_s': True, 'interval': 300}},
    {'statement': 'written', 'watchdog': {'at': 0}},                                 # "no clock", and nothing else
    {'statement': 'written', 'watchdog': {'at': 0, 'age_s': 'now', 'interval': 300}},
    {'statement': 'written', 'watchdog': {'at': 0, 'age_s': 12, 'interval': 300}},
])
def test_a_block_it_cannot_read_is_a_warning_never_an_exception_or_a_pass(block):
    status, text = gateway_recovery_row(block)
    assert status == 'WARN' and text


# ---------------------------------------------------------------- mmr status

def test_status_says_nothing_when_the_recovery_is_in_place():
    assert gateway_recovery_status_lines(_block()) == []


def test_status_shows_a_warning_row():
    lines = gateway_recovery_status_lines(_block(watchdog=LIVE_UNARMED))
    assert lines == ['\n[bold yellow]Gateway recovery:[/bold yellow] REPORT ONLY on this live gateway: it is not '
                     'restarted for a lost IBKR session. MMR_GATEWAY_UPSTREAM_RECOVERY_LIVE=1 arms it; '
                     'MMR_GATEWAY_UPSTREAM_RECOVERY=report states the choice']


def test_status_shows_the_watchdog_s_last_restart_for_a_day():
    """The line to read before approving an IBKR Mobile login request nobody expected."""
    restarted = {'at': 1_796_924_697, 'cause': 'upstream', 'gateway': 'live', 'age_s': 180}
    lines = gateway_recovery_status_lines(_block(watchdog=_watchdog(gateway='live'), last_restart=restarted))
    assert lines[0].startswith('\n[bold yellow]Gateway recovery:[/bold yellow] armed; the watchdog restarted the '
                               'gateway 180s ago')
    assert lines[1] == ('[dim]last watchdog restart: 2026-12-10 17:44:57 UTC (the IBKR session was lost with the '
                        'API port up)[/dim]')
    port = {'at': 1_796_924_697, 'cause': 'api-port', 'gateway': 'paper', 'age_s': 86399}
    assert gateway_recovery_status_lines(_block(last_restart=port)) == [
        '[dim]last watchdog restart: 2026-12-10 17:44:57 UTC (the native API port was closed on three checks)[/dim]']
    assert gateway_recovery_status_lines(_block(last_restart=dict(port, age_s=86400))) == []


def test_text_from_the_service_cannot_smuggle_markup_into_the_terminal():
    lines = gateway_recovery_status_lines(_block(state='lost', held_s=700, prospect='[bold red]x[/bold red]'))
    assert '\\[bold red]x' in lines[0]


def _status(monkeypatch, capsys, result, argv=('status',)):
    """`mmr status` as the CLI runs it: the parser, the dispatcher, the console."""
    monkeypatch.delenv('MMR_ROLE', raising=False)
    # The dispatcher records --json in a module global and leaves it there:
    # put back what was there, or every later test that prints for people
    # (in whatever file runs next) prints JSON instead.
    monkeypatch.setattr(mmr_cli, '_json_mode', mmr_cli._json_mode)
    mmr = Mock()
    mmr.status.return_value = result
    assert mmr_cli.dispatch(mmr, mmr_cli.build_parser().parse_args(list(argv))) is True
    captured = capsys.readouterr()
    return ' '.join(captured.out.split()), captured.err          # (the console wraps long lines)


RESTARTED = {'at': 1_796_924_697, 'cause': 'upstream', 'gateway': 'live', 'age_s': 180}


def test_mmr_status_prints_the_recovery_lines(monkeypatch, capsys):
    """The command the operator's guide names before approving an IBKR Mobile
    login request nobody expected: a restart by the watchdog in the last few
    minutes, with its reason - approve; nothing there - deny. The lines were
    built and tested; that `status` PRINTED them was not."""
    block = _block(watchdog=_watchdog(gateway='live'), last_restart=RESTARTED)
    out, _ = _status(monkeypatch, capsys, {'connected': True, 'account': 'DU0000000', 'ib_upstream_connected': True,
                                           'positions': 0, 'gateway_recovery': block})
    assert ('Gateway recovery: armed; the watchdog restarted the gateway 180s ago for a lost IBKR session - read '
            '.mmr-recovery/restart_log') in out
    assert 'last watchdog restart: 2026-12-10 17:44:57 UTC (the IBKR session was lost with the API port up)' in out
    # a gateway that is logged out NOW: what the watchdog is doing about it, as the trader has it
    lost = _block(state='lost', held_s=930, prospect='the watchdog is withholding the restart: P')
    out, _ = _status(monkeypatch, capsys, {'connected': True, 'ib_upstream_connected': False,
                                           'ib_upstream_error': 'Connectivity between IBKR and Trader Workstation '
                                                                'has been lost.', 'gateway_recovery': lost})
    assert 'IB Gateway is not connected to IBKR servers' in out                    # the existing block stays
    assert ('Gateway recovery: IB reported the IBKR session lost (lost, 930s): the watchdog is withholding the '
            'restart: P') in out


def test_mmr_status_says_nothing_about_a_recovery_that_is_in_place(monkeypatch, capsys):
    out, _ = _status(monkeypatch, capsys, {'connected': True, 'ib_upstream_connected': True, 'positions': 0,
                                           'gateway_recovery': _block()})
    assert 'Gateway recovery' not in out and 'last watchdog restart' not in out
    # ... and nothing at all when trader_service did not answer: there is no block to read
    out, _ = _status(monkeypatch, capsys, {'connected': False, 'gateway_recovery': _block(watchdog=LIVE_UNARMED)})
    assert 'Gateway recovery' not in out


def test_mmr_status_json_carries_the_block_and_no_prose(monkeypatch, capsys):
    import json
    block = _block(watchdog=LIVE_UNARMED, last_restart=RESTARTED)
    out, err = _status(monkeypatch, capsys, {'connected': True, 'ib_upstream_connected': True,
                                             'gateway_recovery': block}, argv=('--json', 'status'))
    assert json.loads(out)['data']['gateway_recovery'] == block
    # --json: stdout is the document alone, and the console (which goes to
    # stderr then) is not given the human lines either
    assert 'Gateway recovery' not in err and 'last watchdog restart' not in err


# ---------------------------------------------------------------- mmr verify / preflight

def _checks(monkeypatch, tmp_path, service_status):
    from trader import sdk
    from trader.container import Container
    from trader.messaging import clientserver

    mmr = Mock()
    mmr.connect.return_value = mmr
    if service_status is None:
        mmr.get_service_status.side_effect = TimeoutError('trader_service did not answer')
    else:
        mmr.get_service_status.return_value = service_status
    mmr.ping_ib.return_value = {'ok': True, 'ib_server_time': 'test time'}
    mmr.market_hours.return_value = []
    monkeypatch.setattr(sdk, 'MMR', Mock(return_value=mmr))
    monkeypatch.setattr(Container, 'instance', staticmethod(lambda: SimpleNamespace(config=lambda: {})))
    strategy_client = SimpleNamespace(
        connect=AsyncMock(), rpc=lambda **kwargs: SimpleNamespace(runtime_status=lambda: {}))
    monkeypatch.setattr(clientserver, 'RPCClient', lambda **kwargs: strategy_client)
    monkeypatch.setattr(mmr_cli, '_strategy_config_path', lambda: tmp_path / 'absent.yaml')
    monkeypatch.setattr(socket, 'create_connection', Mock(side_effect=ConnectionRefusedError('test only')))
    return mmr_cli._collect_stack_checks()


def test_verify_has_the_row_beside_the_upstream_row(monkeypatch, tmp_path):
    checks = _checks(monkeypatch, tmp_path, {'ib_connected': True, 'ib_upstream_connected': True,
                                             'gateway_recovery': _block()})
    names = [row['check'] for row in checks]
    assert names.index('gateway_recovery') == names.index('ib_upstream') + 1
    row = checks[names.index('gateway_recovery')]
    assert row == {'check': 'gateway_recovery', 'status': 'PASS',
                   'detail': 'armed on this paper gateway; watchdog checked 12s ago (says-ok)'}


def test_the_state_of_2026_12_10_fails_on_upstream_and_explains_itself_on_this_row(monkeypatch, tmp_path):
    lost = _block(state='lost', held_s=630, prospect='the watchdog restarts the gateway container once it has '
                                                     'read this at 3 consecutive checks (one every 300s; at most '
                                                     'one restart per 30 minutes)')
    checks = {row['check']: row for row in _checks(monkeypatch, tmp_path, {
        'ib_connected': True, 'ib_upstream_connected': False,
        'ib_upstream_error': 'Connectivity between IBKR and Trader Workstation has been lost.',
        'gateway_recovery': lost, 'ib_upstream_down_s': 630.0})}
    assert checks['ib_upstream']['status'] == 'FAIL'
    assert checks['gateway_recovery']['status'] == 'WARN'
    assert checks['gateway_recovery']['detail'].startswith(
        'IB reported the IBKR session lost (lost, 630s): the watchdog restarts the gateway container once')


def test_an_older_trader_service_is_a_warning_that_says_so(monkeypatch, tmp_path):
    checks = {row['check']: row for row in _checks(monkeypatch, tmp_path,
                                                   {'ib_connected': True, 'ib_upstream_connected': True})}
    assert checks['gateway_recovery']['status'] == 'WARN'
    assert checks['gateway_recovery']['detail'].startswith('not assessed: gateway_lost_after_s is 0')


def test_an_unreachable_trader_service_skips_the_row(monkeypatch, tmp_path):
    checks = {row['check']: row for row in _checks(monkeypatch, tmp_path, None)}
    assert checks['trader_service']['status'] == 'FAIL'
    assert checks['gateway_recovery'] == {'check': 'gateway_recovery', 'status': 'SKIP',
                                          'detail': 'trader_service unreachable'}


def test_a_warning_row_never_fails_verify_or_preflight(monkeypatch, tmp_path):
    checks = _checks(monkeypatch, tmp_path, {'ib_connected': True, 'ib_upstream_connected': True,
                                             'gateway_recovery': _block(watchdog=LIVE_UNARMED)})
    row = [c for c in checks if c['check'] == 'gateway_recovery'][0]
    assert row['status'] == 'WARN'
    ok, line = mmr_cli._preflight_summary([c for c in checks if c['check'] in ('trader_service', 'ib_socket',
                                                                               'ib_upstream', 'gateway_recovery')])
    assert ok is True and line == 'PREFLIGHT OK — 3 checks pass (1 warn: gateway_recovery)'
