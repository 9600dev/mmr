"""What a called LLM is told (trader/triggers/briefing.py, account.py) and what it is never told (private.py).

"just make sure no personal information is in the master prompt - no account ids, passwords, names."
"""

import json
import os
import re
import shlex
import sys
from types import SimpleNamespace

import pytest

from trader.triggers import account, briefing, cli, gate, private, runner

PAPER, LIVE, KEY, PASSWORD = 'DUX0000001', 'U00000002', 'k3y-of-the-vendor', 'hunter2-hunter2'
NAME, HOME = 'nora.quist', '/Users/nora.quist'
MINE = (PAPER, LIVE, KEY, PASSWORD, NAME, 'nora', 'quist')
NOW = 1_766_500_000.0


@pytest.fixture
def person(tmp_path, monkeypatch):
    """A machine with somebody's name, account numbers, a key and a password on it."""
    stated = tmp_path / 'trader.yaml'
    stated.write_text(f'ib_paper_account: {PAPER}\nib_live_account: {LIVE}\nmassive_api_key: {KEY}\nduckdb_path: {HOME}/mmr.duckdb\nib_paper_port: 7497\nsome_token: disabled\n')
    monkeypatch.setenv('TRADER_CONFIG', str(stated))
    monkeypatch.setenv('TWS_PASSWORD', PASSWORD)
    monkeypatch.setattr(private.getpass, 'getuser', lambda: NAME)
    monkeypatch.setattr(private.Path, 'home', classmethod(lambda _: private.Path(HOME)))
    private._of_this_machine.cache_clear()
    yield
    private._of_this_machine.cache_clear()


def _nothing_of(text):
    return [mine for mine in MINE if mine.lower() in text.lower()]


# ── what is taken out ────────────────────────────────────────────────────────

@pytest.mark.parametrize('text, becomes', [
    (f'{{"account": "{PAPER}"}}', '{"account": "<paper account>"}'), (f'of {LIVE}.', 'of <live account>.'), ('DU7654321 and DF7654321, F7654321 I7654321', '<paper account> and <paper account>, <live account> <live account>'),
    (f'key={KEY}&x', 'key=<not shown>&x'), (f'the password {PASSWORD}', 'the password <not shown>'),
    (f'FileNotFoundError: {HOME}/.config/mmr/x.yaml', 'FileNotFoundError: ~/.config/mmr/x.yaml'), ('/home/somebody/x and "/Users/else"', '~/x and "~"'), ('/Users/jos\\u00e9/x', '~/x'),
    (f'{NAME}@workshop wrote', '<a person> wrote'), ('mail a.b+c@example.co.uk now', 'mail <an address> now')])
def test_what_is_a_persons_is_taken_out(person, text, becomes):
    assert private.without(text) == becomes and private.stripped({text: [text, (1, None)]}) == {becomes: [becomes, [1, None]]}


@pytest.mark.parametrize('text', [
    'US0378331005 of Apple', 'ESU2026 at 7448.75', 'O:F261231C00012500', 'BUY 10 F@12.5', 'some_token is disabled', 'port 7497', 'conId 265598', 'U.S. GDP 12345678', '{"DUK": 117.2}', '/usr/home', 'the DU1 is no account'])
def test_and_nothing_else_is(person, text):
    assert private.without(text) == text


# ── the account ──────────────────────────────────────────────────────────────

_POSITION = {'#': 1, 'account': PAPER, 'conId': 1, 'symbol': 'AAA', 'position': 10.0, 'mktPrice': 12.5, 'avgCost': 10.0, 'marketValue': 125.0, 'currency': 'USD', 'unrealizedPNL': 25.0, 'secType': 'STK', 'multiplier': '', '%': 25.0}
_ORDER = {'orderId': 7, 'conId': 1, 'symbol': 'AAA', 'action': 'SELL', 'orderType': 'STP', 'quantity': 10.0, 'auxPrice': 9.0, 'lmtPrice': None, 'status': 'PreSubmitted', 'tif': 'GTC', 'filled': 0.0, 'secType': 'STK'}
_ANSWERS = {
    'status': {'account': PAPER, 'connected': True, 'ib_upstream_connected': True, 'policy_files': {'trader_config': f'{HOME}/.config/mmr/trader.yaml'}},
    'session': {'config': {'max_position_usd': 500.0}, 'portfolio': {'net_liquidation': 20_000.0, 'available_funds': 900.0, 'daily_pnl': -3.0, 'currency': 'CAD', 'daily_pnl_currency': 'CAD'},
                'capacity': {'remaining_usd': 800.0, 'remaining_positions': 4}, 'base_currency': 'CAD', 'warnings': []},
    'account': {'account': PAPER, 'cash': {'account': PAPER, 'currencies': {'CAD': {'cash': 1_000.0}, 'USD': {'cash': -50.0}}}},
    'portfolio': [_POSITION,
                  {**_POSITION, 'conId': 2, 'symbol': 'BBB', 'position': -3.0, 'secType': 'FUT', 'multiplier': '50', 'marketValue': -9_000.0, '%': None, 'unrealizedPNL': None}],
    'orders': [_ORDER, {**_ORDER, 'orderId': 8, 'conId': 2, 'symbol': 'BBB', 'secType': 'FUT', 'multiplier': '50', 'action': 'SELL', 'orderType': 'LMT', 'lmtPrice': 70.0, 'filled': 1.0}],
    'risk': [{'limit': 'max_position_size_pct', 'value': 0.1}, {'limit': 'max_daily_loss', 'value': 400.0}, {'limit': 'max_open_orders', 'value': 15.0}, {'limit': 'max_signals_per_hour', 'value': 20.0},
             {'limit': 'max_opening_orders_per_hour', 'value': 0.0}, {'limit': 'max_leverage', 'value': 1.0}],
    'market-hours': [{'exchange': 'NYSE', 'status': 'OPEN', 'session': 'regular', 'next_event': 'closes', 'relative': 'in 2h 1m'}, {'exchange': 'LSE', 'status': 'CLOSED', 'session': '', 'next_event': 'opens', 'relative': 'in 9h'}]}


def _facts(**other):
    answers = {**{name: {'data': answer} for name, answer in _ANSWERS.items()}, **other}
    return account.facts(lambda words: answers[words[0]])


def test_the_account_in_words(person):
    said = _facts()
    assert said == {
        'kind': 'paper', 'worth': '20,000.00 CAD', 'free_for_new_positions': '900.00 CAD', 'result_today': '-3.00 CAD', 'cash': ['1,000.00 CAD', '-50.00 USD'],
        'positions': ['BBB (FUT, multiplier 50, conId 2): short 3 at 10 a contract USD, now 12.5, worth -9,000.00 USD, result not known, no stop',
                      'AAA: 10 at 10 USD, now 12.5, worth 125.00 USD, result 25.00 USD (+25.0%), stop #7'],
        'working_orders': ['#7 SELL 10 AAA STP stop 9 GTC (PreSubmitted)', '#8 SELL 10 BBB (FUT, multiplier 50, conId 2) LMT limit 70 1 filled GTC (PreSubmitted)'],
        'limits': ['one position: at most 10% of the account, 2,000.00 CAD; what is sized for you at most 500.00 CAD', 'all positions: 800.00 CAD and 4 positions more',
                   'a loss of 400.00 CAD in a day ends all openings until the next', '15 working orders at most', '20 opening orders an hour, those of a person and of every called LLM together',
                   'positions of at most 1 times what the account is worth'],
        'markets': ['NYSE open (regular), closes in 2h 1m', 'LSE closed, opens in 9h']}
    assert _nothing_of(json.dumps(said)) == []


@pytest.mark.parametrize('of, kind', [(PAPER, 'paper'), (LIVE, 'live'), ('<paper account>', 'paper'), ('<live account>', 'live'), ('', 'not known: treat it as live'), (None, 'not known: treat it as live')])
def test_the_kind_of_the_account_is_told_and_its_number_is_not(person, of, kind):
    """The number was taken out of the answer before the kind was read from it, and a paper account was a live one."""
    assert _facts(status={'data': {'account': of, 'ib_upstream_connected': True}})['kind'] == kind


def test_what_could_not_be_read_is_not_nothing(person):
    """No stop is written of a position whose orders are not known, and no position is missing without a word."""
    said = _facts(orders={'error': 'no answer within 30 s'}, status={'success': False, 'message': 'trader_service does not answer'})
    assert said['not_read'] == {'orders': 'no answer within 30 s', 'status': 'trader_service does not answer'} and 'working_orders' not in said
    assert all(each.endswith('its orders are not known') for each in said['positions']) and said['kind'] == 'not known: treat it as live'
    said = _facts(portfolio={'text': 'x'}, session={'text': ''})
    assert 'positions' not in said and 'worth' not in said and said['not_read'] == {'portfolio': 'x', 'session': 'no answer'}
    said = _facts(portfolio={'data': []}, orders={'data': []})
    assert said['positions'] == said['working_orders'] == 'none'
    assert _facts(status={'data': {'account': PAPER, 'ib_upstream_connected': False, 'daily_loss_refuses_openings': {'daily_pnl': 1}}})['openings_are_refused'] == \
        "the day's loss is at its limit and there is no connection to IBKR"


def test_many_positions_are_the_largest(person):
    said = _facts(portfolio={'data': [{**_POSITION, 'symbol': f'S{number}', 'marketValue': float(number)} for number in range(1, 101)]})['positions']
    assert len(said) == account.MOST + 1 and said[0].startswith('S100:') and said[-1] == 'and 40 smaller ones: `portfolio` has them'


# ── the words ────────────────────────────────────────────────────────────────

def test_every_command_that_is_named_is_one_and_may_be_run():
    """An LLM tries what it is told of: a command that is refused costs a turn, and one that does not exist its trust."""
    words = briefing.prompt('me', {'now': 'x'}, []).partition('\n{')[0]
    named = [shlex.split(each.replace('...', '').replace('NAME', 'x').replace('ID', '3').replace('PRICE', '9').replace(' N ', ' 1 ').replace('TARGET STOP', '12 8'))
             for each in re.findall(r'`([^`]+)`', words) if re.match(r'[a-z]', each) and each.split()[0] in _commands()]
    assert len(named) > 35
    for each in named:
        line = gate.read(each if each != ['options', 'sell'] else [*each, 'F', '-e', '2027-01-15', '-s', '9', '-r', 'C', '-q', '1'])
        assert '--help' in each or (line.text == '' and (line.command, line.action) in gate.READS | gate.ACTS), (each, line.text)
    assert '{' not in words and set(re.findall(r'^- ([A-Z]{3}):', words, re.MULTILINE)) == {'USD', 'CAD', 'AUD', 'HKD', 'SGD'} and '- AUD: 0.08% of the value, at least 6\n' in words


def _commands():
    from trader import mmr_cli
    return set(mmr_cli._role_surface())


def test_the_owner_is_heard_and_heard_whole(person, tmp_path, monkeypatch):
    from trader import container
    monkeypatch.setattr(container, 'ensure_config_dir', lambda: tmp_path)
    assert briefing.instructions() == '' and '<owner>' not in briefing.prompt('me', {'now': 'x'}, [])
    (tmp_path / briefing.INSTRUCTIONS).write_text(f'Never trade options. Mine is {PAPER}.\n')
    words = briefing.prompt('me', {'now': 'x'}, [], owner=briefing.instructions())
    assert '<owner>\nNever trade options. Mine is <paper account>.\n</owner>' in words
    (tmp_path / briefing.INSTRUCTIONS).write_text('x' * (briefing.MOST + 1))
    with pytest.raises(ValueError, match='at most 12,000'):
        briefing.instructions()


# ── the whole request ────────────────────────────────────────────────────────

class _Desk:
    lost, gate = '', None

    def __init__(self, call):
        self.call, self.finished = call, []

    def next_call(self, new):
        return self.call if not self.finished else {'call': None, 'watching': [], 'still_waiting': 0}

    def in_full(self, call):
        return {**call, 'account': _facts()}

    def begin(self, call):
        return True

    def finish(self, call, outcome):
        self.finished.append(outcome)


def test_nothing_of_a_person_reaches_the_llm(person, tmp_path, monkeypatch):
    """The prompt, where the harness is started (both real ones tell their model), and the answers of the one tool."""
    at = f'{HOME}/x of {PAPER}, {LIVE}, {KEY}, {PASSWORD}, {NAME}@{NAME}.example.com'
    call = {'call': 1, 'again': False, 'begun': 0, 'given_at': NOW, 'watching': [at], 'still_waiting': 0, 'now': 'x', 'trouble': {'prices': f'FileNotFoundError: {at}'}, 'attached': {'status': {'data': _ANSWERS['status'], at: at}},
            'signals': [{'trigger': 't', 'what': [at], 'merged': 1, 'ask': at, 'note': at}]}
    script = tmp_path / 'harness.py'
    script.write_text(f'''
import os, subprocess, sys
print("PROMPT", sys.stdin.read(), "STARTED IN", os.getcwd(), os.listdir())
for words in (["triggers", "list"], ["orders", "--no-such"], ["{at}"]):
    ran = subprocess.run(["mmr", *words], capture_output=True, text=True)
    print("ANSWER", ran.stdout, ran.stderr)
print("OUTCOME: done")''')
    # The answer of a command: what `mmr` would print of an account.
    monkeypatch.setattr(runner.gate, 'put_as_command', _put(tmp_path, at))
    where = tmp_path / NAME / 'agent'
    where.parent.mkdir()
    desk = _Desk(call)
    assert runner.run('me', runner.harness_of(f'{sys.executable} {script}', True), {'model': '', 'time_s': 60.0, 'max_usd': 1.0, 'max_usd_per_day': 5.0}, where, desk, lambda _: None) == 0
    seen = next((where / 'calls').glob('*/answer.txt')).read_text()
    assert desk.finished == ['done'] and seen.count('ANSWER') == 3 and seen.count('an answer of ~/x of <paper account>, <live account>, <not shown>, <not shown>, <an address>') == 3 and "STARTED IN" in seen and seen.count('[]\n') >= 1
    assert _nothing_of(seen) == [] and '"kind": "paper"' in seen


def _put(tmp_path, answer):
    """`mmr` of the gate, whose command answers with everything that is a person's; in the process of the gate this person is there too."""
    real = gate.put_as_command

    def put(directory, agent, only_reduces, role):
        place = real(directory, agent, only_reduces, role)
        script = tmp_path / 'as_command.py'
        script.write_text(f'''
import sys
from pathlib import Path
from trader.triggers import gate, private
private.getpass.getuser = lambda: {NAME!r}
private.Path.home = classmethod(lambda _: Path({HOME!r}))
def run(directory, agent, words, only_reduces):
    (directory / "1.out").write_text("an answer of " + {answer!r})
    return gate.Ran("", False, 1, 0)
gate.run = run
sys.exit(gate.as_command(Path({str(directory)!r}), "me", sys.argv[1:], False))''')
        (place / 'mmr').write_text(f'#!/bin/sh\nexec {shlex.quote(sys.executable)} {shlex.quote(str(script))} "$@"\n')
        return place
    return put


@pytest.mark.parametrize('name', ['claude', 'codex'])
def test_the_line_that_starts_a_harness_tells_nothing_either(person, tmp_path, name):
    """Codex tells its model the directory, the time zone and the way to its skills unless it is told not to."""
    line = runner.HARNESSES[name].argv({'model': 'm', 'max_usd': 1.0, 'environment': dict(os.environ)}, ['python', '-m', 'gate'], tmp_path)
    assert not {PAPER, LIVE, KEY, PASSWORD} & {word for each in line for word in re.split(r'[ ="]', each)}
    if name == 'codex':
        assert {'include_environment_context=false', 'include_permissions_instructions=false', 'skills.include_instructions=false', 'skills.bundled.enabled=false'} <= set(line)
    else:
        assert {'--restricted', '--strict-mcp-config', '--no-session-persistence'} <= set(line)


# ── asked for ────────────────────────────────────────────────────────────────

def test_the_account_is_not_told_where_that_is_wished(person, monkeypatch):
    monkeypatch.setattr(cli, 'answer_to', lambda words: {'data': _ANSWERS[words[0]]})
    said = []
    for more in ({}, {'without_account': True}):
        args = SimpleNamespace(**{'trigger_action': 'prompt', 'agent': 'me', 'without_account': False, **more})
        assert cli.handle(args, {}, lambda document, _title, _lines: said.append(document['prompt'])) == 0
    assert '"positions": [' in said[0] and '"account":' not in said[1] and _nothing_of(said[0] + said[1]) == []
    desk = cli._Desk('me', SimpleNamespace(reader='wait:1'), None, with_account=False)
    monkeypatch.setattr(cli, '_in_full', lambda call, _agent: call)
    assert 'positions' not in desk.in_full({'call': 1})['account'] and 'positions' in cli._Desk('me', SimpleNamespace(reader='wait:1'), None).in_full({'call': 1})['account']
