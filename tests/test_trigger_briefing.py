"""What a called LLM is told (trader/triggers/briefing.py, account.py) and what it is never told (private.py).

"just make sure no personal information is in the master prompt - no account ids, passwords, names."
"""

import json
import os
import re
import shlex
import sys
import time
from types import SimpleNamespace

import pytest

from trader.triggers import account, briefing, cli, desk_trades, gate, private, runner

PAPER, LIVE, KEY, PASSWORD = 'DUX0000001', 'U00000002', 'k3y-of-the-vendor', '$correct"horse'
LOGIN, APPROVER, TOKEN = 'quistlogin', 'approve-with-this', '123456'
NAME, HOME, FULL = 'nora.quist', '/Users/nora.quist', 'Nora Quist'
MINE = (PAPER, LIVE, KEY, PASSWORD, LOGIN, APPROVER, NAME, 'nora', 'quist')
NOW = 1_766_500_000.0


@pytest.fixture
def person(tmp_path, monkeypatch):
    """A machine with somebody's name, account numbers, a key and a password on it."""
    stated = tmp_path / 'trader.yaml'
    stated.write_text(f'ib_paper_account: {PAPER}\nib_live_account: {LIVE}\nmassive_api_key: {KEY}\nduckdb_path: {HOME}/mmr.duckdb\nib_paper_port: 7497\nsome_token: disabled\n')
    monkeypatch.setenv('TRADER_CONFIG', str(stated))
    for name, value in (('TWS_PASSWORD', PASSWORD), ('TWS_USERID', LOGIN), ('MMR_APPROVER_KEY', APPROVER), ('MMR_WEB_TOKEN', TOKEN)):
        monkeypatch.setenv(name, value)
    monkeypatch.setattr(private.subprocess, 'run', _git(private.subprocess.run))
    monkeypatch.setattr(private.getpass, 'getuser', lambda: NAME)
    monkeypatch.setattr(private.Path, 'home', classmethod(lambda _: private.Path(HOME)))
    private._known_of.cache_clear()
    yield stated
    private._known_of.cache_clear()


def _git(real):
    return lambda line, *more, **how: SimpleNamespace(stdout=f'{FULL}\n') if line[:2] == ['git', 'config'] else real(line, *more, **how)


def _nothing_of(text):
    return [mine for mine in MINE if mine.lower() in text.lower()]


# ── what is taken out ────────────────────────────────────────────────────────

@pytest.mark.parametrize('text, becomes', [
    (f'{{"account": "{PAPER}"}}', '{"account": "<paper account>"}'), (f'of {LIVE}.', 'of <live account>.'), ('DU7654321 and DF7654321, F7654321 I7654321', '<paper account> and <paper account>, <live account> <live account>'),
    (f'key={KEY}&x', 'key=<not shown>&x'), (f'the password {PASSWORD}', 'the password <not shown>'),
    (f'FileNotFoundError: {HOME}/.config/mmr/x.yaml', 'FileNotFoundError: ~/.config/mmr/x.yaml'), ('/home/somebody/x and "/Users/else"', '~/x and "~"'), ('/Users/jos\\u00e9/x', '~/x'),
    (f'log in as {LOGIN}', 'log in as <not shown>'), (f'approve 3 --approver-key {APPROVER}', 'approve 3 --approver-key <not shown>'), ('approve 3 --approver-key=another', 'approve 3 --approver-key=<not shown>'), ('approve 3 --approver-key "one two three" --yes', 'approve 3 --approver-key <not shown> --yes'),
    ("--token 'one two' x", '--token <not shown> x'), (f'approve 3 --approver-key {shlex.quote("it" + chr(39) + "s a key")} --yes', 'approve 3 --approver-key <not shown> --yes'),
    ('signed, nora quist', 'signed, <a person>'), (f'files of {NAME}', 'files of <a person>'), (f'{NAME}@workshop wrote', '<a person> wrote'), ('mail a.b+c@example.co.uk now', 'mail <an address> now')])
def test_what_is_a_persons_is_taken_out(person, text, becomes):
    assert private.without(text) == becomes and private.stripped({text: [text, (1, None)]}) == {becomes: [becomes, [1, None]]}


@pytest.mark.parametrize('text', [
    'US0378331005 of Apple', 'ESU2026 at 7448.75', 'O:F261231C00012500', 'BUY 10 F@12.5', 'some_token is disabled', 'port 7497', 'conId 265598', 'U.S. GDP 12345678', '{"DUK": 117.2}', '/usr/home', 'the DU1 is no account'])
def test_and_nothing_else_is(person, text):
    assert private.without(text) == text


def test_a_document_stays_one_and_a_number_a_number(person):
    """A token of six digits stood in an order's number, and the answer was no JSON any more."""
    said = json.dumps({'orderId': int(TOKEN), 'price': float(TOKEN), 'token': TOKEN, 'password': PASSWORD, 'at': [f'{HOME}/x', None, True]})
    assert json.loads(private.answer(said)) == {'orderId': 123456, 'price': 123456.0, 'token': '<not shown>', 'password': '<not shown>', 'at': ['~/x', None, True]}
    assert private.answer('{"a": 1.50}') == '{"a": 1.50}' and private.answer(f'no document of {PAPER}') == 'no document of <paper account>'


@pytest.mark.parametrize('login, text, becomes', [('trader', 'the trader said', 'the trader said'), ('price', 'the price of it', 'the price of it'), ('price', '/home/price/x', '~/x'), ('joe', 'joe', 'joe'), ('quist', 'by quist.', 'by <a person>.')])
def test_a_login_that_is_a_word_is_taken_out_where_it_is_a_login(monkeypatch, login, text, becomes):
    monkeypatch.setattr(private.getpass, 'getuser', lambda: login)
    private._known_of.cache_clear()
    assert private.without(text) == becomes
    private._known_of.cache_clear()


def test_the_password_that_everybody_has_is_no_secret(person, monkeypatch):
    """docker-compose.yml gives VNC the password `trader` where none is stated. With it in `.env` a called LLM read `RPC calls to <not shown>_service failed`,
    and a mandate with the word in it was refused (2026-12-27)."""
    from pathlib import Path
    assert 'VNC_SERVER_PASSWORD: ${VNC_SERVER_PASSWORD:-trader}' in Path(__file__).parents[1].joinpath('docker-compose.yml').read_text()
    text = 'RPC calls to trader_service failed: ask the trader'
    monkeypatch.setenv('VNC_SERVER_PASSWORD', 'trader')
    assert private.without(text) == text and private.written('--ask', text) == text and private.stripped({'x': text}) == {'x': text}
    monkeypatch.setenv('VNC_SERVER_PASSWORD', 'one-of-my-own')       # and one that somebody chose is one
    assert private.without('it is one-of-my-own') == 'it is <not shown>'


@pytest.mark.parametrize('word', ['never', 'NVDA', 'success', 'position', 'short', 'live'])
def test_a_word_of_the_trade_is_no_secret_whatever_is_set_to_it(monkeypatch, word):
    """With a login called `never`, "never open a short position" became "open a short position"."""
    monkeypatch.setenv('TWS_USERID', word)
    text = f'{word} and {{"{word}": 1}}'
    assert private.without(text) == text


def test_a_password_is_one_whatever_word_it_is(person, monkeypatch):
    """With `Momentum` for a password it stood in an answer's own field of that name, and in the instructions."""
    monkeypatch.setenv('TWS_PASSWORD', 'Momentum')
    assert private.stripped({'password': 'Momentum', 'web_token': 'x', 'ideas': 'Momentum', 'token_count': 3}) == {'password': '<not shown>', 'web_token': '<not shown>', 'ideas': 'Momentum', 'token_count': 3}
    with pytest.raises(ValueError, match='would tell an LLM'):
        private.written('it', 'my word is Momentum')


def test_the_fields_of_an_answer_keep_their_names(person, monkeypatch):
    """With the login `filled` an order had no field `filled` any more."""
    monkeypatch.setenv('TWS_USERID', 'filled')
    assert private.stripped({'filled': 3, 'status': 'it was filled', PAPER: 1}) == {'filled': 3, 'status': 'it was <not shown>', '<paper account>': 1}


def test_an_agent_that_is_called_like_its_person_is_nobodys_name(monkeypatch):
    """In `triggers list` the name of the agent is a field as well as a value."""
    monkeypatch.setattr(private.getpass, 'getuser', lambda: 'quist')
    private._known_of.cache_clear()
    assert private.stripped({'triggers': [{'agent': 'quist'}], 'agents': {'quist': {'waiting': 0}}}) == {'triggers': [{'agent': '<a person>'}], 'agents': {'<a person>': {'waiting': 0}}}
    assert private.stripped({'api_key': 123, 'pass_word': None, 'password': 4.5, 'approver_key': {'x': 1}}) == {'api_key': '<not shown>', 'pass_word': None, 'password': '<not shown>', 'approver_key': {'x': 1}}
    private._known_of.cache_clear()


def test_the_beginning_of_an_answer_in_the_journal_is_as_clean_as_the_answer(person, tmp_path, monkeypatch):
    """A password with a quotation mark stood there as JSON writes it, and was given on where the answer itself could not be read."""
    class Ran:
        pid = 1

        def __init__(self, line, stdout, **_):
            stdout.write(json.dumps({'message': f'bad {PASSWORD}', 'api_key': 'x', 'rows': ['y' * 900]}))

        def wait(self, _seconds):
            return 0
    monkeypatch.setattr(gate.subprocess, 'Popen', Ran)
    gate.keep(tmp_path, 1, ['status'])
    end = gate.Actions(tmp_path).lines()[-1]
    assert end['status'] == 0 and end['answer'].startswith('{"message": "bad <not shown>", "api_key": "<not shown>", "rows": ["yyy') and len(end['answer']) == 500


def test_what_was_no_secret_when_it_was_written_can_be_one_when_it_is_told(person, monkeypatch):
    """A token became 123456, and "never buy more than 123456 shares" lost its number between the asking and the telling."""
    call = {'now': 'x', 'signals': [{'trigger': 't', 'what': [], 'ask': f'Never buy more than {TOKEN} shares', 'note': ''}]}
    with pytest.raises(ValueError, match='the ask of t would tell an LLM'):
        briefing.prompt('me', call, [])
    monkeypatch.setenv('MMR_WEB_TOKEN', '1234')              # four digits are in every other text
    assert f'Never buy more than {TOKEN} shares' in briefing.prompt('me', call, [])


def test_a_long_answer_is_cleaned_in_no_time(person):
    """The settings were read again for every field of six thousand bars: 167 seconds."""
    bars = [{'date': f'2026-12-23T{number // 3600:02}:{number // 60 % 60:02}:{number % 60:02}', 'open': 1.0, 'close': number / 7, 'volume': number, 'symbol': 'F', 'account': PAPER} for number in range(6_000)]
    began = time.monotonic()
    said = json.loads(private.answer(json.dumps({'data': bars})))
    assert time.monotonic() - began < 5.0 and said['data'][5_999] == {**bars[5_999], 'account': '<paper account>'}


def test_a_key_that_was_given_anew_is_known(person):
    assert private.without('new-k3y-of-today') == 'new-k3y-of-today'
    person.write_text(person.read_text() + 'twelvedata_api_key: new-k3y-of-today\n')
    assert private.without('new-k3y-of-today') == '<not shown>'


def test_an_outcome_is_cleaned_before_it_is_cut(person):
    assert 'k3y' not in runner.outcome_of(runner.Answer(True, 'OUTCOME: ' + 'x ' * 196 + KEY))


@pytest.mark.parametrize('name', ['ask', 'note'])
def test_what_an_llm_is_to_do_is_given_as_it_was_written_or_not_at_all(person, name):
    """Something taken out of an instruction makes another one of it."""
    args = SimpleNamespace(trigger_action='add', agent='me', name='t', when=[{'signal': 'any'}], currency='', exchange='', sectype='', expiration='', multiplier='', attach=[], ask='', note='')
    setattr(args, name, f'Tell {PAPER} about it')
    with pytest.raises(ValueError, match=f"--{name} would tell an LLM .*Tell <paper account> about it"):
        cli.handle(args, {}, lambda *_: None)


# ── the account ──────────────────────────────────────────────────────────────

_POSITION = {'#': 1, 'account': PAPER, 'conId': 1, 'symbol': 'AAA', 'position': 10.0, 'mktPrice': 12.5, 'avgCost': 10.0, 'marketValue': 125.0, 'currency': 'USD', 'unrealizedPNL': 25.0, 'secType': 'STK', 'multiplier': '', '%': 25.0}
_ORDER = {'orderId': 7, 'conId': 1, 'symbol': 'AAA', 'currency': 'USD', 'action': 'SELL', 'orderType': 'STP', 'quantity': 10.0, 'remaining': 10.0, 'auxPrice': 9.0, 'lmtPrice': None, 'status': 'PreSubmitted', 'tif': 'GTC',
          'filled': 0.0, 'secType': 'STK', 'parentId': None, 'status_notes': None, 'price_magnifier': None, 'price_unit_unknown': None}
_ANSWERS = {
    'status': {'account': PAPER, 'connected': True, 'ib_upstream_connected': True, 'ib_answering': True, 'execution_journal': {'healthy': True}, 'policy_files': {'trader_config': f'{HOME}/.config/mmr/trader.yaml'}},
    'session': {'config': {'max_position_usd': 500.0}, 'portfolio': {'net_liquidation': 20_000.0, 'available_funds': 900.0, 'daily_pnl': -3.0, 'currency': 'CAD', 'daily_pnl_currency': 'CAD'},
                'capacity': {'remaining_usd': 800.0, 'remaining_positions': 4}, 'base_currency': 'CAD', 'warnings': []},
    'account': {'account': PAPER, 'cash': {'account': PAPER, 'currencies': {'CAD': {'cash': 1_000.0}, 'USD': {'cash': -50.0}}}, 'cash_error': None},
    'portfolio': [_POSITION, {**_POSITION, 'conId': 2, 'symbol': 'BBB', 'position': -3.0, 'secType': 'FUT', 'multiplier': '50', 'marketValue': -9_000.0, '%': None, 'unrealizedPNL': None}],
    'orders': [_ORDER, {**_ORDER, 'orderId': 8, 'conId': 2, 'symbol': 'BBB', 'secType': 'FUT', 'multiplier': '50', 'orderType': 'LMT', 'lmtPrice': 7000.0, 'filled': 1.0, 'remaining': 9.0, 'price_magnifier': 100}],
    'risk': [{'limit': 'max_position_size_pct', 'value': 0.005}, {'limit': 'max_daily_loss', 'value': 400.0}, {'limit': 'max_open_orders', 'value': 15.0}, {'limit': 'max_signals_per_hour', 'value': 20.0},
             {'limit': 'max_opening_orders_per_hour', 'value': 0.0}, {'limit': 'max_leverage', 'value': 1.0}, {'limit': 'max_daily_open_notional', 'value': 5_000.0}, {'limit': 'min_margin_cushion', 'value': 0.1}],
}


def _facts(notes=None, **other):
    answers = {**{name: {'data': answer} for name, answer in _ANSWERS.items()}, **other}
    if notes:
        answers['portfolio'] = {**answers['portfolio'], 'notes': notes}
    return account.facts(lambda words: answers[words[0]])


def test_the_account_in_words(person):
    said = _facts()
    assert said == {
        'kind': 'paper', 'worth': '20,000.00 CAD', 'available_funds': '900.00 CAD', 'result_of_the_positions_today': '-3.00 CAD', 'cash': ['1,000.00 CAD', '-50.00 USD'],
        'positions': ['AAA (USD, conId 1): 10 at 10, now 12.5, worth 125.00 USD, result 25.00 USD (+25.0%), stop #7',
                      'BBB (FUT, multiplier 50, USD, conId 2): short 3 at 10 a contract, now 12.5, worth -9,000.00 USD, result not known, no stop'],
        'working_orders': ['#7 SELL 10 AAA (USD, conId 1) STP stop 9 GTC (PreSubmitted)', '#8 SELL 10 BBB (FUT, multiplier 50, USD, conId 2) LMT limit 7000 (in 1/100 USD) GTC (PreSubmitted; 1 filled; 9 left)'],
        'limits': ['one position is at most 0.5% of what the account is worth: 100.00 CAD (a currency pair is not held to it)', 'while the account has lost more than 400.00 CAD today nothing is opened', '15 working orders at most',
                   '20 opening orders an hour, those of a person and of every called LLM together', '5000 CAD opened in a day at most, in the whole account; a currency pair is not refused for it, and counts', 'all positions together at most 1 times what the account is worth',
                   'nothing is opened with a margin cushion under 10%', 'by the rules for sizes 800.00 CAD and 4 positions are left']}
    assert _nothing_of(json.dumps(said)) == []


def test_every_protect_it_is_shown_is_one_that_is_taken():
    """`protect X --stop P --take-profit P` stood there when `protect` took one of its three (2026-12-28). It is a pair since the 29th."""
    import inspect
    import re
    shown = re.findall(r'`(protect [^`]*)`', inspect.getsource(briefing))
    kinds = [tuple(name for name in ('--stop', '--trail', '--take-profit') if name in each) for each in shown if ' --' in each]
    assert len(shown) > 3 and set(kinds) <= {('--stop',), ('--trail',), ('--take-profit',), ('--stop', '--take-profit'), ('--trail', '--take-profit')} and ('--stop', '--take-profit') in kinds


@pytest.mark.parametrize('day, said', [
    ({'judged': -265.44, 'ibkr': -149.0, 'realized': -78.92}, '-265.44 CAD, by which the limit of the daily loss goes; -78.92 CAD of it from what was closed'),
    ({'judged': 12.0, 'realized': None}, '12.00 CAD, by which the limit of the daily loss goes'), ({'judged': None}, None), ('late', None)])
def test_the_day_of_the_account_has_what_was_closed(person, day, said):
    """A desk was told -75.64 of the day, and the limit was held against -265.44 (2026-12-28)."""
    told = _facts(status={'data': {**_ANSWERS['status'], 'account_day': day}})
    assert told.get('result_of_the_account_today') == said and told['result_of_the_positions_today'] == '-3.00 CAD'


@pytest.mark.parametrize('of, kind', [(PAPER, 'paper'), (LIVE, 'live'), ('<paper account>', 'paper'), ('<live account>', 'live'), ('', 'not known: treat it as live'), (None, 'not known: treat it as live')])
def test_the_kind_of_the_account_is_told_and_its_number_is_not(person, of, kind):
    """The number was taken out of the answer before the kind was read from it, and a paper account was a live one."""
    assert _facts(status={'data': {**_ANSWERS['status'], 'account': of}})['kind'] == kind


def test_what_could_not_be_read_is_not_nothing(person):
    """No stop is written of a position whose orders are not known, and no position is missing without a word."""
    said = _facts(orders={'error': 'no answer within 30 s'}, status={'success': False, 'message': 'trader_service does not answer'})
    assert said['not_read'] == {'orders': 'no answer within 30 s', 'status': 'trader_service does not answer'} and 'working_orders' not in said and said['not_to_be_relied_on']
    assert all(each.endswith('its orders are not known') for each in said['positions']) and said['kind'] == 'not known: treat it as live'
    said = _facts(portfolio={'data': None, 'error': True, 'message': 'it broke'}, session={'text': ''}, orders={'data': None}, account={'data': {'cash': {'currencies': {}}, 'cash_error': 'late'}})
    assert not {'positions', 'worth', 'working_orders'} & set(said) and said['not_read'] == {'portfolio': 'it broke', 'session': 'it answered in no way that is understood', 'orders': 'it answered in no way that is understood'}
    assert said['cash'] == 'not known: late'
    said = _facts(portfolio={'data': []}, orders={'data': []})
    assert said['positions'] == said['working_orders'] == 'none'


@pytest.mark.parametrize('of, doubt, refused', [
    ({'ib_account_managed': False}, 'reads as empty', 'does not manage the account'), ({'ib_answering': False}, 'does not answer just now', None), ({'ib_upstream_connected': False}, 'what was known before', 'no connection to IBKR'),
    ({'execution_journal': {'healthy': False}}, None, 'journal of orders'), ({'config_findings': ['x']}, None, 'trader.yaml'), ({'account_values_warning': 'x'}, 'in full', None),
    ({'daily_loss_refuses_openings': {'daily_pnl': -550.0, 'max_daily_loss': 400.0}}, None, 'has lost 550.00 CAD today and the limit is 400.00 CAD')])
def test_an_empty_account_that_may_not_be_one(person, of, doubt, refused):
    said = _facts(status={'data': {**_ANSWERS['status'], **of}}, portfolio={'data': []})
    assert (doubt is None) == ('not_to_be_relied_on' not in said) and (doubt or '') in str(said.get('not_to_be_relied_on')) and (said['positions'] == 'none') == (doubt is None)
    assert (refused is None) == ('openings_are_refused' not in said) and (refused or '') in str(said.get('openings_are_refused'))


def test_what_the_broker_does_not_confirm_is_said_whatever_else_is_not_known(person):
    said = _facts(portfolio={'data': [{**_POSITION, 'unconfirmed': True}, {**_POSITION, 'position': None}]}, orders={'error': 'late'}, notes=['any row may be of another account'])
    assert said['positions'][0].endswith('its orders are not known, THE BROKER DOES NOT CONFIRM IT') and 'its size is not known' in said['positions'][1]
    assert said['not_to_be_relied_on'] == ['any row may be of another account']


@pytest.mark.parametrize('orders, says', [
    ([{}], 'stop #7'), ([{'quantity': 1.0, 'remaining': 1.0}], 'stop #7 for 1 of 10 only'), ([{'remaining': 4.0}, {'orderId': 9, 'remaining': 6.0}], 'stop #7, #9'),
    ([{'status': 'PendingCancel', 'remaining': 1.0}], 'no stop that is known to work and #7 may not protect it (PendingCancel)'), ([{'status': 'Cancelled'}], 'no stop'), ([{'action': 'BUY'}], 'no stop'), ([{'conId': 5}], 'no stop'),
    ([{'parentId': 6}], 'stop #7'), ([{'parentId': 6}, {'orderId': 6, 'action': 'BUY', 'orderType': 'LMT', 'lmtPrice': 9.0}], 'no stop that is known to work and #7 may not protect it (PreSubmitted, waits for #6 to fill)'),
    ([{'parentId': 6}, {'orderId': 6, 'conId': 5}], 'stop #7'), ([{'parentId': 6, 'clientId': 1}, {'orderId': 6, 'action': 'BUY', 'orderType': 'LMT', 'clientId': 2}], 'stop #7'),
    ([{'remaining': None, 'filled': 7.0}], 'stop #7 for 3 of 10 only'), ([{'remaining': None, 'filled': None}], 'no stop that is known to work and #7 may not protect it (PreSubmitted, how much of it is left is not known)'),
    ([{'status_notes': ['IB is holding this order until the venue opens']}], 'no stop that is known to work and #7 may not protect it (PreSubmitted, IB is holding this order until the venue opens)'),
    ([{'remaining': 5.0}, {'orderId': 9, 'status': 'Inactive'}, {'orderId': 10, 'status': 'ValidationError'}], 'stop #7 for 5 of 10 only and #10 may not protect it (ValidationError)')])
def test_how_much_of_a_position_has_a_stop(person, orders, says):
    """One of ten shares, being cancelled, was "stop #7"."""
    assert _facts(portfolio={'data': [_POSITION]}, orders={'data': [{**_ORDER, **each} for each in orders]})['positions'][0].endswith(f'(+25.0%), {says}')


def test_a_price_whose_unit_is_not_known_says_so(person):
    """The unit of a share in London could not be read, and "stop 700" stood beside "now 7.25" as if it were in pounds."""
    said = _facts(orders={'data': [{**_ORDER, 'currency': 'GBP', 'auxPrice': 700.0, 'price_unit_unknown': True}]})['working_orders'][0]
    assert 'stop 700 (whether in GBP or in hundredths of it is not known)' in said


@pytest.mark.parametrize('gate, share, most, says', [
    (0.25, 0.10, 25_000.0, ['one position is at most 10% of what the account is worth: 2,000.00 CAD (a currency pair is not held to it)']),
    (0.10, 0.20, 25_000.0, ['one position is at most 10% of what the account is worth: 2,000.00 CAD (a currency pair is not held to it)']),
    (0.25, 0.20, 3_000.0, ['one position is at most 20% of what the account is worth: 4,000.00 CAD (a currency pair is not held to it)',
                           'and one position is at most 3,000.00 CAD, whatever the account is worth']),
    (None, None, 3_000.0, ['and one position is at most 3,000.00 CAD, whatever the account is worth'])])
def test_what_one_position_may_be_worth_is_told_as_it_is_held_to(person, gate, share, most, says):
    """25% was told, by the risk gate, and 10% was applied, by the rule for sizes: two desks proposed twice (2026-12-29)."""
    session = _ANSWERS['session']
    config = {name: value for name, value in (('max_position_pct', share), ('max_position_usd', most)) if value is not None}
    answers = {**{name: {'data': answer} for name, answer in _ANSWERS.items()}, 'session': {'data': {**session, 'config': config}},
               'risk': {'data': [{'limit': 'max_position_size_pct', 'value': gate}] if gate is not None else [{'limit': 'max_open_orders', 'value': 5.0}]}}
    assert [each for each in account.facts(lambda words: answers[words[0]])['limits'] if 'one position' in each] == says
    held_to = desk_trades.read_book(lambda words: answers[words[0]]).position_most
    assert held_to == min(20_000.0 * min(share or 1.0, gate or 1.0), most)


def test_a_limit_of_nought_is_one(person):
    said = _facts(risk={'data': [{'limit': name, 'value': 0.0} for name in ('max_open_orders', 'max_position_size_pct', 'max_signals_per_hour', 'max_opening_orders_per_hour', 'max_daily_open_notional', 'max_daily_loss')]
                        + [{'limit': 'max_daily_open_notional_per_strategy', 'value': 200.0}]})['limits']
    assert said[:5] == ['one position is at most 0% of what the account is worth: 0.00 CAD (a currency pair is not held to it)', 'while the account has lost more than 0.00 CAD today nothing is opened', '0 working orders at most',
                        '0 opening orders an hour, those of a person and of every called LLM together', '200 CAD opened in a day at most by one strategy, or by all called LLM and persons together; a currency pair is not refused for it, and counts'] and 'by the rules for sizes' in said[5]


def test_many_rows_are_read_whole_and_the_first_of_them_shown(person, monkeypatch):
    """The answer was cut in the middle of a row after 20,000 characters, and none of a hundred positions was told."""
    rows = [{**_POSITION, 'conId': number, 'symbol': f'S{number}'} for number in range(1, 151)]
    def answers(line, stdout=None, **_):
        if line[0] == 'git':
            return SimpleNamespace(stdout=FULL)
        stdout.write(json.dumps({'data': rows if line[-1] == 'portfolio' else _ANSWERS[line[-1]]}).encode())
    monkeypatch.setattr(cli.subprocess, 'run', answers)
    said = cli._account()
    assert len(said['positions']) == account.MOST + 1 and said['positions'][-1] == 'and 90 more: `portfolio` has them' and 'not_read' not in said
    monkeypatch.setattr(cli.subprocess, 'run', lambda line, stdout, **_: stdout.write(('x ' * (cli.ATTACHED_CHARS // 2 - 2) + KEY).encode()))
    assert _nothing_of(json.dumps(cli.answer_to(['news']))) == [] and 'k3y' not in json.dumps(cli.answer_to(['news']))


# ── the words ────────────────────────────────────────────────────────────────

def test_every_command_that_is_named_is_one_and_may_be_run():
    """An LLM tries what it is told of: a command that is refused costs a turn, and one that does not exist its trust."""
    words = briefing.prompt('me', {'now': 'x'}, []).partition('\n{')[0]
    named = [shlex.split(re.sub(r' N\b', ' 1', each.replace('...', '').replace('NAME', 'x').replace('SYMBOL', 'F').replace('ID', '3').replace('PRICE', '9')).replace('TARGET STOP', '12 8'))
             for each in re.findall(r'`([^`]+)`', words) if re.match(r'[a-z]', each) and each.split()[0] in _commands()]
    assert len(named) > 35
    for each in named:
        line = gate.read(each if each != ['options', 'sell'] else [*each, 'F', '-e', '2027-01-15', '-s', '9', '-r', 'C', '-q', '1'])
        assert '--help' in each or (line.text == '' and (line.command, line.action) in gate.READS | gate.ACTS), (each, line.text)
        assert line.command != 'close' or line.args.yes, 'nobody is there to be asked'
    assert '{' not in words and set(re.findall(r'^- ([A-Z]{3}):', words, re.MULTILINE)) == {'USD', 'CAD', 'AUD', 'HKD', 'SGD'} and '- AUD: 0.08% of the value, at least 6\n' in words


def test_what_ran_out_is_told_with_the_next_call():
    words, _, document = briefing.prompt('me', {'now': 'x', 'signals': [], 'expired': [{'trigger': 'watch', 'condition': 'F below 9'}]}, []).partition('\n{')
    assert json.loads('{' + document)['expired'] == [{'trigger': 'watch', 'condition': 'F below 9'}] and '`expired` names the triggers whose time ran out' in words
    assert 'runs out calls nobody' in words


def _commands():
    from trader import mmr_cli
    return set(mmr_cli._role_surface())


def test_the_owner_is_heard_and_heard_whole(person, tmp_path, monkeypatch):
    from trader import container
    monkeypatch.setattr(container, 'ensure_config_dir', lambda: tmp_path)
    assert briefing.instructions() == '' and '<owner>' not in briefing.prompt('me', {'now': 'x'}, [])
    (tmp_path / briefing.INSTRUCTIONS).write_text('Never trade options.\n')
    assert '<owner>\nNever trade options.\n</owner>' in briefing.prompt('me', {'now': 'x'}, [], owner=briefing.instructions())
    (tmp_path / briefing.INSTRUCTIONS).write_text(f'Never trade options. {FULL}\n')
    with pytest.raises(ValueError, match='trading_instructions.md would tell an LLM .*Never trade options. <a person>'):
        briefing.instructions()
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

    def out_of_reach(self):
        return ''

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
            'signals': [{'trigger': 't', 'what': [at], 'merged': 1, 'ask': 'Buy?', 'note': '', 'found': [{'events': [{'strategy': at}]}]}]}
    script = tmp_path / 'harness.py'
    script.write_text(f'''
import os, subprocess, sys
print("PROMPT", sys.stdin.read(), "STARTED IN", os.getcwd(), os.listdir())
for words in (["triggers", "list"], ["orders", "--no-such"], [{at!r}]):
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
    call['signals'][0]['ask'], desk = at, _Desk({**call, 'call': 2, 'given_at': NOW + 1})                  # and what it is to do is not altered: the call fails, and says why
    runner.run('me', runner.harness_of(f'{sys.executable} {script}', True), {'model': '', 'time_s': 60.0, 'max_usd': 1.0, 'max_usd_per_day': 5.0}, where, desk, lambda _: None)
    assert desk.finished[0].startswith('FAILED: the ask of t would tell an LLM') and _nothing_of(desk.finished[0]) == []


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
private._names = lambda: ({{{NAME!r}}}, {{{FULL!r}}})
def run(directory, agent, words, only_reduces):
    (directory / "1.out").write_text("an answer of " + {answer!r}), (directory / "1.err").write_text("")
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
    monkeypatch.setattr(cli, 'answer_to', lambda words, _most=0: {'data': _ANSWERS[words[0]]})
    said = []
    for more in ({}, {'without_account': True}):
        args = SimpleNamespace(**{'trigger_action': 'prompt', 'agent': 'me', 'without_account': False, **more})
        assert cli.handle(args, {}, lambda document, _title, _lines: said.append(document['prompt'])) == 0
    assert '"positions": [' in said[0] and '"account":' not in said[1] and _nothing_of(said[0] + said[1]) == []
    desk = cli._Desk('me', SimpleNamespace(reader='wait:1'), None, with_account=False)
    monkeypatch.setattr(cli, '_in_full', lambda call, _agent: call)
    assert 'positions' not in desk.in_full({'call': 1})['account'] and 'positions' in cli._Desk('me', SimpleNamespace(reader='wait:1'), None).in_full({'call': 1})['account']


@pytest.mark.parametrize('what, named', [
    ({'symbol': 'META', 'type': 'STK', 'exchange': 'NASDAQ', 'currency': 'USD'}, 'META --exchange NASDAQ --currency USD'),
    ({'symbol': 'BRK B', 'type': 'STK', 'exchange': 'NYSE', 'currency': 'USD'}, "'BRK B' --exchange NYSE --currency USD"),
    ({'symbol': '1OZ', 'type': 'FUT', 'exchange': 'COMEX', 'currency': 'USD', 'last_trade': '20270127'}, '1OZ --sectype FUT --expiration 2027-01-27 --exchange COMEX --currency USD'),
    ({'symbol': 'AUDUSD', 'type': 'CASH', 'exchange': 'IDEALPRO', 'currency': 'USD'}, 'AUDUSD --sectype CASH'),
    ({'symbol': 'SPX', 'type': 'IND', 'exchange': 'CBOE', 'currency': 'USD'}, 'SPX --sectype IND --exchange CBOE --currency USD'),
    ({'symbol': 'F', 'type': 'STK', 'currency': 'USD'}, 'F --currency USD'),                      # its venue is not known
    ({'symbol': 'AUD', 'type': 'CASH', 'currency': 'USD'}, None), ({'symbol': '1OZ', 'type': 'FUT', 'currency': 'USD'}, None),
    ({'symbol': 'F', 'type': 'OPT', 'currency': 'USD', 'strike': 14.0}, None), ({'conId': 9, 'type': 'not known'}, None)])
def test_what_fired_is_named_as_a_command_takes_it(what, named):
    """Every desk of 2026-12-30 lost its first commands to "is more than one listing"."""
    event = {'kind': 'price', 'price': 9.5, 'instrument': what}
    call = {'now': '2026-12-30T10:00:27-07:00', 'signals': [{'trigger': 'brk', 'found': [{'events': [event]}]}]}
    document = json.loads('{' + briefing.prompt('me', call, []).partition('\n{')[2])
    assert document['signals'][0]['found'][0]['events'][0]['instrument'] == {**what, **({'in_commands': named} if named else {})}
    assert 'in_commands' not in what, 'what the service told stays as it is'
    if named:
        args = gate.read(['snapshot', *shlex.split(named)]).args
        assert (args.symbol, args.sectype or 'STK', args.currency or '', args.expiration or '') == (
            what['symbol'], what['type'], '' if what['type'] == 'CASH' else 'USD', '2027-01-27' if what['type'] == 'FUT' else '')
