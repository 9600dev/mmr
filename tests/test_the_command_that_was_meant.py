"""`quote AAPL` was asked whether it meant `quit`, and `options AAPL` got a list of verbs (2026-12-24). The answer names a command; none is run."""

import pytest

from trader import mmr_cli as cli


def _refused(capsys, *words):
    with pytest.raises(SystemExit) as ended:
        cli.build_parser().parse_args(list(words))
    assert ended.value.code == 2
    return ' '.join(capsys.readouterr().err.split())


@pytest.mark.parametrize('typed, says', [
    ('quote AAPL', 'did you mean `snapshot AAPL` or `glance AAPL`?'), ('quote', 'did you mean `snapshot SYMBOL` or `glance SYMBOL`?'), ('PnL', 'did you mean `portfolio` or `strategies pnl`?'),
    ('balance', 'did you mean `account`'), ('hours', '`market-hours --sessions`'), ('stop AAPL 300', '`protect SYMBOL`'), ('ordrs', 'did you mean `orders`'),
    ('whatsup', "invalid choice: 'whatsup' - `help` lists them"), ('losers', 'did you mean `scan losers` or `movers --losers`?'), ('ticks AAPL', 'did you mean `recent AAPL --ticks`?'),
    ('options AAPL', 'did you mean `options chain AAPL`?'), ('options O:AAPL270319C00250000', 'did you mean `options snapshot O:AAPL270319C00250000`?'), ('options O:BRK.B270319C00250000', '`options snapshot O:BRK.B270319C00250000`'), ('forex EURUSD', 'did you mean `forex snapshot EURUSD`?'),
    ('forex EUR JPY', 'did you mean `forex snapshot EURJPY`?'), ('--json fx usd jpy', 'did you mean `forex snapshot usdjpy`?'), ('history AAPL', 'did you mean `data query AAPL`?'),
    ('universe sp500', 'did you mean `universe show sp500`?'), ('flatten', 'did you mean `close SYMBOL` or `close-all-positions`?')])
def test_a_word_that_is_no_command_is_answered_with_the_one_that_is(capsys, typed, says):
    assert says in _refused(capsys, *typed.split())


@pytest.mark.parametrize('typed', ['flatten AAPL', 'liquidate AAPL --yes', 'sell-all AAPL', 'panic AAPL MSFT', 'flatten --conid=265598', 'flatten --conid 265598', 'flatten AAPL --quantity=10', 'flatten --dry-run', '--dry-run flatten AAPL', '--conid=265598 flatten', 'close-position MSFT'])
def test_who_names_one_position_is_not_sent_to_close_all_of_them(capsys, typed):
    """`flatten AAPL` was answered with `close-all-positions`, which cancels every order and closes every position (the critic)."""
    said = _refused(capsys, *typed.split())
    assert 'close-all-positions' not in said and 'did you mean `close ' in said


@pytest.mark.parametrize('typed, says', [
    ('flatten AAPL --quantity=10', '`close SYMBOL`'), ('flatten --conid 265598', '`close SYMBOL`'), ('quote BHP --exchange=ASX --currency=AUD', '`snapshot SYMBOL`'),
    ('ticks EURUSD --sectype=CASH', '`recent SYMBOL --ticks`'), ('--quantity=10 flatten AAPL', '`close SYMBOL`'), ('--exchange=ASX quote BHP', '`snapshot SYMBOL`'), ('--json quote AAPL', '`snapshot AAPL`')])
def test_no_name_is_filled_in_where_the_advice_would_leave_out_what_else_was_typed(capsys, typed, says):
    """`close AAPL` is the whole holding, and `snapshot BHP` another listing than the one that was asked for (the critic)."""
    assert f'did you mean {says}' in _refused(capsys, *typed.split())


def test_who_names_one_order_is_not_sent_to_cancel_all_of_them(capsys):
    """`cancel-all` asks nothing before it cancels every order, and was proposed for `cancel-order 35` (the critic, 2026-12-24)."""
    said = _refused(capsys, 'cancel-order', '35')
    assert 'cancel-all' not in said and '`cancel ORDER`' in said and '`cancel-all`' in _refused(capsys, 'cancelall')


def test_the_arguments_can_be_any_iterable():
    assert cli.build_parser().parse_args(iter(['cancel', '35'])).order_id == 35


@pytest.mark.parametrize('typed', ['options AAPL --exchange SMART', 'options --expiration=2027-01-15 AAPL', 'forex EUR JPY --source ib', 'forex EUR', 'forex EUR JPY GBP', 'history 7203', 'options AAPL MSFT', 'forex USDJPYX'])
def test_what_the_other_command_could_not_say_whole_is_not_proposed(capsys, typed):
    """`forex EUR JPY` was sent to `forex snapshot EUR`, which is EURUSD (the critic)."""
    said = _refused(capsys, *typed.split())
    assert 'did you mean' not in said and 'choose from' in said


def test_a_mistyped_verb_is_still_answered_with_the_verbs(capsys):
    said = _refused(capsys, 'options', 'chian', 'AAPL')
    assert 'choose from' in said and 'options chain chian' not in said


def test_every_command_that_is_named_is_one_and_none_of_the_words_is():
    parser = cli.build_parser()
    commands = next(action.choices for action in parser._actions if getattr(action, 'choices', None) and 'portfolio' in action.choices)
    assert not set(cli._MEANT_BY) & set(commands)
    for named in {command for several in cli._MEANT_BY.values() for command in several} | {cli._the_verb_for(command, [name]) for command, name in (
            ('options', 'AAPL'), ('opt', 'AAPL270319C00250000'), ('fx', 'EURUSD'), ('history', 'AAPL'), ('data', 'AAPL'), ('u', 'sp500'), ('group', 'tech'))}:
        words = named.replace('SYMBOL', 'AAPL').split()
        assert words[0] in commands
        if words[0] not in ('propose', 'buy', 'sell', 'protect', 'cancel'):    # these want a size, a price or a number as well
            parser.parse_args(words)
