"""`quote AAPL` was asked whether it meant `quit`, and `options AAPL` got a list of verbs (2026-12-24). The answer names a command; none is run."""

import pytest

from trader import mmr_cli as cli


def _refused(capsys, *words):
    with pytest.raises(SystemExit) as ended:
        cli.build_parser().parse_args(list(words))
    assert ended.value.code == 2
    return ' '.join(capsys.readouterr().err.split())


@pytest.mark.parametrize('typed, says', [
    ('quote AAPL', 'did you mean `snapshot SYMBOL` or `glance SYMBOL`?'), ('PnL', 'did you mean `portfolio` or `strategies pnl`?'), ('balance', 'did you mean `account`'), ('hours', '`market-hours --sessions`'),
    ('stop AAPL 300', '`protect SYMBOL`'), ('ordrs', 'did you mean `orders`'), ('whatsup', "invalid choice: 'whatsup' - `help` lists them"),
    ('options AAPL', 'did you mean `options chain AAPL`?'), ('forex EURUSD', 'did you mean `forex snapshot EURUSD`?'), ('history AAPL', 'did you mean `data query AAPL`?'), ('universe sp500', 'did you mean `universe show sp500`?')])
def test_a_word_that_is_no_command_is_answered_with_the_one_that_is(capsys, typed, says):
    assert says in _refused(capsys, *typed.split())


def test_a_mistyped_verb_is_still_answered_with_the_verbs(capsys):
    said = _refused(capsys, 'options', 'chian', 'AAPL')
    assert 'choose from' in said and 'options chain chian' not in said


def test_every_command_that_is_named_is_one_and_none_of_the_words_is():
    parser = cli.build_parser()
    commands = next(action.choices for action in parser._actions if getattr(action, 'choices', None) and 'portfolio' in action.choices)
    assert not set(cli._MEANT_BY) & set(commands)
    for named in {command for several in cli._MEANT_BY.values() for command in several} | {form.format('AAPL') for form in cli._VERB_FOR_A_NAME.values()}:
        words = named.replace('SYMBOL', 'AAPL').split()
        assert words[0] in commands
        if words[0] not in ('propose', 'buy', 'sell', 'protect'):              # these want a size or a price as well
            parser.parse_args(words)
