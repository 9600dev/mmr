"""The trading filter, example by example: reasons, precedence, the file, the reload.

``tests/invariants/test_trading_filter_properties.py`` states what the filter
must do for all contracts and all rule sets. These examples pin the rest of the
module, which is where an operator meets it: the exact text of each refusal,
which rule answers when several apply, what a malformed file does, and when an
edit on disk reaches a running service.

``trading_filter.py`` joined the mutation scope with this file; each test here
exists because a wrong implementation of the line it is about passed everything
else.

Nothing here reads or writes ``~/.config/mmr``: the default path is redirected
to a temporary directory.
"""

from __future__ import annotations

import logging
import os

import pytest
import yaml

from trader.trading import trading_filter as trading_filter_module
from trader.trading.trading_filter import (ReloadingTradingFilter, TradingFilter, TradingFilterError,
                                           _string_list)

EVERYTHING = dict(denylist=['NKLA'], allowlist=['AAPL', 'NKLA'], exchanges=['NASDAQ'],
                  deny_exchanges=['OTC'], sec_types=['STK'], deny_sec_types=['WAR'],
                  locations=['STK.US.MAJOR'], deny_locations=['STK.CA'], min_price=5.0)


# --------------------------------------------------------------------------
# Every refusal, word for word, and an allow that says nothing
# --------------------------------------------------------------------------

@pytest.mark.parametrize('rule, instrument, reason', [
    (dict(allowlist=['AAPL']), dict(symbol='nvda'), 'NVDA not in allowlist'),
    (dict(denylist=['nkla']), dict(symbol='Nkla'), 'NKLA is on the denylist'),
    (dict(deny_exchanges=['asx']), dict(symbol='BHP', exchange='smart', primary_exchange='Asx'),
     'exchange ASX is denied'),
    (dict(exchanges=['NASDAQ']), dict(symbol='BHP', exchange='SMART', primary_exchange='ASX'),
     'exchange ASX not in allowed exchanges'),
    (dict(deny_sec_types=['war']), dict(symbol='XYZ', sec_type='War'), 'sec_type WAR is denied'),
    (dict(sec_types=['STK']), dict(symbol='XYZ', sec_type='opt'), 'sec_type OPT not in allowed types'),
    (dict(deny_locations=['stk.ca']), dict(symbol='RY', location='Stk.Ca'), 'location STK.CA is denied'),
    (dict(locations=['STK.US.MAJOR']), dict(symbol='RY', location='stk.ca'),
     'location STK.CA not in allowed locations'),
    (dict(min_price=5.0), dict(symbol='PENNY', price=2.5), 'price 2.5 below minimum 5.0'),
])
def test_each_refusal_names_the_rule_and_the_thing_it_refused(rule, instrument, reason):
    assert TradingFilter(**rule).is_allowed(**instrument) == (False, reason)


@pytest.mark.parametrize('instrument', [
    dict(symbol='aapl', exchange='SMART', sec_type='stk', price=150.0, location='stk.us.major',
         primary_exchange='nasdaq'),
    dict(symbol='AAPL', exchange='NASDAQ', sec_type='STK', price=5.0, location='STK.US.MAJOR'),
    dict(symbol='AAPL', exchange='NASDAQ', sec_type='STK', price=0.0, location='STK.US.MAJOR'),
])
def test_an_instrument_that_meets_every_rule_is_allowed_without_a_reason(instrument):
    assert TradingFilter(**EVERYTHING).is_allowed(**instrument) == (True, '')


def test_the_first_rule_that_refuses_is_the_one_reported():
    """Symbol rules, then venue, then security type, then location, then price.
    An instrument that breaks all of them is peeled one rule at a time."""
    rule = TradingFilter(**EVERYTHING)
    bad = dict(symbol='TSLA', exchange='OTC', sec_type='WAR', price=1.0, location='STK.CA')
    assert rule.is_allowed(**bad)[1] == 'TSLA not in allowlist'
    bad['symbol'] = 'NKLA'
    assert rule.is_allowed(**bad)[1] == 'NKLA is on the denylist'
    bad['symbol'] = 'AAPL'
    assert rule.is_allowed(**bad)[1] == 'exchange OTC is denied'
    bad['exchange'] = 'ARCA'
    assert rule.is_allowed(**bad)[1] == 'exchange ARCA not in allowed exchanges'
    bad['exchange'] = 'NASDAQ'
    assert rule.is_allowed(**bad)[1] == 'sec_type WAR is denied'
    bad['sec_type'] = 'OPT'
    assert rule.is_allowed(**bad)[1] == 'sec_type OPT not in allowed types'
    bad['sec_type'] = 'STK'
    assert rule.is_allowed(**bad)[1] == 'location STK.CA is denied'
    bad['location'] = 'STK.AU.ASX'
    assert rule.is_allowed(**bad)[1] == 'location STK.AU.ASX not in allowed locations'
    bad['location'] = 'STK.US.MAJOR'
    assert rule.is_allowed(**bad)[1] == 'price 1.0 below minimum 5.0'
    bad['price'] = 5.0
    assert rule.is_allowed(**bad) == (True, '')


def test_which_venue_a_venue_refusal_names():
    """The listing first, then the route when it is itself a venue; a router
    only when nothing else is known; the same venue named once."""
    allow = TradingFilter(exchanges=['ASX'])
    assert allow.is_allowed('X', 'ARCA', primary_exchange='NYSE')[1] == 'exchange NYSE not in allowed exchanges'
    assert allow.is_allowed('X', 'ARCA', primary_exchange='')[1] == 'exchange ARCA not in allowed exchanges'
    assert allow.is_allowed('X', 'SMART', primary_exchange='')[1] == 'exchange SMART not in allowed exchanges'
    assert allow.is_allowed('X', 'IBKRATS', primary_exchange='NYSE')[1] == 'exchange NYSE not in allowed exchanges'
    assert allow.is_allowed('X', 'BEST')[1] == 'exchange BEST not in allowed exchanges'
    # one of the two named venues on the list is enough, whichever it is
    assert allow.is_allowed('X', 'ASX', primary_exchange='NYSE') == (True, '')
    assert allow.is_allowed('X', 'NYSE', primary_exchange='ASX') == (True, '')
    deny = TradingFilter(deny_exchanges=['ARCA'])
    assert deny.is_allowed('X', 'ARCA', primary_exchange='NYSE') == (False, 'exchange ARCA is denied')
    assert deny.is_allowed('X', 'NYSE', primary_exchange='ARCA') == (False, 'exchange ARCA is denied')
    assert deny.is_allowed('X', 'SMART', primary_exchange='NYSE') == (True, '')
    # a router is never judged beside a real venue, even when it is on a list
    assert TradingFilter(deny_exchanges=['SMART']).is_allowed('X', 'SMART', primary_exchange='NYSE') == (True, '')
    assert TradingFilter(deny_exchanges=['SMART']).is_allowed('X', 'SMART') == (False, 'exchange SMART is denied')
    assert TradingFilter(exchanges=['SMART']).is_allowed('X', 'SMART', primary_exchange='NYSE')[0] is False


def test_rules_of_a_kind_do_not_apply_to_a_call_that_does_not_give_that_kind():
    """The scanners ask about a ticker alone, or a ticker and a location: a
    venue, type, location or price rule says nothing about a call without one."""
    rule = TradingFilter(deny_exchanges=['OTC'], exchanges=['NASDAQ'], deny_sec_types=['WAR'],
                         sec_types=['STK'], deny_locations=['STK.CA'], locations=['STK.US.MAJOR'],
                         min_price=5.0)
    assert rule.is_allowed('AAPL') == (True, '')
    assert rule.is_allowed('AAPL', price=-1.0) == (True, '')
    assert TradingFilter(min_price=0.0).is_allowed('AAPL', price=0.01) == (True, '')
    assert TradingFilter(min_price=-5.0).is_allowed('AAPL', price=0.01) == (True, '')
    assert TradingFilter(min_price=5.0).is_allowed('AAPL', price=4.999999)[0] is False
    # a floor of a dollar or less is still a floor (penny stocks are what it is for)
    assert TradingFilter(min_price=0.5).is_allowed('AAPL', price=0.25) == (
        False, 'price 0.25 below minimum 0.5')
    assert TradingFilter(min_price=1.0).is_allowed('AAPL', price=0.99)[0] is False
    assert TradingFilter(min_price=0.5).is_allowed('AAPL', price=0.5) == (True, '')


@pytest.mark.parametrize('field, value', [
    ('denylist', ['X']), ('allowlist', ['X']), ('exchanges', ['X']), ('deny_exchanges', ['X']),
    ('sec_types', ['X']), ('deny_sec_types', ['X']), ('locations', ['X']), ('deny_locations', ['X']),
    ('min_price', 0.01),
])
def test_a_filter_with_any_one_rule_is_not_empty(field, value):
    assert TradingFilter(**{field: value}).is_empty() is False


def test_a_filter_without_rules_is_empty_and_a_price_floor_of_zero_or_less_is_no_rule():
    assert TradingFilter().is_empty() is True
    assert TradingFilter.default() == TradingFilter()
    assert TradingFilter(min_price=0.0).is_empty() is True
    assert TradingFilter(min_price=-1.0).is_empty() is True
    assert TradingFilter(**EVERYTHING).to_dict() == EVERYTHING


# --------------------------------------------------------------------------
# The file
# --------------------------------------------------------------------------

def test_string_list_returns_a_copy_and_reads_absence_as_empty(tmp_path):
    names = ['AAPL', 'MSFT']
    read = _string_list({'denylist': names}, 'denylist', tmp_path)
    assert read == names and read is not names
    assert _string_list({}, 'denylist', tmp_path) == []
    assert _string_list({'denylist': None}, 'denylist', tmp_path) == []
    assert _string_list({'denylist': []}, 'denylist', tmp_path) == []


@pytest.mark.parametrize('value', ['AAPL', 700, [700], ['AAPL', 700], [None], {'a': 1}, ('AAPL',), 0, False])
def test_string_list_refuses_anything_but_a_list_of_strings_and_says_which_key(tmp_path, value):
    """A scalar used to be iterated character by character (the entry blocked
    nothing); a bare number raised on every order instead of at load."""
    path = tmp_path / 'filters.yaml'
    with pytest.raises(TradingFilterError) as refused:
        _string_list({'deny_exchanges': value}, 'deny_exchanges', path)
    assert str(refused.value) == (
        f'{path}: `deny_exchanges` must be a list of strings (quote numeric tickers), got {value!r}')


def test_a_missing_file_is_no_filter_and_an_empty_file_is_no_filter(tmp_path):
    assert TradingFilter.load(str(tmp_path / 'absent.yaml')) == TradingFilter()
    empty = tmp_path / 'empty.yaml'
    empty.write_text('')
    assert TradingFilter.load(str(empty)) == TradingFilter()
    comment_only = tmp_path / 'comment.yaml'
    comment_only.write_text('# nothing configured\n')
    assert TradingFilter.load(str(comment_only)) == TradingFilter()


def test_every_field_is_read_from_the_file_under_its_own_name(tmp_path):
    path = tmp_path / 'filters.yaml'
    path.write_text(yaml.safe_dump({
        'denylist': ['D'], 'allowlist': ['A'], 'exchanges': ['E'], 'deny_exchanges': ['DE'],
        'sec_types': ['S'], 'deny_sec_types': ['DS'], 'locations': ['L'], 'deny_locations': ['DL'],
        'min_price': '7.5', 'unknown_key': 'ignored'}))
    assert TradingFilter.load(str(path)) == TradingFilter(
        denylist=['D'], allowlist=['A'], exchanges=['E'], deny_exchanges=['DE'], sec_types=['S'],
        deny_sec_types=['DS'], locations=['L'], deny_locations=['DL'], min_price=7.5)


@pytest.mark.parametrize('text, message', [
    ('- AAPL\n- MSFT\n', '{path}: expected a mapping, got list'),
    ('just a string\n', '{path}: expected a mapping, got str'),
    ('denylist: AAPL\n',
     "{path}: `denylist` must be a list of strings (quote numeric tickers), got 'AAPL'"),
])
def test_a_file_of_the_wrong_shape_is_refused_with_its_path(tmp_path, text, message):
    path = tmp_path / 'filters.yaml'
    path.write_text(text)
    with pytest.raises(TradingFilterError) as refused:
        TradingFilter.load(str(path))
    assert str(refused.value) == message.format(path=path)


@pytest.mark.parametrize('field', ['denylist', 'allowlist', 'exchanges', 'deny_exchanges', 'sec_types',
                                   'deny_sec_types', 'locations', 'deny_locations'])
def test_a_scalar_in_any_list_field_is_refused_naming_the_file_and_the_field(tmp_path, field):
    path = tmp_path / 'filters.yaml'
    path.write_text(f'{field}: ASX\n')
    with pytest.raises(TradingFilterError) as refused:
        TradingFilter.load(str(path))
    assert str(refused.value) == (
        f"{path}: `{field}` must be a list of strings (quote numeric tickers), got 'ASX'")


@pytest.mark.parametrize('text, cause', [
    ('denylist: [unclosed\n', yaml.YAMLError),
    ('min_price: cheap\n', ValueError),
    ('min_price: [5]\n', TypeError),
])
def test_a_file_that_does_not_parse_is_refused_not_read_as_no_filter(tmp_path, text, cause):
    """A file that EXISTS and will not parse is an operator error, never an
    invitation to trade with no denylist; the cause is kept."""
    path = tmp_path / 'filters.yaml'
    path.write_text(text)
    with pytest.raises(TradingFilterError) as refused:
        TradingFilter.load(str(path))
    assert str(refused.value).startswith(f'failed to parse trading filter {path}: ')
    assert isinstance(refused.value.__cause__, cause)


def test_save_writes_every_field_in_declaration_order_under_a_header_and_makes_its_directory(tmp_path):
    path = tmp_path / 'not' / 'there' / 'yet' / 'filters.yaml'
    TradingFilter(**EVERYTHING).save(str(path))
    text = path.read_text()
    assert text.startswith(
        '# Trading Filters — allowlist/denylist for symbols, exchanges, and instrument types.\n'
        '# Edit this file or use the `filter` CLI command.\n\n')
    keys = [line.split(':')[0] for line in text.splitlines() if line and line[0].isalpha()]
    assert keys == ['denylist', 'allowlist', 'exchanges', 'deny_exchanges', 'sec_types',
                    'deny_sec_types', 'locations', 'deny_locations', 'min_price']
    assert '- NKLA\n' in text, 'lists are written one entry per line, the way an operator edits them'
    assert yaml.safe_load(text) == EVERYTHING
    assert TradingFilter.load(str(path)) == TradingFilter(**EVERYTHING)
    # saving over an existing file replaces it
    TradingFilter(denylist=['ONLY']).save(str(path))
    assert TradingFilter.load(str(path)) == TradingFilter(denylist=['ONLY'])


@pytest.fixture
def config_dir(tmp_path, monkeypatch):
    """The default filter path, redirected: never the operator's config."""
    import trader.container
    monkeypatch.setattr(trader.container, 'ensure_config_dir', lambda: tmp_path)
    return tmp_path


def test_with_no_path_the_filter_lives_in_the_config_directory(config_dir):
    assert trading_filter_module._default_path() == config_dir / 'trading_filters.yaml'
    assert TradingFilter.load() == TradingFilter()
    TradingFilter(denylist=['NKLA']).save()
    assert (config_dir / 'trading_filters.yaml').exists()
    assert TradingFilter.load() == TradingFilter(denylist=['NKLA'])
    assert TradingFilter.load(None) == TradingFilter(denylist=['NKLA'])
    assert TradingFilter.load('') == TradingFilter(denylist=['NKLA'])
    live = ReloadingTradingFilter()
    assert live.is_allowed('NKLA') == (False, 'NKLA is on the denylist')
    assert ReloadingTradingFilter('').denylist == ['NKLA']


# --------------------------------------------------------------------------
# The running service: when an edit takes effect
# --------------------------------------------------------------------------

def _edit(path, text):
    """Rewrite the file as an editor would, a few seconds later."""
    before = path.stat().st_mtime_ns if path.exists() else 0
    path.write_text(text)
    os.utime(path, ns=(before + 5_000_000_000, before + 5_000_000_000))


def test_a_saved_edit_reaches_the_running_filter_on_the_next_check_and_is_logged_once(tmp_path, caplog):
    path = tmp_path / 'filters.yaml'
    path.write_text('denylist: []\n')
    live = ReloadingTradingFilter(str(path))
    assert live.is_allowed('NKLA', 'SMART', 'STK', primary_exchange='NASDAQ') == (True, '')
    with caplog.at_level(logging.WARNING, logger=trading_filter_module.__name__):
        _edit(path, 'denylist: [NKLA]\ndeny_exchanges: [ASX]\n')
        assert live.is_allowed('NKLA', 'SMART', 'STK', primary_exchange='NASDAQ') == (
            False, 'NKLA is on the denylist')
        assert live.is_allowed('BHP', exchange='SMART', primary_exchange='ASX') == (
            False, 'exchange ASX is denied')
        assert live.is_allowed('BHP', exchange='SMART', primary_exchange='ASX', sec_type='STK')[0] is False
    reloads = [record for record in caplog.records if record.name == trading_filter_module.__name__]
    assert [(record.levelname, record.getMessage()) for record in reloads] == [
        ('WARNING', f'trading filter reloaded from {path}')]


def test_a_change_of_size_alone_or_of_time_alone_is_a_change(tmp_path):
    path = tmp_path / 'filters.yaml'
    path.write_text('denylist: [AAA]\n')
    live = ReloadingTradingFilter(str(path))
    stamp = path.stat().st_mtime_ns
    # same modification time, different size
    path.write_text('denylist: [AAA, BBB]\n')
    os.utime(path, ns=(stamp, stamp))
    assert live.denylist == ['AAA', 'BBB']
    # same size, different modification time
    path.write_text('denylist: [AAA, CCC]\n')
    os.utime(path, ns=(stamp + 1, stamp + 1))
    assert live.denylist == ['AAA', 'CCC']
    # neither: the file is not read again (the loaded filter is the same object)
    assert live.current() is live.current()


def test_a_broken_edit_keeps_the_last_good_filter_and_says_so_once_per_edit(tmp_path, caplog):
    path = tmp_path / 'filters.yaml'
    path.write_text('denylist: [NKLA]\n')
    live = ReloadingTradingFilter(str(path))
    with caplog.at_level(logging.ERROR, logger=trading_filter_module.__name__):
        _edit(path, 'denylist: NKLA\n')                       # a scalar: does not parse
        for _ in range(3):
            assert live.is_allowed('NKLA') == (False, 'NKLA is on the denylist')
        assert len(caplog.records) == 1
        assert caplog.records[0].getMessage() == (
            f'trading filter {path} changed but does not parse ({path}: `denylist` must be a list of '
            f"strings (quote numeric tickers), got 'NKLA') — keeping the previously loaded filter in force")
        _edit(path, 'denylist: [unclosed\n')                  # a second, different broken edit
        assert live.is_allowed('NKLA')[0] is False
        assert len(caplog.records) == 2
    # the repaired file is picked up, and a later breakage is reported again
    _edit(path, 'denylist: [RIDE]\n')
    assert live.is_allowed('NKLA') == (True, '')
    assert live.is_allowed('RIDE')[0] is False
    with caplog.at_level(logging.ERROR, logger=trading_filter_module.__name__):
        _edit(path, 'denylist: RIDE\n')
        assert live.is_allowed('RIDE')[0] is False
    assert len([r for r in caplog.records if r.levelname == 'ERROR']) == 3


def test_a_deleted_file_means_no_filter_and_a_recreated_one_is_read_again(tmp_path):
    path = tmp_path / 'filters.yaml'
    path.write_text('denylist: [NKLA]\n')
    live = ReloadingTradingFilter(str(path))
    assert live.is_allowed('NKLA')[0] is False
    path.unlink()
    assert live.is_allowed('NKLA') == (True, '')
    assert live.is_empty() is True
    path.write_text('denylist: [NKLA]\n')
    assert live.is_allowed('NKLA')[0] is False


def test_a_file_that_is_broken_at_startup_refuses_to_start(tmp_path):
    path = tmp_path / 'filters.yaml'
    path.write_text('denylist: NKLA\n')
    with pytest.raises(TradingFilterError):
        ReloadingTradingFilter(str(path))
    absent = ReloadingTradingFilter(str(tmp_path / 'absent.yaml'))
    assert absent.is_empty() is True and absent.current() == TradingFilter()


def test_everything_but_private_names_reads_through_to_the_current_filter(tmp_path):
    path = tmp_path / 'filters.yaml'
    TradingFilter(**EVERYTHING).save(str(path))
    live = ReloadingTradingFilter(str(path))
    assert live.to_dict() == EVERYTHING
    assert live.is_empty() is False
    assert (live.denylist, live.deny_exchanges, live.min_price) == (['NKLA'], ['OTC'], 5.0)
    with pytest.raises(AttributeError, match='^_secret$'):
        live._secret
    with pytest.raises(AttributeError):
        live.no_such_field
    # a half-built instance (copy, unpickle) must fail on its own missing state, not recurse
    hollow = object.__new__(ReloadingTradingFilter)
    with pytest.raises(AttributeError, match='^_stamp$'):
        hollow._stamp
