"""`mmr movers` lists what moves NOW.

TwelveData keeps a name in its list at its last trade on the overnight venue for
the whole day after. Measured on 2026-12-30 at 12:10 in New York: 28 of the 50
gainers and 16 of the 50 losers. SEED stood at +95.65% by a trade of 02:37 and had
fallen by 13.87%; FLD at +58.25% by one of 112 shares, and was down by 6.62%.
"""
import datetime as dt
import json
from unittest.mock import MagicMock
from zoneinfo import ZoneInfo

import pytest

from trader import mmr_cli
from trader.sdk import MMR


def _at(clock: str) -> float:
    return dt.datetime.fromisoformat(f'2026-12-30 {clock}').replace(tzinfo=ZoneInfo('America/New_York')).timestamp()


def _row(symbol, change_pct, at='12:09:00', night=False, last=10.0):
    return {'symbol': symbol, 'name': symbol, 'exchange': 'BLUE OCEAN' if night else 'NASDAQ',
            'mic_code': 'OCEA' if night else 'XNMS', 'datetime': f'2026-12-30 {at}', 'last': last, 'high': 0, 'low': 0,
            'volume': 112, 'change': last * change_pct / 100, 'percent_change': change_pct}


def _quote(symbol, change_pct, at='12:09:30', close='7.5'):
    return {'symbol': symbol, 'exchange': 'NASDAQ', 'mic_code': 'XNCM', 'last_quote_at': _at(at), 'close': close,
            'volume': '69062', 'change': '-0.5', 'percent_change': str(change_pct)}


def _mmr(rows, quotes):
    sdk = MMR.__new__(MMR)
    client = MagicMock()
    client.get_market_movers.return_value.as_json.return_value = {'values': rows}
    if isinstance(quotes, Exception):
        client.quote.side_effect = quotes
    else:
        client.quote.return_value.as_json.return_value = quotes
    sdk._twelvedata_rest_client = client
    return sdk, client


def _movers(sdk, direction='gainers'):
    return sdk.movers(direction=direction, source='twelvedata')


def test_a_gainer_of_the_night_that_has_fallen_since_is_not_listed():
    sdk, client = _mmr([_row('SEED', 95.65, '02:37:00', night=True), _row('CYCU', 77.9)],
                       _quote('SEED', -13.87))
    frame = _movers(sdk)
    assert list(frame.ticker) == ['CYCU']
    assert client.quote.call_args.kwargs == {'symbol': 'SEED'}, 'only the names of the night are asked for'
    assert 'note' not in frame.attrs


def test_one_that_still_rises_is_listed_at_what_it_is_now_and_in_that_place():
    sdk, _ = _mmr([_row('AAA', 95.0, '03:59:00', night=True), _row('BBB', 90.0, '01:06:00', night=True), _row('CYCU', 77.9)],
                  {'AAA': _quote('AAA', 12.5), 'BBB': _quote('BBB', 80.0)})
    frame = _movers(sdk)
    assert list(frame.ticker) == ['BBB', 'CYCU', 'AAA']
    last = frame.iloc[2]
    assert (last.close, last.volume, last.change_pct, last.exchange) == (7.5, 69062, 12.5, 'NASDAQ')


def test_a_loser_of_the_night_that_has_risen_since_is_not_listed():
    sdk, _ = _mmr([_row('MAAS', -40.0, '03:58:00', night=True), _row('FFR', -98.2)], _quote('MAAS', 3.0))
    assert list(_movers(sdk, 'losers').ticker) == ['FFR']


def test_in_the_night_the_trade_of_the_night_is_the_later_one_and_stands():
    sdk, _ = _mmr([_row('SEED', 95.65, '02:37:00', night=True, last=0.9994)],
                  {**_quote('SEED', 1.0), 'last_quote_at': _at('02:37:00') - 7 * 3600})
    (row,) = _movers(sdk).to_dict('records')
    assert (row['close'], row['exchange'], row['change_pct']) == (0.9994, 'BLUE OCEAN', 95.65)


@pytest.mark.parametrize('quotes, why', [
    (RuntimeError('429 run out of credits'), 'their quotes could not be read (RuntimeError)'),
    ({'SEED': {'code': 404, 'message': 'not found'}, 'FLD': _quote('FLD', -6.6)}, 'the vendor has no quote of them'),
])
def test_one_whose_quote_is_not_known_is_left_out_and_named(quotes, why, monkeypatch, capsys):
    sdk, _ = _mmr([_row('SEED', 95.65, '02:37:00', night=True), _row('FLD', 58.25, '02:37:00', night=True), _row('CYCU', 77.9)], quotes)
    frame = _movers(sdk)
    assert list(frame.ticker) == ['CYCU']
    names = 'SEED, FLD' if isinstance(quotes, Exception) else 'SEED'
    note = f'Left out: {names}. The vendor lists them by a trade of the night, and {why}.'
    assert frame.attrs['note'] == note

    monkeypatch.setattr(mmr_cli, '_json_mode', True)
    args = mmr_cli.build_parser().parse_args(['movers', '--source', 'twelvedata', '--num', '1'])
    mmr_cli._handle_movers(sdk, args)
    said = json.loads(capsys.readouterr().out)
    assert said['notes'] == [note] and [row['ticker'] for row in said['data']] == ['CYCU']


def test_a_list_with_no_name_of_the_night_asks_for_no_quote():
    sdk, client = _mmr([_row('CYCU', 77.9)], {})
    assert list(_movers(sdk).ticker) == ['CYCU']
    client.quote.assert_not_called()


def test_a_name_that_is_listed_for_both_venues_is_listed_once_by_its_later_trade():
    sdk, client = _mmr([_row('APWC', 45.0, '03:56:00', night=True), _row('APWC', 31.58), _row('CYCU', 77.9)], {})
    frame = _movers(sdk)
    assert list(zip(frame.ticker, frame.change_pct)) == [('CYCU', 77.9), ('APWC', 31.58)]
    client.quote.assert_not_called()
