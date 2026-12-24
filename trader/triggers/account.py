"""The account as a called LLM is told of it: read when it is called, and in no more than the fields that are named here.

An account number, a name or a key is in none of them. What could not be read says so: an LLM that
is not told of a position would believe that there is none.
"""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from typing import Any, Callable, Dict, List

from trader.triggers import private
from trader.triggers.conditions import figure

READ = ('status', 'session', 'account', 'portfolio', 'orders', 'risk', 'market-hours')
KINDS = {'<paper account>': 'paper', '<live account>': 'live'}      # what is left of a number once it was taken out
MOST = 60                                # positions, and orders: the largest and the latest


def _number(value: Any) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool) and value == value


def _money(value: Any, currency: Any) -> str:
    return f'{value:,.2f} {currency}' if _number(value) else 'not known'


def _instrument(row: Dict[str, Any]) -> str:
    """``AAPL``, and of anything but a share what it is: ``F`` is an option as well."""
    kind = str(row.get('secType') or 'STK')
    if kind == 'STK':
        return str(row.get('symbol'))
    multiplier = row.get('multiplier')
    return f'{row.get("contract") or row.get("symbol")} ({kind}' + (f', multiplier {multiplier}' if str(multiplier or '1') not in ('1', '1.0') else '') + f', conId {row.get("conId")})'


def order_in_words(row: Dict[str, Any]) -> str:
    kind, words = str(row.get('orderType') or ''), [f'#{row.get("orderId")}', str(row.get('action')), figure(row.get('quantity') or 0), _instrument(row), str(row.get('orderType'))]
    if _number(row.get('lmtPrice')) and 'LMT' in kind:
        words.append(f'limit {figure(row["lmtPrice"])}')
    stop = row.get('trailStopPrice') if kind.startswith('TRAIL') else row.get('auxPrice') if kind.startswith('STP') else None
    if _number(stop):
        words.append(f'stop {figure(stop)}')
    if _number(row.get('filled')) and row['filled']:
        words.append(f'{figure(row["filled"])} filled')
    return ' '.join([*words, str(row.get('tif') or ''), f'({row.get("status")})'])


def position_in_words(row: Dict[str, Any], orders: Any) -> str:
    """``orders``: the rows of the working orders, None where they could not be read."""
    size, currency, value, result = row.get('position') or 0, row.get('currency'), row.get('marketValue'), row.get('unrealizedPNL')
    contract = str(row.get('multiplier') or '1') not in ('1', '1.0')
    words = [f'{_instrument(row)}: {"short " if size < 0 else ""}{figure(abs(size))} at {_figure(row.get("avgCost"))}{" a contract" if contract else ""} {currency}',
             f'now {_figure(row.get("mktPrice"))}', f'worth {_money(value, currency)}', f'result {_money(result, currency)}'
             + (f' ({row["%"]:+.1f}%)' if _number(row.get('%')) else '')]
    if orders is None:
        return ', '.join([*words, 'its orders are not known'])
    closing = [each for each in orders if each.get('conId') == row.get('conId') and each.get('action') == ('BUY' if size < 0 else 'SELL')]
    stops = [each for each in closing if str(each.get('orderType')).startswith(('STP', 'TRAIL'))]
    words.append('stop ' + ' and '.join(f'#{each.get("orderId")}' for each in stops) if stops else 'no stop')
    return ', '.join([*words, *(['the broker does not confirm it'] if row.get('unconfirmed') else [])])


def _figure(value: Any) -> str:
    return figure(round(value, 4) if abs(value) >= 1 else value) if _number(value) else 'not known'


def _rows(answer: Any) -> List[Dict[str, Any]]:
    return [row for row in answer if isinstance(row, dict)] if isinstance(answer, list) else []


def _limits(stated: Dict[str, float], session: Dict[str, Any], currency: Any) -> List[str]:
    """In words, with what is left of each."""
    config, capacity, now = session.get('config') or {}, session.get('capacity') or {}, session.get('portfolio') or {}
    worth, said = now.get('net_liquidation'), []
    share = stated.get('max_position_size_pct')
    if _number(share):
        said.append(f'one position: at most {share:.0%} of the account' + (f', {_money(worth * share, currency)}' if _number(worth) else '')
                    + (f'; what is sized for you at most {_money(config.get("max_position_usd"), currency)}' if _number(config.get('max_position_usd')) else ''))
    if _number(capacity.get('remaining_usd')) and _number(capacity.get('remaining_positions')):
        said.append(f'all positions: {_money(capacity["remaining_usd"], currency)} and {capacity["remaining_positions"]} positions more')
    loss = stated.get('max_daily_loss')
    if _number(loss):
        said.append(f'a loss of {_money(loss, currency)} in a day ends all openings until the next')
    for name, words in (('max_open_orders', '{} working orders at most'), ('max_signals_per_hour', '{} opening orders an hour, those of a person and of every called LLM together'),
                        ('max_opening_orders_per_hour', '{} opening orders an hour in the whole account'), ('max_leverage', 'positions of at most {} times what the account is worth')):
        value = stated.get(name)
        if _number(value) and (value or not name.startswith('max_opening')):
            said.append(words.format(figure(value)))
    return said


def facts(ask: Callable[[List[str]], Any]) -> Dict[str, Any]:
    """``ask``: a command of ``mmr``, and what it answered in JSON. All of them at once."""
    with ThreadPoolExecutor(len(READ)) as workers:
        answers = dict(zip(READ, workers.map(lambda name: ask([name]), READ)))
    read = {name: answer['data'] for name, answer in answers.items() if isinstance(answer, dict) and 'data' in answer}
    status, session, risk = (read.get(name) or {} for name in ('status', 'session', 'risk'))
    now = session.get('portfolio') or {}
    currency = now.get('currency') or session.get('base_currency')
    said: Dict[str, Any] = {'kind': KINDS.get(private.without(str(status.get('account'))), 'not known: treat it as live')}
    if now:
        said['worth'], said['free_for_new_positions'] = (_money(now.get(name), currency) for name in ('net_liquidation', 'available_funds'))
        said['result_today'] = _money(now.get('daily_pnl'), now.get('daily_pnl_currency') or currency)
    cash = ((read.get('account') or {}).get('cash') or {}).get('currencies')
    if isinstance(cash, dict):
        said['cash'] = [_money((each or {}).get('cash'), name) for name, each in cash.items()]
    orders = _rows(read['orders']) if 'orders' in read else None
    if 'portfolio' in read:
        rows = sorted((row for row in _rows(read['portfolio']) if row.get('position')), key=lambda row: -abs(row.get('marketValue') or 0))
        said['positions'] = [position_in_words(row, orders) for row in rows[:MOST]] + ([f'and {len(rows) - MOST} smaller ones: `portfolio` has them'] if len(rows) > MOST else []) or 'none'
    if orders is not None:
        said['working_orders'] = [order_in_words(row) for row in orders[-MOST:]] + ([f'and {len(orders) - MOST} earlier ones: `orders` has them'] if len(orders) > MOST else []) or 'none'
    if risk or session:
        said['limits'] = _limits({row.get('limit'): row.get('value') for row in _rows(risk)}, session, currency)
    refused = [words for name, words in (('daily_loss_refuses_openings', "the day's loss is at its limit"), ('config_findings', 'trader.yaml has something in it that MMR does not understand')) if status.get(name)]
    if status and status.get('ib_upstream_connected') is not True:
        refused.append('there is no connection to IBKR')
    if isinstance(session.get('warnings'), list) and session['warnings']:
        said['warnings'] = [str(each)[:300] for each in session['warnings'][:10]]
    if refused:
        said['openings_are_refused'] = ' and '.join(refused)
    markets = _rows(read.get('market-hours'))
    if markets:
        said['markets'] = [f'{row.get("exchange")} {str(row.get("status")).lower()}' + (f' ({row["session"]})' if row.get('status') == 'OPEN' and row.get('session') else '')
                           + f', {row.get("next_event")} {row.get("relative")}' for row in markets]
    unread = {name: str((answer.get('error') or answer.get('message') or answer.get('text') if isinstance(answer, dict) else '') or 'no answer')[:200] for name, answer in answers.items() if name not in read}
    if unread:
        said['not_read'] = unread
    return said
