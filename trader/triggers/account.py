"""The account as a called LLM is told of it: read when it is called, and in no more than the fields that are named here.

An account number, a name or a key is in none of them. What could not be read, or cannot be relied on, says so:
an LLM that is not told of a position would believe that there is none.
"""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from typing import Any, Callable, Dict, List, Optional

from trader.triggers import private
from trader.triggers.conditions import figure

READ: Dict[str, type] = {'status': dict, 'session': dict, 'account': dict, 'portfolio': list, 'orders': list, 'risk': list}
KINDS = {'<paper account>': 'paper', '<live account>': 'live'}      # what is left of a number once it was taken out
MOST = 60                                # positions, and orders
_ENDED = ('ApiCancelled', 'Cancelled', 'Inactive', 'Filled')
_WORKING = ('PreSubmitted', 'Submitted')


def _number(value: Any) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool) and value == value and abs(value) < 1e300


def _money(value: Any, currency: Any) -> str:
    return f'{value:,.2f} {currency}' if _number(value) else 'not known'


def _figure(value: Any) -> str:
    return figure(round(value, 4) if abs(value) >= 1 else value) if _number(value) else 'not known'


def _is_contract(row: Dict[str, Any]) -> bool:
    return str(row.get('multiplier') or '1') not in ('1', '1.0', 'None')


def _instrument(row: Dict[str, Any]) -> str:
    """``AAPL (USD, conId 265598)``: BHP is a share in Sydney and another one in New York, and ``F`` an option as well."""
    kind = str(row.get('secType') or 'STK')
    said = [*([kind] if kind != 'STK' else []), *([f'multiplier {row.get("multiplier")}'] if _is_contract(row) else []), str(row.get('currency') or 'currency not known'), f'conId {row.get("conId")}']
    return f'{row.get("contract") or row.get("symbol")} ({", ".join(said)})'


def _price(row: Dict[str, Any], value: Any) -> str:
    """A limit and a stop are in the unit of the exchange, and a position's price in whole currency: 700 and 7.00 are one price."""
    magnifier = row.get('price_magnifier')
    unit = f'in 1/{figure(magnifier)} {row.get("currency")}' if _number(magnifier) and magnifier != 1 else \
        f'whether in {row.get("currency")} or in hundredths of it is not known' if row.get('price_unit_unknown') else ''
    return _figure(value) + (f' ({unit})' if unit else '')


def _left(row: Dict[str, Any]) -> Any:
    """None: it is not known how much of it still works."""
    if _number(row.get('remaining')):
        return row['remaining']
    return max(0.0, row['quantity'] - row['filled']) if _number(row.get('quantity')) and _number(row.get('filled')) else None


def _waits(row: Dict[str, Any], orders: List[Dict[str, Any]]) -> str:
    """A stop has a parent for as long as it lives: only one that still works has to fill first."""
    return f'waits for #{row["parentId"]} to fill' if row.get('parentId') and any(        # two sessions with IB can give one number to two orders
        (each.get('orderId'), each.get('clientId'), each.get('conId')) == (row['parentId'], row.get('clientId'), row.get('conId')) for each in orders) else ''


def order_in_words(row: Dict[str, Any], orders: List[Dict[str, Any]]) -> str:
    kind = str(row.get('orderType') or '')
    words = [f'#{row.get("orderId")}', str(row.get('action')), _figure(row.get('quantity')), _instrument(row), kind]
    if _number(row.get('lmtPrice')) and 'LMT' in kind:
        words.append(f'limit {_price(row, row["lmtPrice"])}')
    stop = row.get('trailStopPrice') if kind.startswith('TRAIL') else row.get('auxPrice') if kind.startswith('STP') else None
    if _number(stop):
        words.append(f'stop {_price(row, stop)}')
    said = [str(row.get('status')), *([f'{_figure(row["filled"])} filled'] if _number(row.get('filled')) and row['filled'] else []),
            *([f'{_figure(row["remaining"])} left'] if _number(row.get('remaining')) and row['remaining'] != row.get('quantity') else []),
            *filter(None, [_waits(row, orders)]), *(str(each)[:200] for each in row.get('status_notes') or [])]
    return ' '.join([*words, str(row.get('tif') or ''), f'({"; ".join(said)})'])


def _stops(row: Dict[str, Any], orders: List[Dict[str, Any]]) -> str:
    """How much of a position is behind a stop that works, and what may not work."""
    size = row['position']
    stops = [each for each in orders if each.get('conId') == row.get('conId') and each.get('action') == ('BUY' if size < 0 else 'SELL') and str(each.get('orderType')).startswith(('STP', 'TRAIL'))
             and each.get('status') not in _ENDED]
    if not stops:
        return 'no stop'
    sure = [each for each in stops if each.get('status') in _WORKING and not _waits(each, orders) and not each.get('status_notes') and _number(_left(each))]
    covered = min(abs(size), sum(_left(each) for each in sure))
    named = ', '.join(f'#{each.get("orderId")}' for each in sure)
    said = [f'stop {named}' + ('' if covered >= abs(size) else f' for {_figure(covered)} of {_figure(abs(size))} only')] if covered else ['no stop that is known to work']
    return ' and '.join(said + [f'#{each.get("orderId")} may not protect it ({each.get("status")}'
                                + ('' if _number(_left(each)) else ', how much of it is left is not known') + ''.join(f', {why}' for why in filter(None, [_waits(each, orders)])) + ''.join(f', {str(note)[:120]}' for note in each.get('status_notes') or []) + ')'
                                for each in stops if each not in sure])


def position_in_words(row: Dict[str, Any], orders: Optional[List[Dict[str, Any]]]) -> str:
    """``orders``: the working ones, None where they could not be read."""
    size, currency, result = row.get('position'), row.get('currency'), row.get('unrealizedPNL')
    if not _number(size):
        return f'{_instrument(row)}: its size is not known; read `portfolio` before you act on it'
    words = [f'{_instrument(row)}: {"short " if size < 0 else ""}{_figure(abs(size))} at {_figure(row.get("avgCost"))}{" a contract" if _is_contract(row) else ""}',
             f'now {_figure(row.get("mktPrice"))}', f'worth {_money(row.get("marketValue"), currency)}', f'result {_money(result, currency)}'
             + (f' ({row["%"]:+.1f}%)' if _number(row.get('%')) else ''),
             'its orders are not known' if orders is None else _stops(row, orders)]
    return ', '.join([*words, *(['THE BROKER DOES NOT CONFIRM IT'] if row.get('unconfirmed') else [])])


def _share(value: float) -> str:
    return f'{figure(round(value * 100, 6))}%'


def _limits(stated: Dict[Any, Any], session: Dict[str, Any], currency: Any) -> List[str]:
    """In words: what the risk gate refuses, and then what is left by the rules for sizes."""
    config, capacity, now = (session.get(name) if isinstance(session.get(name), dict) else {} for name in ('config', 'capacity', 'portfolio'))
    worth, said, known = now.get('net_liquidation'), [], {name: value for name, value in stated.items() if _number(value)}
    # Two rules hold for it, the risk gate's and the one for sizes (`desk_trades.Book.position_most`): of 25% and 10% the first alone was
    # told, and two desks had what they proposed refused by the second (2026-12-29).
    shares = [share for share in (known.get('max_position_size_pct'), config.get('max_position_pct')) if _number(share)]
    if shares:
        said.append(f'one position is at most {_share(min(shares))} of what the account is worth' + (f': {_money(worth * min(shares), currency)}' if _number(worth) else '') + ' (a currency pair is not held to it)')
    counts = ('max_open_orders', 'max_signals_per_hour')     # of these a nought is a limit, of the others it is none
    for name, words in (
            ('max_daily_loss', f'while the account has lost more than {_money(known.get("max_daily_loss"), currency)} today nothing is opened'),
            ('max_open_orders', '{} working orders at most'), ('max_signals_per_hour', '{} opening orders an hour, those of a person and of every called LLM together'),
            ('max_opening_orders_per_hour', '{} opening orders an hour in the whole account'), ('max_daily_open_notional', '{} ' + str(currency) + ' opened in a day at most, in the whole account; a currency pair is not refused for it, and counts'),
            ('max_daily_open_notional_per_strategy', '{} ' + str(currency) + ' opened in a day at most by one strategy, or by all called LLM and persons together; a currency pair is not refused for it, and counts'),
            ('max_leverage', 'all positions together at most {} times what the account is worth')):
        if known.get(name) or name in known and name in (*counts, 'max_daily_loss', 'max_leverage'):
            said.append(words.format(figure(known[name])))
    if known.get('min_margin_cushion'):
        said.append(f'nothing is opened with a margin cushion under {_share(known["min_margin_cushion"])}')
    if _number(config.get('max_position_usd')) and not (shares and _number(worth) and worth * min(shares) <= config['max_position_usd']):
        said.append(f'and one position is at most {_money(config["max_position_usd"], currency)}, whatever the account is worth')
    if _number(capacity.get('remaining_usd')) and _number(capacity.get('remaining_positions')):
        said.append(f'by the rules for sizes {_money(capacity["remaining_usd"], currency)} and {_figure(capacity["remaining_positions"])} positions are left')
    return said


def _doubts(status: Dict[str, Any], currency: Any) -> Dict[str, List[str]]:
    """What MMR itself says of how far this can be relied on, and why nothing would be opened now."""
    doubts, refused = [], []
    if status.get('ib_account_managed') is False:
        doubts.append('the login at IBKR does not manage this account: it reads as empty, whatever is in it')
        refused.append('the login does not manage the account')
    if status.get('ib_upstream_connected') is not True:
        doubts.append('MMR is not connected to IBKR: this is what was known before')
        refused.append('there is no connection to IBKR')
    elif status.get('ib_answering') is False:
        doubts.append('IBKR does not answer just now: this may be old')
    journal, loss = status.get('execution_journal'), status.get('daily_loss_refuses_openings')
    if isinstance(journal, dict) and journal.get('healthy') is False:
        refused.append('the journal of orders is not healthy')
    if loss:
        refused.append(f'the account has lost {_money(-loss["daily_pnl"], currency)} today and the limit is {_money(loss.get("max_daily_loss"), currency)}'
                       if isinstance(loss, dict) and _number(loss.get('daily_pnl')) else "the day's loss is at its limit")
    if status.get('config_findings'):
        refused.append('trader.yaml has something in it that MMR does not understand')
    if status.get('account_values_warning'):
        doubts.append('what the account is worth could not be read in full')
    return {'doubts': doubts, 'refused': refused}


def _why(answer: Any) -> str:
    """Of an answer that is none: ``error`` can be a word, a flag, or an answer inside an answer."""
    if isinstance(answer, dict):
        for name in ('error', 'message', 'text'):
            if isinstance(answer.get(name), str) and answer[name].strip():
                return answer[name].strip()[:200]
    return 'it answered in no way that is understood' if answer else 'no answer'


def facts(ask: Callable[[List[str]], Any]) -> Dict[str, Any]:
    """``ask``: a command of ``mmr``, and what it answered in JSON. All of them at once."""
    with ThreadPoolExecutor(len(READ)) as workers:
        answers = dict(zip(READ, workers.map(lambda name: ask([name]), READ)))
    read = {name: answer['data'] for name, answer in answers.items() if isinstance(answer, dict) and answer.get('success') is not False and isinstance(answer.get('data'), READ[name])
            and all(isinstance(row, dict) for row in (answer['data'] if READ[name] is list else []))}
    status, session = read.get('status', {}), read.get('session', {})
    now = session.get('portfolio') if isinstance(session.get('portfolio'), dict) else {}
    currency = now.get('currency') or session.get('base_currency') or 'in the currency of the account'
    said: Dict[str, Any] = {'kind': KINDS.get(private.without(str(status.get('account'))), 'not known: treat it as live')}
    doubts = _doubts(status, currency) if status else {'doubts': ['whether MMR is connected to IBKR could not be read'], 'refused': []}
    notes = [str(note)[:300] for note in answers['portfolio'].get('notes') or []][:5] if 'portfolio' in read else []
    if doubts['doubts'] or notes:
        said['not_to_be_relied_on'] = doubts['doubts'] + notes
    if now:
        said['worth'], said['available_funds'] = (_money(now.get(name), currency) for name in ('net_liquidation', 'available_funds'))
        said['result_of_the_positions_today'] = _money(now.get('daily_pnl'), now.get('daily_pnl_currency') or currency)
    day = status.get('account_day')
    if isinstance(day, dict) and _number(day.get('judged')):         # what is held has no part of what was closed today
        said['result_of_the_account_today'] = _money(day['judged'], currency) + ', by which the limit of the daily loss goes' \
            + (f'; {_money(day["realized"], currency)} of it from what was closed' if _number(day.get('realized')) else '')
    cash = read.get('account', {}).get('cash')
    if isinstance(cash, dict) and isinstance(cash.get('currencies'), dict) and not read['account'].get('cash_error'):
        said['cash'] = [_money((each or {}).get('cash'), name) for name, each in cash['currencies'].items()]
    elif 'account' in read:
        said['cash'] = 'not known' + (f': {str(read["account"]["cash_error"])[:200]}' if read['account'].get('cash_error') else '')
    orders = read.get('orders')
    if 'portfolio' in read:
        rows = [row for row in read['portfolio'] if row.get('position') != 0]
        said['positions'] = [position_in_words(row, orders) for row in rows[:MOST]] + ([f'and {len(rows) - MOST} more: `portfolio` has them'] if len(rows) > MOST else []) \
            or ('none' if not said.get('not_to_be_relied_on') else 'none that MMR can see: see not_to_be_relied_on')
    if orders is not None:
        said['working_orders'] = [order_in_words(row, orders) for row in orders[-MOST:]] + ([f'and {len(orders) - MOST} earlier ones: `orders` has them'] if len(orders) > MOST else []) or 'none'
    if 'risk' in read or 'session' in read:
        said['limits'] = _limits({row.get('limit'): row.get('value') for row in read.get('risk', [])}, session, currency)
    if isinstance(session.get('not_permitted'), list) and session['not_permitted']:
        said['the_broker_does_not_let_it_open'] = [str(each)[:300] for each in session['not_permitted'][:10]]
    if isinstance(session.get('warnings'), list) and session['warnings']:
        said['warnings'] = [str(each)[:300] for each in session['warnings'][:10]]
    if doubts['refused']:
        said['openings_are_refused'] = ' and '.join(doubts['refused'])
    if unread := {name: _why(answer) for name, answer in answers.items() if name not in read}:
        said['not_read'] = unread
    return said
