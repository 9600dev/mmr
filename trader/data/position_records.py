"""Shared formatting for the SDK and the read-only positions RPC."""
import pandas as pd

from trader.common.ib_compat import num


def extract_contract(contract) -> dict:
    """Extract contract fields whether it's a Contract object or a dict.

    ``multiplier`` is the text the contract states ('' for a stock, '100'
    for an equity option): what one unit of the contract controls."""
    if isinstance(contract, dict):
        return {
            'conId': contract.get('conId', ''),
            'symbol': contract.get('localSymbol') or contract.get('symbol', ''),
            'secType': contract.get('secType', ''),
            'currency': contract.get('currency', ''),
            'multiplier': str(contract.get('multiplier', '') or '').strip(),
        }
    return {
        'conId': contract.conId,
        'symbol': contract.localSymbol or contract.symbol,
        'secType': contract.secType,
        'currency': contract.currency,
        'multiplier': str(getattr(contract, 'multiplier', '') or '').strip(),
    }


def position_frame(pos_list) -> pd.DataFrame:
    """The one representation shared by the SDK and the CLI's compact read."""
    rows = []
    for p in pos_list:
        # Position is a NamedTuple; msgpack may deserialize as a plain list
        if isinstance(p, (list, tuple)) and not hasattr(p, 'account'):
            account, contract, position, avg_cost = p[0], p[1], p[2], p[3]
        else:
            account, contract, position, avg_cost = p.account, p.contract, p.position, p.avgCost
        # ib_async 3 holds a position's size and cost as Decimal; every
        # reader of this frame (tables, --json, the resize maths) is float.
        position, avg_cost = num(position), num(avg_cost)

        con = extract_contract(contract)
        rows.append({
            'account': account,
            'conId': con['conId'],
            'symbol': con['symbol'],
            'secType': con['secType'],
            'position': position,
            'avgCost': avg_cost,
            'currency': con['currency'],
            'total': position * avg_cost,
        })

    df = pd.DataFrame(rows)
    if not df.empty:
        df = df.sort_values(by='currency').reset_index(drop=True)
    return df
