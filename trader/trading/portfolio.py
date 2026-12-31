from ib_async.contract import Contract
from ib_async.objects import PnLSingle, PortfolioItem, Position
from trader.common.ib_compat import num, num_or_none
from trader.common.logging_helper import log_method, setup_logging


logging = setup_logging(module_name='portfolio')

import datetime as dt
import math

from typing import Dict, List, Optional, Tuple


def as_last_told(item: PortfolioItem, live: Optional[PnLSingle], live_is_later: bool) -> Tuple[float, float, float]:
    """The price, the value and the unrealized result of a holding: of what IBKR told last.

    IBKR marks a row of the portfolio every three minutes, and tells the result of one position every second. Ten minutes into a
    trade the row of 32 TSLA said -0.04 USD where the trade had lost 16 (2026-12-31), and the two had been 35 USD apart within
    a minute. They are the same figures in the same currency: AIG 844.03 and 843.96, each of sixteen holdings alike.

    The row as it is, where the other did not come later, is of another size (a fill that only one of them has), lacks a figure,
    or where the price of the row is in a unit that its own value does not follow from: nothing is worked out then."""
    row = num(item.marketPrice), num(item.marketValue), num(item.unrealizedPNL)
    size = num(item.position)
    if live is None or not live_is_later or not size or num_or_none(live.position) != size:
        return row
    value, unrealized = num_or_none(live.value), num_or_none(live.unrealizedPnL)
    if value is None or unrealized is None or not math.isfinite(value) or not math.isfinite(unrealized) or not value:
        return row
    try:
        of_one = size * float(item.contract.multiplier or 1)
    except ValueError:
        return row
    if not of_one or value / of_one <= 0 or not abs(row[0] * of_one - row[1]) <= 0.01 * abs(row[1]):
        return row
    return round(value / of_one, 6), round(value, 2), round(unrealized, 2)


class Portfolio():
    def __init__(self, ib_account: Optional[str] = None):
        self.positions: Dict[Tuple[str, Contract], Position] = {}
        self.portfolio_items: Dict[Tuple[str, Contract], PortfolioItem] = {}
        self.ib_account = ib_account
        self.told_at: Dict[Tuple[str, int], dt.datetime] = {}       # when the row of a holding came last

    def add_position(self, position: Position) -> None:
        if self.ib_account and position.account != self.ib_account:
            return

        key = (position.account, position.contract)
        if key in self.positions:
            logging.debug('updating position {}'.format(position))

        self.positions[key] = position

    def get_positions(self) -> List[Position]:
        return list(self.positions.values())

    def add_portfolio_item(self, portfolio_item: PortfolioItem):
        if self.ib_account and portfolio_item.account != self.ib_account:
            return

        key = (portfolio_item.account, portfolio_item.contract)
        if key in self.portfolio_items:
            logging.debug('updating portfolio item {}'.format(portfolio_item))

        self.portfolio_items[key] = portfolio_item
        self.told_at[(portfolio_item.account, portfolio_item.contract.conId)] = dt.datetime.now()

    def get_portfolio_items(self) -> List[PortfolioItem]:
        return list(self.portfolio_items.values())
