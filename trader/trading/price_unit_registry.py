"""What IB has said, in this process, about the unit an instrument is quoted in.

Filled at the one place IB's contract details arrive (``ibreactive.contract_details_within``)
and read where an order is sized or valued (``TradeExecutioner._multiplier``). A row of the
local catalogue is not entered: only IB's own answer, given to this process, may make an
order worth less than its price says (``price_units``: the rule).

Kept per conId for the life of the process: a contract's unit does not change. Only the
instruments the question is about are kept, so a scan of a market leaves nothing here.
"""

import logging
from typing import Any, Dict, Iterable, Optional

from trader.trading.price_units import may_be_magnified, usable_magnifier

_STATED: Dict[int, int] = {}


def remember(details: Optional[Iterable[Any]]) -> None:
    """Enter what these contract details state. Never raises: it stands in the way of every
    lookup, and a lookup is not lost because of what it says about a unit."""
    try:
        for detail in details or ():
            contract = getattr(detail, 'contract', None)
            conid = getattr(contract, 'conId', None)
            magnifier = usable_magnifier(getattr(detail, 'priceMagnifier', None))
            if type(conid) is not int or conid <= 0 or magnifier is None:
                continue
            if magnifier != 1 or may_be_magnified(getattr(contract, 'secType', ''), getattr(contract, 'currency', '')):
                _STATED[conid] = magnifier
    except Exception as ex:
        logging.warning('the price units of a contract lookup were not read (%s: %s)', type(ex).__name__, ex)


def stated_magnifier(conid: Any) -> Optional[int]:
    """The magnifier IB stated for this conId, or None when it has not been asked."""
    return _STATED.get(conid) if type(conid) is int else None


def not_known(contract: Any) -> bool:
    """Is this an instrument whose unit has to be asked for, and has not been told?"""
    conid = getattr(contract, 'conId', None)
    return (type(conid) is int and conid > 0 and conid not in _STATED
            and may_be_magnified(getattr(contract, 'secType', ''), getattr(contract, 'currency', '')))


def forget() -> None:
    """As at the start of the process (the tests)."""
    _STATED.clear()
