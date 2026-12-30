"""What this account may not open, by IB's own refusals: words, and no decision.

IB says whether an account may trade something only when an order for it is shown. Two LLM desks watched
cryptocurrencies for hours on an account that may not buy one (2026-12-24 and 25), and the second did not know
what the first had been told. A proposal that was refused keeps why, and whoever plans the next one is told.
"""

import re
from typing import Any, Iterable, List, NamedTuple, Optional

_PREVIEW = re.compile(r'whatIfOrder was refused by the broker: (\d+) (.+?)\) — refusing to open new', re.S)
_PERMISSION = re.compile(r'regulatory restriction|trading permission|not allowed to open|no permission|not permitted|products are not allowed', re.I)


class Refused(NamedTuple):
    sec_type: str
    currency: str
    symbol: str
    at: Any                     # when the proposal was filed
    reason: str


def words_of_ib(text: Any) -> Optional[tuple]:
    """``(its number, its words)`` of an opening that IB refused when it was shown to it, before it was sent."""
    found = _PREVIEW.search(str(text))
    if found is None:
        return None
    return found.group(1), ' '.join(found.group(2).replace('<br>', ' ').split()).removeprefix('Order rejected - reason:').rstrip('. ')


def refused_for_want_of_permission(proposals: Iterable[Any]) -> List[Refused]:
    """Of proposals, the newest first: each kind of instrument in one currency whose last order that came to anything was refused
    because the account may not trade it. One that was placed since says that it may."""
    seen, refused = set(), []
    for each in proposals:
        kind = (str(each.sec_type or 'STK').upper(), str(each.currency or '').upper())
        said = words_of_ib(each.rejection_reason) if each.status == 'FAILED' else None
        if kind in seen or not (each.status == 'EXECUTED' or said is not None and _PERMISSION.search(said[1])):
            continue
        seen.add(kind)
        if said is not None:
            refused.append(Refused(*kind, str(each.symbol), each.updated_at or each.created_at, said[1]))
    return refused


def in_words(each: Refused) -> str:
    kind = ' '.join(part for part in (each.sec_type, each.currency) if part)
    return f'IB refused an opening in {each.symbol} ({kind}) on {each.at:%Y-%m-%d}: {each.reason}'
