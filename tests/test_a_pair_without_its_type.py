"""`glance EURUSD` is about a share of that name. An LLM typed it twice in a row and was told no more than that it could not be resolved (paper, 2026-12-23)."""

from unittest.mock import MagicMock

import pytest

from trader import mmr_cli
from trader.sdk import MMR, pair_in_words


@pytest.mark.parametrize('typed, says', [
    ('EURUSD', 'EURUSD is a currency pair: add --sectype CASH'), ('eur/gbp', 'EURGBP is a currency pair: add --sectype CASH'), ('XAUUSD', 'XAUUSD is a metal: add --sectype CMDTY'),
    ('GOOGLE', ''), ('USDUSD', ''), ('EUR', ''), ('BRK B', ''), ('USDXAU', ''), (265598, ''), (None, ''), ('', '')])
def test_what_a_pair_needs(typed, says):
    assert pair_in_words(typed) == says


def _mmr() -> MMR:
    sdk = object.__new__(MMR)
    client = MagicMock()
    client.is_setup = True
    client.rpc.return_value.resolve_symbol.return_value = client.rpc.return_value.resolve_contract.return_value = []
    sdk._client = client
    return sdk


@pytest.mark.parametrize('typed, sec_type, says', [('EURUSD', 'STK', '. EURUSD is a currency pair: add --sectype CASH'), ('GBPEUR', 'CASH', ''), ('GOOGLE', 'STK', '')])
def test_a_pair_that_is_not_found_as_a_share_says_so(typed, sec_type, says):
    with pytest.raises(ValueError) as refused:
        _mmr()._resolve_contract(typed, sec_type=sec_type)
    assert str(refused.value) == f'Could not resolve symbol: {typed}{says}'
    assert mmr_cli._as_ib_spells_it(typed, sec_type) == says.removeprefix('. ')
