"""An amount says which currency it is in (audit 2026-11-14, B5.13).

``--amount`` and a proposal's ``amount`` are notionals in the ACCOUNT's base
currency, sized through its FX rate. Nothing said so: the help called it a
"Dollar amount", the listing printed ``$300``, and a proposal showed
``"amount": 300.0`` beside a ``currency`` that is the INSTRUMENT's. Found live
2026-11-16: ``--amount 300`` on a CAD account bought US$202 of PFE.
"""

from __future__ import annotations

import pytest

import trader.mmr_cli as cli
from trader.data.proposal_store import ProposalStore
from trader.sdk import MMR
from trader.trading.proposal import ExecutionSpec, TradeProposal


def _option(parser, command, flag):
    subparsers = next(action for action in parser._actions if getattr(action, 'choices', None)
                      and command in action.choices)
    return next(action for action in subparsers.choices[command]._actions if flag in action.option_strings)


@pytest.mark.parametrize('command', ['buy', 'sell', 'propose'])
def test_the_help_says_whose_currency_an_amount_is_in(command):
    text = _option(cli.build_parser(), command, '--amount').help
    assert "ACCOUNT's base currency" in text and "not the instrument's" in text
    assert 'Dollar' not in text


@pytest.mark.parametrize(('amount', 'shown'), [(300.0, '300 (base ccy)'), (5000, '5,000 (base ccy)'),
                                                (1234567.4, '1,234,567 (base ccy)')])
def test_an_amount_is_never_shown_with_a_bare_dollar_sign(amount, shown):
    assert cli._amount_text(amount) == shown


def _mmr_with_store(tmp_duckdb_path):
    mmr = object.__new__(MMR)
    store = ProposalStore(tmp_duckdb_path)
    mmr._proposal_store = lambda: store
    return mmr, store


def test_a_proposal_states_the_amounts_currency_beside_the_instruments(tmp_duckdb_path):
    mmr, store = _mmr_with_store(tmp_duckdb_path)
    proposal_id = store.add(TradeProposal(symbol='BHP', action='BUY', amount=5000.0, currency='AUD',
                                          exchange='ASX', execution=ExecutionSpec(order_type='MARKET')))
    detail = mmr.proposal_detail(proposal_id)
    assert (detail['amount'], detail['amount_currency'], detail['currency']) == (
        5000.0, 'account base currency', 'AUD')
    assert detail['trusted']['amount_currency'] == 'account base currency'
    assert detail['trusted']['currency'] == 'AUD'
    assert detail['exchange'] == detail['trusted']['exchange'] == 'ASX'      # as it was stated: two listings can be in one currency


def test_the_label_the_cli_prints_is_the_one_the_sdk_stores():
    assert cli.AMOUNT_CURRENCY == 'account base currency'
