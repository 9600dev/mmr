"""The row holds the instrument's own symbol, and the review block shows the
pinned conId with what the catalogue says it is (owner decision 24, unit D83).

The owner's answer: "refused at propose unless the entry reduces a holding;
IB's own symbol stored; conId shown under TRUSTED; a mismatched reduction
still placed".

What this file holds is the second and third clause:

  * BUG-56 - a row was stored under the text the caller typed, so a pair typed
    ``EURUSD`` failed the server's symbol match at approval (IB names that
    pair EUR). The row now holds the symbol of the contract propose resolved;
    the typed text is kept in ``metadata['symbol_as_typed']``.
  * BUG-07, the display half - the review block did not show the conId
    approval trades. It shows it now, with ``con_id_check``: what the local
    catalogue says that conId is, asked when the block is built and never
    read from the metadata.

The first clause - the check of a conId the CALLER pins - is not in this
tree: a caller-pinned proposal is stored exactly as before, and the strict
xfail of ``tests/invariants/test_approve_sends_what_was_reviewed.py`` that
names BUG-07 still stands.

Driven through the real ``MMR.propose`` / ``MMR.proposal_detail`` and a real
proposal store; only the RPC transport is replaced
(``tests/approve_pipeline_fakes.py``). The numbers of this file's own
instruments are invented.
"""
from __future__ import annotations

import argparse
import copy

import pytest

from approve_pipeline_fakes import AMD, BHP, NVDA, CATALOGUE, Instrument, RecordingRpc, executor_proposal, make_sdk
from trader import mmr_cli
from trader.sdk import names_instrument

# A currency pair as IB names it: by its base, quoted in the other currency.
EUR = Instrument('EUR', 7700451, sec_type='CASH', exchange='IDEALPRO', primary='', currency='USD',
                 valid_exchanges='IDEALPRO')
_WORLD = CATALOGUE + (EUR,)


@pytest.fixture
def store_path(tmp_path):
    return str(tmp_path / 'proposals.duckdb')


def _row(sdk, proposal_id):
    return sdk._proposal_store().get(proposal_id)


# --------------------------------------------------------------------------
# Which typed texts name an instrument
# --------------------------------------------------------------------------

@pytest.mark.parametrize('typed, symbol, local_symbol, sec_type, currency, expected', [
    ('AMD', 'AMD', 'AMD', 'STK', 'USD', True),
    ('amd ', 'AMD', '', 'STK', 'USD', True),                 # as typed: case and padding
    ('RDS A', 'RDSA', 'RDS A', 'STK', 'USD', True),          # a class share by its local symbol
    ('RDSA', 'RDSA', 'RDS A', 'STK', 'USD', True),
    ('EUR', 'EUR', 'EUR.USD', 'CASH', 'USD', True),
    ('EURUSD', 'EUR', '', 'CASH', 'USD', True),              # the three spellings of a pair
    ('EUR.USD', 'EUR', '', 'CASH', 'USD', True),
    ('eur/usd', 'EUR', '', 'CASH', 'USD', True),
    ('EURUSD', 'EUR', '', 'STK', 'USD', False),              # ... name no stock
    ('EUR.USD', 'EUR', '', 'STK', 'USD', False),
    ('EUR/USD', 'EUR', '', 'STK', 'USD', False),
    ('EURGBP', 'EUR', '', 'CASH', 'USD', False),             # another pair
    ('EUR-USD', 'EUR', '', 'CASH', 'USD', False),            # nothing fuzzier
    ('EURUSD', 'EUR', '', 'CASH', '', False),                # a pair that states no quote currency
    ('AM', 'AMD', 'AMD', 'STK', 'USD', False),               # a cut
    ('AMDX', 'AMD', 'AMD', 'STK', 'USD', False),             # a longer one
    ('NVDA', 'AMD', 'AMD', 'STK', 'USD', False),
    ('', 'AMD', 'AMD', 'STK', 'USD', False),
    ('AMD', '', '', 'STK', 'USD', False),                    # a contract that states no symbol names nothing
    ('', '', '', 'STK', 'USD', False),
    (None, None, None, None, None, False),
])
def test_which_typed_texts_name_an_instrument(typed, symbol, local_symbol, sec_type, currency, expected):
    assert names_instrument(typed, symbol, local_symbol, sec_type, currency) is expected


# --------------------------------------------------------------------------
# Rule 1: the row holds the instrument's own symbol
# --------------------------------------------------------------------------

def test_a_pair_typed_as_six_letters_is_stored_under_the_symbol_ib_gives_it(store_path):
    """Typed ``EURUSD``, resolved by propose itself: stored as ``EUR``, the
    typed text kept beside it."""
    rpc = RecordingRpc(catalogue=_WORLD)
    sdk = make_sdk(store_path, rpc)

    proposal_id, _, _ = sdk.propose('EURUSD', 'BUY', quantity=20_000.0, sec_type='CASH')

    row = _row(sdk, proposal_id)
    assert row.symbol == 'EUR'
    assert row.metadata['symbol_as_typed'] == 'EURUSD'
    assert row.metadata['con_id'] == EUR.con_id
    assert sdk.proposal_detail(proposal_id)['trusted']['symbol'] == 'EUR'


def test_a_symbol_typed_as_the_instrument_spells_it_is_stored_as_it_was(store_path):
    """The control: nothing is added to a row whose symbol was already the instrument's own."""
    rpc = RecordingRpc(catalogue=_WORLD)
    sdk = make_sdk(store_path, rpc)

    proposal_id, _, _ = sdk.propose('AMD', 'BUY', quantity=3.0, **AMD.hints)

    row = _row(sdk, proposal_id)
    assert row.symbol == 'AMD'
    assert 'symbol_as_typed' not in row.metadata


def test_the_text_that_was_typed_still_asks_for_the_quote(store_path):
    """Only the STORED field changes. The quote of a pair typed ``EURUSD``
    is asked with that text and the caller's hints, as before."""
    rpc = RecordingRpc(catalogue=_WORLD)
    sdk = make_sdk(store_path, rpc)
    asked = []
    real = sdk.snapshot

    def snapshot(symbol, *args, **kwargs):
        asked.append((symbol, kwargs.get('exchange'), kwargs.get('currency')))
        return real(symbol, *args, **kwargs)

    sdk.snapshot = snapshot

    proposal_id, _, _ = sdk.propose('EURUSD', 'BUY', quantity=20_000.0, sec_type='CASH', currency='USD')

    assert _row(sdk, proposal_id).symbol == 'EUR'
    assert asked == [('EURUSD', '', 'USD')]


def test_without_the_trader_nothing_is_resolved_and_the_row_holds_what_was_typed(store_path):
    """Not connected: as before (``unresolved_at_propose``)."""
    sdk = make_sdk(store_path, RecordingRpc(catalogue=_WORLD))
    sdk._client = None

    proposal_id, _, _ = sdk.propose('eurusd', 'BUY', quantity=20_000.0, sec_type='CASH')

    row = _row(sdk, proposal_id)
    assert row.symbol == 'eurusd'
    assert row.metadata == {'unresolved_at_propose': True}


def test_a_proposal_whose_conid_the_caller_pins_is_stored_as_it_always_was(store_path):
    """An executor's close, argument for argument: the row is the one that
    was always stored, field by field, and the caller's dict is untouched.
    (The check of a caller's pin is not in this tree.)"""
    rpc = RecordingRpc(catalogue=_WORLD)
    sdk = make_sdk(store_path, rpc)
    call = executor_proposal(BHP, 'SELL', quantity=40.0, reason='time exit')
    given = copy.deepcopy(call['metadata'])

    proposal_id, _, _ = sdk.propose(**call)

    assert call['metadata'] == given
    row = _row(sdk, proposal_id)
    assert (row.symbol, row.action, row.quantity, row.amount) == ('BHP', 'SELL', 40.0, None)
    assert (row.sec_type, row.exchange, row.currency, row.group) == ('STK', 'ASX', 'AUD', '')
    assert (row.source, row.confidence) == ('strategy:orb_bhp', 0.8)
    assert row.reasoning == 'auto-executed close for orb_bhp: time exit'
    assert {key: value for key, value in row.metadata.items() if key != 'snapshot'} == given


# --------------------------------------------------------------------------
# Rule 5: the review block
# --------------------------------------------------------------------------

def _other_listing_of(con_id: int, symbol: str) -> tuple:
    """The world's catalogue with ``con_id`` given to an instrument called ``symbol``."""
    return tuple(one for one in _WORLD if one.con_id != con_id) + (Instrument(symbol, con_id),)


@pytest.mark.parametrize('pinned_by', ['propose', 'the caller'])
@pytest.mark.parametrize('catalogue, changed, expected', [
    ('names it', False, 'names AMD'),
    ('another', False, f'DIFFERS: conId {AMD.con_id} is ZZZQ STK USD'),
    ('absent', False, f'not checked: conId {AMD.con_id} is in no local universe'),
    ('names it', True, f'DIFFERS: conId {NVDA.con_id} is NVDA STK USD'),
    ('another', True, f'DIFFERS: conId {NVDA.con_id} is NVDA STK USD'),
    ('absent', True, f'DIFFERS: conId {NVDA.con_id} is NVDA STK USD'),
])
def test_the_review_block_shows_the_conid_and_what_the_catalogue_says_it_is(
        store_path, pinned_by, catalogue, changed, expected):
    """(catalogue: names it / another / absent) x (pin changed by
    ``update_metadata`` after propose). The check is computed when the block
    is built: it never says "names" for a conId the catalogue does not
    resolve to the stored symbol, whatever the metadata claims."""
    rpc = RecordingRpc(catalogue=_WORLD)
    sdk = make_sdk(store_path, rpc)
    metadata = {'con_id': AMD.con_id} if pinned_by == 'the caller' else None
    proposal_id, _, _ = sdk.propose('AMD', 'BUY', quantity=3.0, metadata=metadata, **AMD.hints)
    shown = AMD.con_id
    if changed:
        sdk._proposal_store().update_metadata(proposal_id, {'con_id': NVDA.con_id})
        shown = NVDA.con_id
    # A flag in the metadata is proposer-supplied text and decides nothing.
    sdk._proposal_store().update_metadata(proposal_id, {'con_id_check': 'names AMD', 'pin_verified': True})
    if catalogue == 'another':
        rpc.catalogue = _other_listing_of(AMD.con_id, 'ZZZQ')
    elif catalogue == 'absent':
        rpc.catalogue = tuple(one for one in _WORLD if one.con_id != AMD.con_id)

    detail = sdk.proposal_detail(proposal_id)

    assert detail['trusted']['con_id'] == shown and detail['trusted']['con_id_check'] == expected
    assert (detail['con_id'], detail['con_id_check']) == (shown, expected), 'the flat block carries both too'
    if expected.startswith('names'):
        assert (catalogue, changed) == ('names it', False)


def test_a_pair_stored_under_ibs_symbol_is_named_by_its_conid(store_path):
    rpc = RecordingRpc(catalogue=_WORLD)
    sdk = make_sdk(store_path, rpc)
    proposal_id, _, _ = sdk.propose('EURUSD', 'BUY', quantity=20_000.0, sec_type='CASH')

    trusted = sdk.proposal_detail(proposal_id)['trusted']

    assert (trusted['symbol'], trusted['con_id'], trusted['con_id_check']) == ('EUR', EUR.con_id, 'names EUR')


@pytest.mark.parametrize('pin', ['4391', 4391.0, True, -4391])
def test_a_pin_that_is_not_a_conid_is_shown_as_one(store_path, pin):
    """Stored as before - and the review block says what it is: approval
    looks a pin that is not an integer up as a TICKER."""
    rpc = RecordingRpc(catalogue=_WORLD)
    sdk = make_sdk(store_path, rpc)
    proposal_id, _, _ = sdk.propose('AMD', 'BUY', quantity=3.0, metadata={'con_id': pin})

    detail = sdk.proposal_detail(proposal_id)

    assert detail['trusted']['con_id'] == pin and type(detail['trusted']['con_id']) is type(pin)
    assert detail['trusted']['con_id_check'] == detail['con_id_check'] == 'not an integer'


def test_the_conid_shown_is_the_key_approval_reads(store_path):
    """Approval reads ``con_id`` before ``conId``; so does the block."""
    rpc = RecordingRpc(catalogue=_WORLD)
    sdk = make_sdk(store_path, rpc)
    proposal_id, _, _ = sdk.propose('AMD', 'BUY', quantity=3.0, metadata={'conId': AMD.con_id})
    assert sdk.proposal_detail(proposal_id)['trusted']['con_id'] == AMD.con_id

    sdk._proposal_store().update_metadata(proposal_id, {'con_id': NVDA.con_id})

    trusted = sdk.proposal_detail(proposal_id)['trusted']
    assert trusted['con_id'] == NVDA.con_id
    assert trusted['con_id_check'] == f'DIFFERS: conId {NVDA.con_id} is NVDA STK USD'


def test_a_proposal_with_no_pin_shows_none_and_a_store_read_offline_says_not_checked(store_path):
    rpc = RecordingRpc(catalogue=_WORLD)
    sdk = make_sdk(store_path, rpc)
    pinned, _, _ = sdk.propose('AMD', 'BUY', quantity=3.0, **AMD.hints)
    sdk._client = None
    unpinned, _, _ = sdk.propose('AMD', 'BUY', quantity=3.0)

    bare = sdk.proposal_detail(unpinned)
    assert (bare['trusted']['con_id'], bare['trusted']['con_id_check']) == (None, None)
    assert (bare['con_id'], bare['con_id_check']) == (None, None)
    offline = sdk.proposal_detail(pinned)
    assert offline['trusted']['con_id'] == AMD.con_id
    assert offline['trusted']['con_id_check'].startswith(
        f'not checked: the local catalogue could not be asked what conId {AMD.con_id} is')


def test_the_command_prints_both_under_trusted(store_path, capsys, monkeypatch):
    """`mmr proposals show N` prints the items of the block: nothing to wire."""
    rpc = RecordingRpc(catalogue=_WORLD)
    sdk = make_sdk(store_path, rpc)
    proposal_id, _, _ = sdk.propose('AMD', 'BUY', quantity=3.0, **AMD.hints)
    monkeypatch.setattr(mmr_cli, '_json_mode', False)

    mmr_cli._handle_proposals(sdk, argparse.Namespace(proposals_action='show', proposal_id=proposal_id))

    before_untrusted = ' '.join(capsys.readouterr().out.split()).split('UNTRUSTED')[0]
    assert 'con_id' in before_untrusted and str(AMD.con_id) in before_untrusted
    assert 'con_id_check' in before_untrusted and 'names AMD' in before_untrusted
