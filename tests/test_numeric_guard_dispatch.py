"""A number typed at the CLI is never silently a ticker when it is a known conId (G119).

`mmr resolve 4391` once answered with Logizard on the Tokyo exchange while 4391
is AMD's conId. The SDK has a guard for that, and ``dispatch()`` switches it on
- by an assignment that the only existing test looked for in the SOURCE TEXT of
``dispatch``. An assignment that is present and has no effect (unreachable, or
undone on the next line) passed, and every test that called dispatch handed it
a Mock, so the flag was never observed.

Here every case goes through the real parser, the real ``dispatch()`` and a
real MMR over the real service methods and a temp catalogue holding conId 4391:
the wiring is shown by what the command does, not by what the source says.

``xfail(strict)`` asserts the CORRECT behaviour and names BUG-91; the `0700`
case is a named pin of today's behaviour (owner decision 23). HOW dispatch
switches the guard on - a flag left set on the SDK object - is today's
mechanism: one test pins it by name, and no other test depends on the flag
outliving the command.
"""
from __future__ import annotations

from types import SimpleNamespace

import pytest
from hypothesis import given, settings, strategies as st

from catalogue_harness import (
    AAPL_PUT, AMD, ES_DEC, EURGBP, LIBRARY, TOKYO_4391, Service, catalogue_config, definition, json_cli,
    listings, run_cli, sdk_for, stored, stored_ids,
)
from trader.data.proposal_store import ProposalStore
from trader.data.universe import Universe, UniverseAccessor

SOFTBANK = dict(con_id=14084237, symbol='9984', exchange='TSEJ', primary='TSEJ', currency='JPY',
                valid='TSEJ,SMART')
TENCENT = dict(con_id=1101616, symbol='0700', exchange='SEHK', primary='SEHK', currency='HKD', valid='SEHK')
XYZ_700 = dict(con_id=700, symbol='XYZ', exchange='SMART', primary='NYSE', currency='USD', valid='SMART,NYSE')

STORED = [AMD, AAPL_PUT, ES_DEC, EURGBP]                           # a stock, an option, a future, a pair
STORED_CONIDS = {row['con_id'] for row in STORED} | {TOKYO_4391['con_id']}


@pytest.fixture
def stack(tmp_path, monkeypatch):
    """conId 4391 (AMD) in `us`; the Tokyo listing whose TICKER is 4391 in `jp`; an option, a
    future and a currency pair in `other`. IB lists all of them, and SoftBank (ticker 9984)."""
    db = str(tmp_path / 'catalogue.duckdb')
    config = catalogue_config(monkeypatch, db)
    accessor = UniverseAccessor(db, LIBRARY)
    accessor.update(Universe('us', [definition(**AMD)]))
    accessor.update(Universe('jp', [definition(**TOKYO_4391)]))
    accessor.update(Universe('other', [definition(**row) for row in (AAPL_PUT, ES_DEC, EURGBP)]))
    service = Service(accessor, ib=listings(AMD, TOKYO_4391, SOFTBANK, AAPL_PUT, ES_DEC, EURGBP))
    sdk = sdk_for(service)
    # where `propose` would store a proposal: the same temp database, never the operator's
    sdk._container = SimpleNamespace(config=lambda: config)
    return SimpleNamespace(db=db, accessor=accessor, service=service, sdk=sdk)


# ---------------------------------------------------------------------------
# The guard is on for a command because dispatch ran it, shown by behaviour
# ---------------------------------------------------------------------------

def test_a_dispatched_command_refuses_the_number_the_sdk_alone_reads_as_a_ticker(stack, capsys):
    """A programmatic caller states the reading by the type it passes: text is a ticker, and
    the SDK resolves `4391` to the Tokyo listing. The same SDK and the same text through a
    command the CLI dispatches: refused. The wiring is shown by what the command answers."""
    assert stack.sdk.resolve('4391') == [definition(**TOKYO_4391)]
    document = json_cli(stack.sdk, capsys, 'resolve', '4391')
    assert document['success'] is False
    assert "'4391' is ambiguous: it is the conId of AMD" in document['message']


def test_today_the_guard_stays_on_for_an_sdk_the_cli_has_dispatched_with(stack, capsys):
    """TODAY's mechanism, pinned by name: dispatch() switches the guard on by setting a flag on
    the SDK object and never clears it, so from the first dispatched command - one that
    resolves nothing will do - that SDK refuses the text when called directly as well. A
    dispatch that scoped the flag to the command would change nothing an operator can see (a
    CLI process resolves only through dispatched commands) and would fail this test: revise it
    then. No other test in this file depends on the flag outliving the command."""
    run_cli(stack.sdk, capsys, 'universe', 'list')
    with pytest.raises(ValueError, match="'4391' is ambiguous: it is the conId of AMD"):
        stack.sdk.resolve('4391')


def test_resolve_4391_is_refused_naming_both_readings_and_resolves_nothing(stack, capsys):
    document = json_cli(stack.sdk, capsys, 'resolve', '4391')
    assert document['success'] is False
    message = document['message']
    assert "'4391' is ambiguous" in message
    assert 'conId of AMD (NASDAQ)' in message and 'could also be a ticker' in message
    assert '--exchange' in message                                 # how to state the ticker reading
    assert '128221987' not in str(document)                        # the Tokyo listing is not shown
    assert stack.service.ib_requests == []


def test_resolve_4391_with_an_exchange_is_the_ticker(stack, capsys):
    document = json_cli(stack.sdk, capsys, 'resolve', '4391', '--exchange', 'TSEJ')
    assert [(row['conId'], row['symbol'], row['currency']) for row in document['data']] == [
        (128221987, '4391', 'JPY')]


def test_a_universe_states_the_ticker_reading_too(stack):
    """No CLI command passes a universe to resolve today, so the universe half of the hint is
    shown on the SDK with the guard switched on the way dispatch() switches it (the SDK's
    documented attribute)."""
    stack.sdk.numeric_symbol_guard = True
    assert stack.sdk.resolve('4391', universe='jp') == [definition(**TOKYO_4391)]
    assert stack.sdk.resolve('4391', exchange='TSEJ') == [definition(**TOKYO_4391)]
    with pytest.raises(ValueError, match='ambiguous'):
        stack.sdk.resolve('4391')
    with pytest.raises(ValueError, match='ambiguous'):
        stack.sdk.resolve('4391', currency='JPY')                  # a currency does not state it


@pytest.mark.parametrize('argv', [
    ('buy', '4391', '--market', '--quantity', '1'),
    ('sell', '4391', '--market', '--quantity', '1'),
    ('buy', '4391', '--limit', '171.5', '--amount', '5000'),
    ('snapshot', '4391', '--source', 'ib'),
    ('universe', 'add', 'jp_watch', '4391'),
    ('propose', '4391', 'BUY', '--market', '--quantity', '1'),     # the incident: it pinned the Tokyo listing
    ('propose', '4391', 'SELL', '--limit', '171.5', '--quantity', '10'),
    # --no-chart: were the number ever resolved, the handler would write a PNG under the
    # operator's data directory and open it; with the flag it can only print
    ('depth', '4391', '--no-chart'),
    ('depth', '4391', '--rows', '10', '--smart', '--no-chart'),
])
def test_every_command_that_takes_a_symbol_refuses_the_number(stack, capsys, argv):
    """No order, no quote, no order book, no proposal and no catalogue row for the Tokyo
    listing - or for AMD - comes out of a bare `4391`; the answer names AMD."""
    out = run_cli(stack.sdk, capsys, *argv)
    assert "'4391' is ambiguous: it is the conId of AMD" in out
    assert stack.service.orders == [] and stack.service.snapshots == []
    assert stored(stack.db, 'jp_watch') == []
    assert ProposalStore(stack.db).query() == []
    assert stack.service.ib_requests == []


NOT_STOCKS = [AAPL_PUT, ES_DEC, EURGBP]


@pytest.mark.parametrize('command', ['resolve', 'buy', 'universe add', 'propose'])
@pytest.mark.parametrize('row', NOT_STOCKS, ids=[row['sec_type'] for row in NOT_STOCKS])
def test_stating_the_security_type_does_not_make_a_stored_conid_a_ticker(stack, capsys, row, command):
    """`--sectype` says what KIND of instrument is meant, not which reading of a number: the
    conId of the stored option, future or currency pair, typed with its own security type, is
    still a number that names a stored instrument. Refused naming it; nothing is ordered,
    proposed, stored or asked of IB."""
    number, sec_type = str(row['con_id']), row['sec_type']
    argv = {'resolve': ('resolve', number, '--sectype', sec_type),
            'buy': ('buy', number, '--sectype', sec_type, '--market', '--quantity', '1'),
            'universe add': ('universe', 'add', 'typed', number, '--sectype', sec_type),
            'propose': ('propose', number, 'BUY', '--sectype', sec_type, '--market', '--quantity', '1')}[command]
    out = run_cli(stack.sdk, capsys, *argv)
    assert f"'{number}' is ambiguous: it is the conId of {row['symbol']} " in out
    assert stack.service.orders == [] and stored(stack.db, 'typed') == []
    assert ProposalStore(stack.db).query() == []
    assert stack.service.ib_requests == []


def test_the_exchange_makes_the_order_one_for_the_ticker(stack, capsys):
    run_cli(stack.sdk, capsys, 'buy', '4391', '--market', '--quantity', '100', '--exchange', 'TSEJ')
    assert stack.service.sent_conids() == [128221987]
    run_cli(stack.sdk, capsys, 'universe', 'add', 'jp_watch', '4391', '--exchange', 'TSEJ', '--currency', 'JPY')
    assert stored_ids(stack.db, 'jp_watch') == [(128221987, 'TSEJ', 'JPY')]


@pytest.mark.parametrize('row', STORED, ids=[row.get('sec_type', 'STK') for row in STORED])
def test_the_conid_of_any_stored_instrument_is_refused_whatever_its_type(stack, capsys, row):
    """The number of a stored stock, option, future or currency pair, typed as text: refused,
    naming that instrument."""
    document = json_cli(stack.sdk, capsys, 'resolve', str(row['con_id']))
    assert document['success'] is False
    assert f"it is the conId of {row['symbol']} " in document['message']
    assert stack.service.ib_requests == []


def test_a_number_that_is_no_known_conid_is_a_ticker(stack, capsys):
    """9984 is SoftBank's Tokyo ticker and nobody's conId here: resolved by discovery."""
    document = json_cli(stack.sdk, capsys, 'resolve', '9984')
    assert [(row['conId'], row['symbol']) for row in document['data']] == [(14084237, '9984')]
    assert stack.service.asked_of_ib() == [('9984', 'STK', '', '')]


def test_a_symbol_that_is_not_a_number_is_never_refused_by_the_guard(stack, capsys):
    document = json_cli(stack.sdk, capsys, 'resolve', 'AMD')
    assert [(row['conId'], row['symbol']) for row in document['data']] == [(4391, 'AMD')]


@pytest.mark.parametrize('text', [' 4391', '4391 ', ' 4391 ', '\t4391'])
def test_space_around_the_number_does_not_hide_it_from_the_guard(stack, capsys, text):
    """A pasted number can carry a space or a tab (quoted in a shell, passed through by a
    helper): it is still AMD's conId, still refused, and no listing is shown for it."""
    document = json_cli(stack.sdk, capsys, 'resolve', text)
    assert document['success'] is False
    assert "'4391' is ambiguous: it is the conId of AMD" in document['message']
    assert '128221987' not in str(document)
    assert stack.service.ib_requests == []


def test_for_all_digit_texts_given_to_the_cli_exactly_the_known_conids_are_refused(stack, capsys):
    """For ALL digits-only text (no leading zero; with or without a space around it) given to a
    command the CLI dispatches: it is refused if and only if that number is the conId of a
    stored instrument, whatever its security type; otherwise it is looked up as the ticker it
    spells and no stored instrument comes back for it by accident."""

    @settings(max_examples=60, deadline=None)
    @given(text=st.one_of(
        st.sampled_from(sorted(STORED_CONIDS)).map(str),
        st.integers(min_value=1, max_value=10 ** 10).map(str),
        st.sampled_from(sorted(STORED_CONIDS)).flatmap(
            lambda con_id: st.sampled_from([f' {con_id}', f'{con_id} ', f'{con_id + 1}', f'{con_id - 1}'])),
    ))
    def check(text):
        known = int(text) in STORED_CONIDS
        document = json_cli(stack.sdk, capsys, 'resolve', text)
        refused = 'is ambiguous: it is the conId of' in str(document.get('message', ''))
        if known:
            assert refused and document['success'] is False and not document.get('data'), (
                f'{text!r} is a stored conId and was resolved as a ticker: {document}')
        else:
            assert not refused, f'{text!r} is no stored conId and was refused: {document}'
            assert all(row['symbol'] == text for row in document.get('data', []))

    check()


# ---------------------------------------------------------------------------
# What the guard cannot see
# ---------------------------------------------------------------------------

def test_today_a_zero_padded_ticker_trips_the_guard_on_the_conid_without_the_zero(tmp_path, monkeypatch, capsys):
    """TODAY, pinned by name: `mmr resolve 0700` (Tencent's Hong Kong ticker) is refused when
    some stored instrument has conId 700 - the text is compared as the number it spells.
    Whether `0700` should trip the guard is owner decision 23; `--exchange SEHK` states it."""
    db = str(tmp_path / 'catalogue.duckdb')
    catalogue_config(monkeypatch, db)
    accessor = UniverseAccessor(db, LIBRARY)
    accessor.update(Universe('portfolio', [definition(**XYZ_700)]))
    service = Service(accessor, ib=listings(TENCENT, XYZ_700))
    sdk = sdk_for(service)
    document = json_cli(sdk, capsys, 'resolve', '0700')
    assert document['success'] is False and "'0700' is ambiguous: it is the conId of XYZ" in document['message']
    document = json_cli(sdk, capsys, 'resolve', '0700', '--exchange', 'SEHK')
    assert [(row['conId'], row['symbol']) for row in document['data']] == [(1101616, '0700')]


@pytest.mark.xfail(strict=True, reason='decision needed: 23 - whether a zero-padded ticker (`0700`) is the number '
                                       'it spells; today it is refused when conId 700 is stored')
def test_a_zero_padded_ticker_is_not_refused_as_the_conid_without_the_zero(tmp_path, monkeypatch, capsys):
    """The other reading of the same question, as the assessment's probe states it: `0700` is a
    Hong Kong ticker, no conId is written with a leading zero, and it resolves by discovery."""
    db = str(tmp_path / 'catalogue.duckdb')
    catalogue_config(monkeypatch, db)
    accessor = UniverseAccessor(db, LIBRARY)
    accessor.update(Universe('portfolio', [definition(**XYZ_700)]))
    document = json_cli(sdk_for(Service(accessor, ib=listings(TENCENT, XYZ_700))), capsys, 'resolve', '0700')
    assert [(row['conId'], row['symbol']) for row in document.get('data', [])] == [(1101616, '0700')]


def test_a_number_whose_conid_is_not_in_the_catalogue_is_read_as_the_ticker(tmp_path, monkeypatch, capsys):
    """The guard knows only what the catalogue stores: with AMD not stored, `resolve 4391` is
    the Tokyo ticker (and that is what a digits-only symbol is documented to mean)."""
    db = str(tmp_path / 'catalogue.duckdb')
    catalogue_config(monkeypatch, db)
    service = Service(UniverseAccessor(db, LIBRARY), ib=listings(AMD, TOKYO_4391))
    document = json_cli(sdk_for(service), capsys, 'resolve', '4391')
    assert [(row['conId'], row['symbol']) for row in document['data']] == [(128221987, '4391')]


@pytest.mark.xfail(strict=True, reason='decision needed: 19 (what `universe import` may store; the rest of '
                                       'BUG-91) - a conId stored as text by `universe import` is invisible to the '
                                       'numeric guard, so `mmr resolve 4391` prints the Tokyo listing again')
def test_a_conid_the_catalogue_stores_in_any_form_trips_the_guard(tmp_path, monkeypatch, capsys):
    """AMD imported from a CSV (conId 4391, stored as text today): `mmr resolve 4391` is still
    a number that names a stored instrument and must not be resolved as a ticker."""
    db = str(tmp_path / 'catalogue.duckdb')
    catalogue_config(monkeypatch, db)
    csv = tmp_path / 'symbols.csv'
    csv.write_text('symbol,exchange,conId,secType,primaryExchange,currency\nAMD,SMART,4391,STK,NASDAQ,USD\n')
    service = Service(UniverseAccessor(db, LIBRARY), ib=listings(AMD, TOKYO_4391))
    sdk = sdk_for(service)
    run_cli(sdk, capsys, 'universe', 'import', 'imported', str(csv))
    document = json_cli(sdk, capsys, 'resolve', '4391')
    assert '128221987' not in str(document), 'the text 4391 was resolved as the Tokyo ticker'
    assert document.get('success') is False
