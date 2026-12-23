"""Resolver-cache must honour exchange/sec_type/universe filters on a HIT.

Regression for the precedence bug where a cache hit skipped the exchange check
when a universe was given and skipped sec_type entirely.
"""
import pytest
from ib_async import Contract, ContractDetails

from trader.data.data_access import SecurityDefinition
from trader.data.universe import Universe, UniverseAccessor


def _accessor_with_cached_asx_stk():
    # Prime through the public resolver; the cache's private representation is
    # allowed to change while all existing request/filter assertions remain.
    from pathlib import Path
    from tempfile import TemporaryDirectory
    from ib_async import Contract, ContractDetails
    from trader.data.data_access import SecurityDefinition
    from trader.data.universe import Universe

    temporary = TemporaryDirectory(prefix='mmr-resolver-test-')
    acc = UniverseAccessor(str(Path(temporary.name)/'catalogue.duckdb'), 'mine')
    acc._test_temporary = temporary
    sd = SecurityDefinition.from_contract_details(ContractDetails(contract=Contract(
        conId=1, exchange='ASX', primaryExchange='ASX', secType='STK',
        symbol='BHP', currency='AUD')))
    u = Universe('mine', [sd])
    # Stable object identity preserves these original unit assertions; the
    # integration cases in test_sdk exercise actual persisted catalogue reads.
    acc.get_all = lambda: [u]
    acc.get = lambda name: u if name == 'mine' else Universe(name, [])
    acc.resolve_universe(1)
    return acc, u, sd


class TestResolverCacheHit:
    def test_matching_exchange_hits(self):
        acc, u, sd = _accessor_with_cached_asx_stk()
        assert acc.resolve_universe(1, exchange='ASX') == [(u, sd)]

    def test_wrong_exchange_does_not_hit(self):
        acc, u, sd = _accessor_with_cached_asx_stk()
        assert acc.resolve_universe(1, exchange='NYSE') == []

    def test_wrong_sectype_does_not_hit(self):
        acc, u, sd = _accessor_with_cached_asx_stk()
        assert acc.resolve_universe(1, sec_type='OPT') == []

    def test_matching_sectype_hits(self):
        acc, u, sd = _accessor_with_cached_asx_stk()
        assert acc.resolve_universe(1, sec_type='STK') == [(u, sd)]

    def test_universe_filter_respected(self):
        acc, u, sd = _accessor_with_cached_asx_stk()
        assert acc.resolve_universe(1, universe='mine') == [(u, sd)]
        assert acc.resolve_universe(1, universe='other') == []


def test_invalidate_clears_cache():
    acc, u, sd = _accessor_with_cached_asx_stk()
    acc.invalidate_resolver_cache()
    assert acc._resolver_cache == {}


def test_csv_option_strike_is_numeric_and_missing_strike_keeps_the_default(tmp_path):
    import pytest

    acc = UniverseAccessor(str(tmp_path / 'contracts.duckdb'), 'mine')
    assert acc.update_from_csv_str('imported', 'symbol,secType,strike\nF,OPT,12.5\nF,STK,\n') == 2
    assert [r.strike for r in acc.get('imported').security_definitions] == [12.5, 0.0]
    with pytest.raises(ValueError, match='strike'):
        acc.update_from_csv_str('imported', 'symbol,secType,strike\nF,OPT,nan\n')
    assert len(acc.get('imported').security_definitions) == 2


# ── somebody else's question (2026-12-23) ────────────────────────────────────

def _definition(symbol, conid):
    return SecurityDefinition.from_contract_details(ContractDetails(contract=Contract(
        conId=conid, exchange='SMART', primaryExchange='NYSE', secType='STK', symbol=symbol, currency='USD')))


def _held(library, name):
    """``library.<name>`` waits, as for a file that another process has: ``(it has begun, let it go)``."""
    import threading
    begun, go, real = threading.Event(), threading.Event(), getattr(library, name)

    def waits(*args, **kwargs):
        begun.set()
        assert go.wait(10)
        return real(*args, **kwargs)
    setattr(library, name, waits)
    return begun, go


@pytest.mark.parametrize('of', ['another lookup', 'a write'])
def test_what_is_remembered_is_found_while_the_catalogue_waits_for_its_file(tmp_path, of):
    """An exit's instrument was remembered, and took 2.17 s instead of 0.4 ms: the lookup of an unknown conId
    held the lock for as long as a bulk writer had the file."""
    import threading
    import time
    acc = UniverseAccessor(str(tmp_path / 'catalogue.duckdb'), 'Universes')
    held = Universe('held', [_definition('KEEP', 1)])
    acc.update(held)
    assert [each.conId for each in acc.resolve_symbol(1)] == [1]
    begun, go = _held(acc.library, 'write' if of == 'a write' else 'read')
    if hasattr(type(acc.library), 'public_items'):
        _begun, _go = _held(acc.library, 'public_items') if of != 'a write' else (begun, go)
        begun, go = (_begun, _go)
    other = threading.Thread(target=lambda: acc.update(Universe('new', [_definition('NEW', 2)])) if of == 'a write' else acc.resolve_symbol(99))
    other.start()
    assert begun.wait(5)
    began = time.monotonic()
    assert [each.conId for each in acc.resolve_symbol(1)] == [1] and time.monotonic() - began < 1.0 and other.is_alive()
    go.set()
    other.join(10)


def test_what_was_read_before_a_change_is_not_remembered_after_it(tmp_path):
    """The read is outside the lock: one that began against the old catalogue must not outlive the change."""
    import threading
    acc = UniverseAccessor(str(tmp_path / 'catalogue.duckdb'), 'Universes')
    acc.update(Universe('held', [_definition('F', 1)]))
    name = 'public_items' if hasattr(type(acc.library), 'public_items') else 'read'
    real, begun, go = getattr(acc.library, name), threading.Event(), threading.Event()

    def reads_and_waits(*args, **kwargs):
        rows = real(*args, **kwargs)
        rows = list(rows) if not isinstance(rows, (list, dict, tuple)) else rows
        begun.set()
        assert go.wait(10)
        return rows
    setattr(acc.library, name, reads_and_waits)
    reader = threading.Thread(target=lambda: acc.resolve_symbol('F'))
    reader.start()
    assert begun.wait(5)
    setattr(acc.library, name, real)
    acc.update(Universe('held', [_definition('F', 2)]))
    go.set()
    reader.join(10)
    assert [each.conId for each in acc.resolve_symbol('F')] == [2]
