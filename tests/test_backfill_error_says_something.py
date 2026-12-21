"""A history backfill that fails says why, also when the error carries no text.

Seen on the paper stack on 2026-12-21, a minute after the API socket was
dropped: ``history backfill did not finish ... : ConnectionError:`` and then
nothing. The fallback was written ``ex or 'IB not connected'`` - and an
exception is true whatever it holds, so the fallback was never used.
"""
import pytest

from trader.strategy import strategy_runtime
from trader.strategy.strategy_runtime import _error_words


@pytest.mark.parametrize('error', [ConnectionError(), ConnectionError(''), ConnectionError('   '), TimeoutError()])
def test_an_error_with_no_text_is_named_and_given_words(error):
    assert _error_words(error, 'IB not connected') == f'{type(error).__name__}: IB not connected'
    assert _error_words(error) == f'{type(error).__name__}: the error carried no message'


def test_an_error_with_text_keeps_its_text():
    assert _error_words(ConnectionError('socket closed'), 'IB not connected') == 'ConnectionError: socket closed'
    assert _error_words(ValueError('  bad bar size ')) == 'ValueError: bad bar size'


def test_no_backfill_reason_is_built_with_the_fallback_that_never_applied():
    import inspect
    source = inspect.getsource(strategy_runtime)
    assert ".format(ex or 'IB not connected')" not in source
    assert "format(type(ex).__name__, ex or 'IB not connected')" not in source
    assert source.count("_error_words(ex, 'IB not connected')") >= 3
