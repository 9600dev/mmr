"""`mmr --json close-all-positions --yes` after a cancel-all that RAISED: the ONE document
is the document of BUG-358, as it is after a cancel-all that answered.

Two units met in ``_handle_close_all``: C71 (BUG-358: one --json document - what the
cancel-all answered, every position with its outcome, the positions not confirmed closed)
and D77 (decision 5b: a cancel-all that raises ends nothing; the closes go out, the orders
left working are named, the exit status is 1). Merged by hand, the document of C71 was
printed only where the cancel-all ANSWERED; where it raised, standard output carried
``{success, message}`` and nothing else - no ``positions``, no ``not_confirmed``, no order
id of any close, at the one moment a script most needs to know which close went out.

Held here: on that path the document has C71's fields AND D77's - ``success`` false and the
exit status 1 whatever the closes answered, the message that names the step that raised and
the orders left working. ``cancel_all.success`` is null (the call raised: neither a success
nor a refusal) and ``cancel_all.error`` says what was raised. What is SENT is asserted not
to differ: the same closes, one cancel-all, one read of the orders.
"""
from __future__ import annotations

import json
from collections import Counter

import trader.mmr_cli as cli
from agent_surface_harness import (AccountRpc, Holding, Resting, SentOrder,  # noqa: F401 (fixtures)
                                   no_role_from_the_shell, nothing_leaves_the_process, run_mmr, sdk_over)

F = Holding('F', 9599491, 100.0, primary='NYSE', price=11.37, daily_pnl=5.0)
T = Holding('T', 37018770, -34.0, primary='NYSE', price=28.4, daily_pnl=-5.0)
CLOSES = Counter([SentOrder(9599491, 'F', 'SELL', 100.0, True, None),
                  SentOrder(37018770, 'T', 'BUY', 34.0, True, None)])
GOOGL_BID = Resting(1088, 208813719, 'GOOGL', 'BUY', 'LMT', 10.0, own_exit=False)   # a resting OPENING order
TIMED_OUT = 'RPC cancel_all timed out after 30s; outcome UNKNOWN'


def _raises(error):
    def unanswered(*args, **kwargs):
        raise error
    return unanswered


def _documents(result) -> list:
    return [json.loads(line) for line in result.stdout.splitlines() if line.startswith('{')]


def test_the_document_after_a_cancel_all_that_raised_lists_every_position_with_its_outcome():
    rpc = AccountRpc((F, T), working=(GOOGL_BID,), cancel_all=_raises(TimeoutError(TIMED_OUT)), refuses={T.con_id})
    result = run_mmr(['--json', 'close-all-positions', '--yes'], sdk_over(rpc))

    # What was sent is what it was: each close once, the cancel-all once, one read of the orders.
    assert Counter(rpc.orders) == CLOSES
    assert rpc.names.count('cancel_all') == 1 and rpc.names.count('get_trades') == 1
    assert result.returncode == 1

    documents = _documents(result)
    assert len(documents) == 1                                      # ONE document (BUG-358)
    document = documents[0]
    # D77: not a success whatever the closes answered, and the message says why.
    assert document['success'] is False
    assert 'The cancel-all step raised (TimeoutError)' in document['message']
    assert '1 order(s) left working: order 1088: GOOGL BUY LMT 10 - Submitted, owner manual' in document['message']
    # C71: the cancel-all, every position with its outcome, the positions not confirmed.
    assert document['cancel_all'] == {'success': None, 'error': f'TimeoutError: {TIMED_OUT}'}
    by_symbol = {row['symbol']: row for row in document['positions']}
    assert set(by_symbol) == {'F', 'T'}
    assert by_symbol['F']['outcome'] == 'submitted' and by_symbol['F']['confirmed'] is True
    assert 'order_id' in by_symbol['F']                              # a direct order: its id, as the fake gives it
    assert by_symbol['T']['confirmed'] is False and by_symbol['T']['outcome'] in ('refused', 'failed')
    assert document['not_confirmed'] == ['T']


def test_with_every_close_submitted_the_document_is_still_no_success_and_lists_both():
    rpc = AccountRpc((F, T), cancel_all=_raises(ConnectionError('trader_service closed the connection')))
    result = run_mmr(['--json', 'close-all-positions', '--yes'], sdk_over(rpc))

    assert Counter(rpc.orders) == CLOSES and result.returncode == 1
    (document,) = _documents(result)
    assert document['success'] is False and document['not_confirmed'] == []
    assert [row['outcome'] for row in document['positions']] == ['submitted', 'submitted']
    assert document['cancel_all']['success'] is None
    assert document['cancel_all']['error'].startswith('ConnectionError: ')


def test_in_text_mode_nothing_is_printed_on_that_path_that_was_not():
    """The closing line of a person's run is D77's, as it was: no document."""
    rpc = AccountRpc((F, T), cancel_all=_raises(TimeoutError(TIMED_OUT)))
    result = run_mmr(['close-all-positions', '--yes'], sdk_over(rpc))
    assert Counter(rpc.orders) == CLOSES and result.returncode == 1
    assert _documents(result) == []
    assert 'The cancel-all step raised (TimeoutError) and was not asked for again' in result.flat


# ---------------------------------------------------------------- what the report may never cost
#
# Found by changing the inputs, not by reading. The first version of this change built
# `cancel_all.error` in the handler of the cancel-all that raised - BEFORE the closes, in text
# mode as well - with nothing around it, and printed the document through
# `_close_all_document`, whose answer to records it cannot write is a sentence of its own.

def _no_words_for_an_error(monkeypatch) -> None:
    """Putting the error the cancel-all raised into words RAISES. (The input that does it for
    real is an error whose class name cannot be formatted - a metaclass. Such a class is not
    defined here: the harness lists every exception class of the process by name.)"""
    in_words = cli._words_of

    def words_of(value):
        if isinstance(value, BaseException):
            raise TypeError('this error cannot be put into words')
        return in_words(value)

    monkeypatch.setattr(cli, '_words_of', words_of)


def test_a_report_of_the_cancel_all_that_cannot_be_built_ends_no_close(monkeypatch):
    """The closes go out, as they did before there was a document to build: with the report
    built unguarded, both positions were left open (no close sent) - in text mode too."""
    _no_words_for_an_error(monkeypatch)
    for argv in (['--json', 'close-all-positions', '--yes'], ['close-all-positions', '--yes']):
        rpc = AccountRpc((F, T), cancel_all=_raises(TimeoutError(TIMED_OUT)))
        result = run_mmr(argv, sdk_over(rpc))
        assert Counter(rpc.orders) == CLOSES, argv
        assert rpc.names.count('cancel_all') == 1 and result.returncode == 1, argv
        if argv[0] == '--json':
            (document,) = _documents(result)
            assert document['cancel_all'] == {'success': None, 'error': None}
            assert [row['outcome'] for row in document['positions']] == ['submitted', 'submitted']
            assert 'The cancel-all step raised (TimeoutError)' in document['message']


def test_records_that_cannot_be_written_leave_the_document_this_path_printed_before():
    """Never less than before: `success` false and the message that names the step that
    raised and the orders left working - not `_close_all_document`'s "the report could not be
    written", which names neither."""
    rpc = AccountRpc((F, T), working=(GOOGL_BID,), cancel_all=_raises(TimeoutError(TIMED_OUT)))
    sdk = sdk_over(rpc)
    answered = sdk.close_position

    def with_a_report_json_cannot_write(symbol, **kwargs):
        reply = answered(symbol, **kwargs)
        reply.strategy_closes = [{('orb_x', 1): 'a key that is no text', 'status': 'SUBMITTED', 'strategy': 'orb_x'}]
        return reply

    sdk.close_position = with_a_report_json_cannot_write
    result = run_mmr(['--json', 'close-all-positions', '--yes'], sdk)

    assert Counter(rpc.orders) == CLOSES and result.returncode == 1
    (document,) = _documents(result)
    assert set(document) == {'success', 'message'} and document['success'] is False
    assert 'The cancel-all step raised (TimeoutError) and was not asked for again' in document['message']
    assert '1 order(s) left working: order 1088: GOOGL BUY LMT 10 - Submitted, owner manual' in document['message']
