"""A probability that is not a finite number is named when an entry is sized from it
(unit C43; the report-only part of decision 176, BUG-322).

The executor clamps a signal's probability with ``max(0.0, min(1.0, p))`` before the position
sizer sees it. That gives 1.0 for a NaN and for +infinity (0.0 for -infinity), so an entry
that states neither a quantity nor a fixed amount is sized at FULL confidence from a number
nobody could read - 100 shares here, where no confidence buys 30. Only a strategy run
in-process can hand such a number over: it cannot cross from a strategy's own process
(``tests/test_worker_signal_boundary.py``).

What size such an entry SHOULD get is the owner's question and is not answered here: every
order below is the order the tree placed before. New is one ERROR that names the number and
the confidence the entry is sized as, once per strategy, instrument and value, said only
when the probability is what sizes the entry.

Run through the real stack of ``native_protection_owner``: MMR's propose and approve with the
real position sizer, the RPC handlers, the Trader over a fake broker transport, the real
executor and its journals.
"""
import logging

import pytest

from test_auto_executor import (  # noqa: F401  (fixtures: the real SDK, proposal store, RPC handlers and Trader)
    TS, native_protection_owner, native_submit_owner)
from test_exit_rule_record_exits_at_the_broker import _at
from trader.strategy.auto_executor import Directive

NAN, INFINITY = float('nan'), float('inf')


def placed(ctx):
    return [(trade.order.action, trade.order.orderType, float(trade.order.totalQuantity))
            for trade in ctx.server.placed]


def said(caplog):
    """Every line at WARNING or above that speaks of a probability."""
    return [(record.levelname, record.getMessage()) for record in caplog.records
            if record.name == 'auto_executor' and record.levelno >= logging.WARNING
            and 'probability' in record.getMessage()]


def the_line(ctx, shown, confidence):
    return ('ERROR', f'auto-executor: {ctx.owner} conId {ctx.contract.conId}: probability={shown} is not a finite '
                     f'number: the entry states no quantity and no fixed amount and is sized as confidence '
                     f'{confidence} (once for this value)')


def _auto_sized_entry(ctx, monkeypatch, probability, **stated):
    _at(ctx, monkeypatch, TS)
    ctx.manager._process_signal(ctx.work(**{'quantity': 0, 'probability': probability, **stated}))
    return placed(ctx)


# What the real sizer gives full confidence and no confidence in this fixture (base size 1,000
# at 10 a share, no confidence floor): 100 shares, and an amount that buys no whole share - the
# entry is refused by the proposal and nothing is sent.
FULL, NONE = [('BUY', 'MKT', 100.0)], []


@pytest.mark.parametrize('probability, order', [(1.0, FULL), (0.0, NONE), (0.5, [('BUY', 'MKT', 50.0)])],
                         ids=['full confidence', 'no confidence', 'half'])
def test_the_control_a_probability_that_is_a_number_sizes_the_entry_and_nothing_is_said(
        native_protection_owner, monkeypatch, caplog, probability, order):
    ctx = native_protection_owner
    with caplog.at_level(logging.WARNING, logger='auto_executor'):
        assert _auto_sized_entry(ctx, monkeypatch, probability) == order
    assert said(caplog) == []


@pytest.mark.parametrize('probability, shown, confidence, order', [
    (NAN, 'nan', '1.0', FULL), (INFINITY, 'inf', '1.0', FULL),
], ids=['not a number', 'infinity'])
def test_an_entry_sized_from_a_probability_that_is_not_finite_is_placed_as_before_and_one_error_names_it(
        native_protection_owner, monkeypatch, caplog, probability, shown, confidence, order):
    ctx = native_protection_owner
    with caplog.at_level(logging.WARNING, logger='auto_executor'):
        # as found: the order of the confidence the clamp gives
        assert _auto_sized_entry(ctx, monkeypatch, probability) == order
        opening, = ctx.manager.intents.all(strategy=ctx.owner, conid=ctx.contract.conId, kind='OPEN')
        assert opening['payload']['probability'] == float(confidence)
        # new: it is said, and said once for this strategy, instrument and value
        assert said(caplog) == [the_line(ctx, shown, confidence)]
        ctx.manager._say_unreadable_probability(ctx.work(quantity=0, probability=probability),
                                                Directive('open', 'signal', None))
        assert said(caplog) == [the_line(ctx, shown, confidence)]
        ctx.manager._say_unreadable_probability(ctx.work(quantity=0, probability=probability, strategy_name='other'),
                                                Directive('open', 'signal', None))
    assert len(said(caplog)) == 2 and 'auto-executor: other conId' in said(caplog)[1][1]


def test_minus_infinity_is_sized_as_no_confidence_as_before_and_is_named_too(
        native_protection_owner, monkeypatch, caplog):
    ctx = native_protection_owner
    with caplog.at_level(logging.WARNING, logger='auto_executor'):
        assert _auto_sized_entry(ctx, monkeypatch, -INFINITY) == NONE          # as the control for 0.0
    assert said(caplog) == [the_line(ctx, '-inf', '0.0')]


@pytest.mark.parametrize('stated, order', [
    (dict(quantity=4), [('BUY', 'MKT', 4.0)]),
    (dict(trade_amount=200.0), [('BUY', 'MKT', 20.0)]),
], ids=['a stated quantity', 'a fixed amount'])
def test_nothing_is_said_when_the_probability_is_not_what_sizes_the_entry(
        native_protection_owner, monkeypatch, caplog, stated, order):
    ctx = native_protection_owner
    with caplog.at_level(logging.WARNING, logger='auto_executor'):
        assert _auto_sized_entry(ctx, monkeypatch, NAN, **stated) == order
    assert said(caplog) == []


def test_a_report_that_fails_does_not_cost_the_entry(native_protection_owner, monkeypatch):
    ctx = native_protection_owner

    def raises(*_args, **_kwargs):
        raise RuntimeError('the line could not be said')
    monkeypatch.setattr(ctx.manager, '_warn_once', raises)
    assert _auto_sized_entry(ctx, monkeypatch, NAN) == FULL


@pytest.mark.parametrize('probability', ['high', None, True, [0.5]], ids=['text', 'none', 'True', 'a list'])
def test_a_probability_that_is_no_number_at_all_is_not_this_lines_and_does_not_raise_here(
        native_protection_owner, caplog, probability):
    """The clamp itself fails on text and on a list, as it always did; this line is not theirs."""
    ctx = native_protection_owner
    with caplog.at_level(logging.WARNING, logger='auto_executor'):
        ctx.manager._say_unreadable_probability(ctx.work(quantity=0, probability=probability),
                                                Directive('open', 'signal', None))
    assert said(caplog) == []
