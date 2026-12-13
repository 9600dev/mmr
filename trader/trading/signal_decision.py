"""The autonomous execution decision - pure, so it can be verified.

``decide`` is the single gate between a strategy emitting a signal and real
money moving with no human in the loop. Every rail the auto-executor
advertises - the kill switch, ``auto_execute``, RUNNING, ``paper_only``, per-bar
dedup, the live double-arm, the lot bound, the stale-bar gate, the cooldown,
long-only semantics - is a branch here.

WHY THIS MODULE EXISTS
    The decision was ``auto_executor.decide_signal``: pure and well tested by
    examples, but with no contract and outside CrossHair's reach - that module
    imports the DuckDB store, whose import chain writes a temporary file, which
    CrossHair refuses to load (the reason ``proposal_transitions`` was split
    from its store). And the human-owned spec never said the one sentence that
    matters: three of its properties passed with the gate they name deleted,
    and three gates were not named at all.

    The sentence is the contract below - AN OPEN IMPLIES EVERY GATE - written
    one clause per gate so a violation names the gate. It is checked on every
    call and symbolically by CrossHair, and stated again, over the whole input
    cube, in ``tests/invariants/test_open_implies_every_gate.py``.

``auto_executor.decide_signal`` reads these values off a ``SignalWork`` and
turns the answer into a ``Directive``; nothing about the decision is there.

The contracts are ``deal.ensure`` only, on purpose: ``deal.has()`` / ``deal.pure``
swap ``sys.stdout``, ``sys.stderr`` and ``socket.socket`` process-wide for the
duration of every call, and this runs on the executor's worker thread beside
the strategy runtime's event loop.
"""

import math
from typing import Optional, Tuple

import deal


@deal.ensure(lambda _: _.result[0] in ('open', 'close', 'skip'))
@deal.ensure(
    lambda _: bool(_.result[0] == 'skip' or not (_.kill_switch or _.already_executed_bar)),
    message='the kill switch and the per-bar dedup stop every signal, BUY or SELL')
@deal.ensure(
    # AN OPEN IMPLIES EVERY GATE. One clause per gate; the answer is True or
    # the name of the first gate that did not hold (deal reports a string as
    # the violation's message).
    #
    # The lot-bound clause is worded as the body refuses (`adds <= 0`, `lots >
    # adds`), not as the complement of what it lets through. The two differ for
    # a value that does not order: a NaN lot bound is refused by neither test,
    # so the body opens, while "not (adds > 0 and lots <= adds)" is true of it -
    # and a clause that is false where the body answers is an exception raised
    # in production (it was written that way until 2026-12-10). The stale-bar
    # clauses above it may use either wording: they compare numbers that
    # math.isfinite has already vouched for.
    lambda _: _.result[0] != 'open' or (
        'an open that is not a BUY' if _.action != 'BUY'
        else 'an open with the kill switch set' if _.kill_switch
        else 'an open from a strategy that is not armed (auto_execute)' if not _.auto_execute
        else 'an open from a strategy that is not RUNNING' if not _.state_running
        else 'an open from a paper_only strategy on a live service' if _.paper_only and not _.paper_trading
        else 'a live open without the second arm' if not (_.paper_trading or _.live_armed)
        else 'a second execution of the same bar' if _.already_executed_bar
        else 'an open inside the cooldown' if _.cooldown_active
        else 'an open on a bar that cannot be dated' if (
            _.bar_age_seconds is None or not math.isfinite(_.bar_age_seconds))
        else 'an open with no positive finite bar interval' if not (
            math.isfinite(_.bar_size_seconds) and _.bar_size_seconds > 0)
        else 'an open with no positive finite stale multiple' if not (
            math.isfinite(_.stale_bar_multiple) and _.stale_bar_multiple > 0)
        else 'an open with no finite age threshold' if not (
            math.isfinite(_.stale_bar_multiple * _.bar_size_seconds))
        else 'an open on a bar older than the stale multiple of its interval' if not (
            _.bar_age_seconds <= _.stale_bar_multiple * _.bar_size_seconds)
        else 'an open while holding that is not an add inside the declared lot bound' if (
            _.held_qty > 0 and (_.pyramid_max_adds <= 0 or _.held_lots > _.pyramid_max_adds))
        else 'an open carrying a size the signal did not ask for' if (
            _.result[2] is not None and not (_.result[2] == _.signal_quantity and _.signal_quantity > 0))
        else True))
@deal.ensure(
    lambda _: bool(_.result[0] != 'close' or (
        _.action == 'SELL' and not _.held_qty <= 0
        and (_.result[2] == _.held_qty or _.held_qty != _.held_qty))),
    message='a close is a SELL for exactly the attributed holding')
def decide(
    action: str,
    auto_execute: bool,
    state_running: bool,
    paper_only: bool,
    signal_quantity: float,
    pyramid_max_adds: int,
    bar_size_seconds: float,
    kill_switch: bool,
    paper_trading: bool,
    held_qty: float,
    already_executed_bar: bool,
    cooldown_active: bool,
    bar_age_seconds: Optional[float],
    stale_bar_multiple: float,
    live_armed: bool,
    held_lots: int,
    bar_label: str,
    action_label: str,
) -> Tuple[str, str, Optional[float]]:
    """(kind, reason, quantity): 'open', 'close' or 'skip' for one signal.

    Long-only, matching the backtester's live semantics: a BUY opens (or adds
    a bounded lot), a SELL closes exactly the attributed holding, a SELL while
    flat is a no-op.

    ``auto_execute`` and RUNNING are gates on OPENS: with either unset a SELL
    of an attributed holding still closes it, and everything else is skipped.
    The kill switch and the per-bar dedup stop every signal, that SELL
    included; so does ``paper_only`` on a live service.

    ``action`` is 'BUY', 'SELL' or anything else (a no-op). ``held_qty`` is the
    executor-attributed quantity for the (strategy, instrument) - not the
    broker position. ``bar_label`` and ``action_label`` are only printed into
    reasons. Everything a refusal or an open depends on is an argument.
    """
    if kill_switch:
        return ('skip', 'kill switch (MMR_AUTO_EXECUTE_DISABLED) is set', None)
    if not auto_execute:
        # Disarming must not strand attributed positions — same principle as
        # the live double-arm ("closes are never gated"). A disarmed strategy
        # may still CLOSE what the executor opened for it; it may not open.
        if not (action == 'SELL' and held_qty > 0):
            return ('skip', 'auto_execute is false', None)
    if not state_running:
        # RUNNING is an OPENING gate too. The runtime hands a strategy's SELL
        # over whatever the strategy's state - still waiting for its history,
        # disabled or failed just after it computed the signal, replaced by a
        # reload - and refusing it here lost the strategy's own exit of what
        # the executor holds for it (BUG-39; owner decision 36). A BUY, and a
        # SELL while flat, are refused as before. The kill switch above and
        # the per-bar dedup below still stop the close, as they stop every
        # signal.
        if not (action == 'SELL' and held_qty > 0):
            return ('skip', 'strategy is not RUNNING', None)
    if paper_only and not paper_trading:
        return ('skip', 'paper_only strategy in live trading mode', None)
    if already_executed_bar:
        return ('skip', f'already executed for bar {bar_label}', None)

    if action == 'BUY':
        # Live double-arm (sibling-project's L2 analog): real-money auto-execution
        # needs BOTH the live trading mode AND an explicit, strict-'1' arming
        # knob — a single `--live` flag flip must never arm the whole book by
        # itself. Code default is DISARMED (`live_armed=False`); the un-armed
        # first live session records exactly what WOULD have traded via these
        # skip rows. OPENS ONLY — closes below are never gated, so disarming
        # with live positions open can't strand them unmanaged.
        if not paper_trading and not live_armed:
            return (
                'skip',
                'live auto-execute not armed (set MMR_AUTO_EXECUTE_LIVE=1) — '
                'opens refused, closes unaffected', None)
        if held_qty > 0:
            # Bounded pyramiding: strategies with ``pyramid_max_adds > 0``
            # may add fixed-size lots until the stack holds 1 + max_adds.
            # Everything below (stale-bar, cooldown) applies to adds too.
            if pyramid_max_adds <= 0:
                return ('skip', 'already holding — no pyramiding', None)
            if held_lots > pyramid_max_adds:
                return (
                    'skip',
                    f'pyramid stack full ({held_lots} lots, '
                    f'max_adds={pyramid_max_adds})', None)
        # Stale-bar sanity gate (OPENS ONLY — a stale exit still reduces
        # risk; refusing it would be worse than acting on it). A bar much
        # older than its interval means the feed stalled, the queue backed
        # up, or a reconnect flushed old data — opening at CURRENT market
        # off that bar is trading on garbage (the G3 outage class).
        # An undatable bar means the gate cannot answer its own question, and
        # every other gate input in this system refuses an open it cannot
        # evaluate (daily PnL, NetLiquidation, position value, and the leverage
        # check since 2026-07-26). This one used to be the exception and let
        # the open through on a bar of UNKNOWN age, which is the state it
        # exists to detect. Refusing is the benign direction here: this branch
        # is OPENS ONLY, so the worst case is no new positions, while existing
        # ones still exit and the broker-side stops are untouched.
        if bar_age_seconds is None or not math.isfinite(bar_age_seconds):
            return (
                'skip',
                'stale_bar: bar timestamp not datable — cannot verify bar '
                'freshness, refusing to open (fail-closed)', None)
        if not math.isfinite(bar_size_seconds) or bar_size_seconds <= 0:
            return (
                'skip',
                'stale_bar: bar interval must be positive and finite — '
                'cannot verify freshness, refusing to open (fail-closed)', None)
        if not math.isfinite(stale_bar_multiple) or stale_bar_multiple <= 0:
            return (
                'skip',
                'stale_bar: age multiplier must be positive and finite — '
                'cannot verify freshness, refusing to open (fail-closed)', None)
        maximum_age = stale_bar_multiple * bar_size_seconds
        if not math.isfinite(maximum_age):
            return (
                'skip',
                'stale_bar: age threshold is not finite — cannot verify '
                'freshness, refusing to open (fail-closed)', None)
        if bar_age_seconds > maximum_age:
            return (
                'skip',
                f'stale_bar: bar age {bar_age_seconds:.0f}s > {stale_bar_multiple:g}x '
                f'bar_size ({bar_size_seconds:.0f}s) — refusing to open on stale data', None)
        if cooldown_active:
            return ('skip', 'cooldown active', None)
        reason = ('BUY while flat' if held_qty <= 0
                  else f'pyramid add (lot {held_lots + 1})')
        return ('open', reason, signal_quantity if signal_quantity > 0 else None)

    if action == 'SELL':
        if held_qty <= 0:
            return ('skip', 'SELL while flat — long-only, no-op', None)
        # Closes are never blocked by cooldown: being unable to exit is
        # strictly more dangerous than exiting twice (dedup prevents that).
        return ('close', 'SELL while holding', held_qty)

    return ('skip', f'unsupported action {action_label}', None)
