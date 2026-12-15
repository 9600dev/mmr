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
turns the answer into a ``Directive``. One answer is given before ``decide``
is asked, by ``retired_deployments_sell`` below: the SELL of a deployment the
runtime has RETIRED keeps the skip it always had. Nothing else about the
decision is there.

The contracts are ``deal.ensure`` only, on purpose: ``deal.has()`` / ``deal.pure``
swap ``sys.stdout``, ``sys.stderr`` and ``socket.socket`` process-wide for the
duration of every call, and this runs on the executor's worker thread beside
the strategy runtime's event loop.
"""

import math
from typing import Mapping, Optional, Tuple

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

    ``auto_execute``, RUNNING and ``paper_only`` on a live service are gates
    on OPENS: with any of them down a SELL of an attributed holding still
    closes it, and everything else is skipped. The kill switch and the
    per-bar dedup stop every signal, that SELL included.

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
        # disabled or failed just after it computed the signal - and refusing
        # it here lost the strategy's own exit of what the executor holds for
        # it (BUG-39; owner decision 36). A BUY, and a SELL while flat, are
        # refused as before. The kill switch above and the per-bar dedup below
        # still stop the close, as they stop every signal. (The SELL of a
        # RETIRED deployment does not come here: retired_deployments_sell.)
        if not (action == 'SELL' and held_qty > 0):
            return ('skip', 'strategy is not RUNNING', None)
    if paper_only and not paper_trading:
        # ``paper_only`` is an OPENING gate as well, in the shape of the two
        # above (BUG-39, the paper_only half; owner decision 37 - built only
        # after the executor was bound to one account, decision 2, and opens
        # were decided by what the trader states, decision 14a). The executor
        # holds shares for such a strategy under live rules only after a flag
        # change, and refusing the strategy's own SELL of them lost its exit.
        # A BUY, and a SELL while flat, are refused as before, in the same
        # words. The kill switch above and the per-bar dedup below still stop
        # the close.
        if not (action == 'SELL' and held_qty > 0):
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


# ---------------------------------------------------------------------------
# The SELL of a retired deployment (owner decisions 22 and 36)
# ---------------------------------------------------------------------------
# A worker's result can reach the runtime after its deployment was retired -
# replaced by an edit of its entry, removed from the file, refused by the
# loader. The runtime hands the SELL over all the same; its strategy object is
# DISABLED and disarmed, which is also what a strategy the operator disabled
# can be, so ``decide`` cannot tell the two apart from its own arguments. Only
# the runtime knows, and says so on the work item (``deployment_retired``).
#
# Decision 36 executes the SELL of a strategy that is not RUNNING. Decision 22
# says of a retired deployment "no more signals; time exits and stop remain":
# the holding of its name may by now be its successor's. So for exactly the
# call ``decide`` answers differently since decision 36 - a SELL, an attributed
# holding, not RUNNING, the kill switch off - a retired deployment keeps the
# answer it always had. Every other call is ``decide``'s, unchanged: the kill
# switch in its own words, a BUY, a SELL while flat.
#
# No contract and no precondition, on purpose: it answers for any argument
# (anything but exactly True is "not retired"), and it runs on every signal.

#: The words the decision log has always held for such a SELL.
RETIRED_SELL_REASON = 'strategy is not RUNNING'


def retired_deployments_sell(action: str, state_running: bool, deployment_retired: bool,
                             kill_switch: bool, held_qty: float) -> bool:
    """Is this the SELL of a RETIRED deployment for a holding of its name -
    the one call that is skipped as 'strategy is not RUNNING' whatever
    ``decide`` would say?"""
    if deployment_retired is not True:
        return False
    if state_running or kill_switch:
        return False
    return action == 'SELL' and held_qty > 0


# ---------------------------------------------------------------------------
# Which rules an OPEN is decided under (owner decision 14a, BUG-86)
# ---------------------------------------------------------------------------
# The executor is built from its own process's mode. The orders it proposes
# are placed by trader_service - another process, started at another instant,
# from an environment of its own. An executor that believed paper beside a
# trader pinned to a live account opened real positions without the second
# arm. So an open is decided under PAPER rules only when the executor's own
# mode is paper AND the trader it is about to send to states mode `paper` on
# a paper account; under LIVE rules (the arm is required, a `paper_only`
# strategy does not open) for every other statement; and not at all when the
# trader's statement cannot be read. Opens only: no close reads it.
#
# No precondition, on purpose: a contract must never change what a call does
# (it runs on every call in production), so the function answers for an
# argument of any type - an own mode that is not exactly True is not paper.

_IDENTITY_FIELDS = ('account', 'paper_account', 'mode', 'boot_id')


def identity_is_readable(identity: Optional[Mapping[str, object]]) -> bool:
    """Is this the statement ``Trader.trading_identity`` makes?

    A mapping of the four fields: ``account`` a non-empty text, ``paper_account``
    exactly True or False and what the account's first letter says (the rule
    the trader's pin enforces: a paper account starts with "D"), ``mode``
    exactly ``'paper'`` or ``'live'``, ``boot_id`` a non-empty text. Anything
    else - no answer, an older trader's error, a field missing, `Paper`, 1 for
    True, a statement that contradicts itself - is not one.
    """
    if not isinstance(identity, Mapping):
        return False
    for field in _IDENTITY_FIELDS:
        if field not in identity:
            return False
    account, paper_account = identity['account'], identity['paper_account']
    mode, boot_id = identity['mode'], identity['boot_id']
    if not isinstance(account, str) or account == '':
        return False
    if paper_account is not True and paper_account is not False:
        return False
    if paper_account is not account.startswith('D'):
        return False
    if not isinstance(mode, str) or mode not in ('paper', 'live'):
        return False
    if not isinstance(boot_id, str) or boot_id == '':
        return False
    return True


@deal.ensure(lambda _: _.result[0] in ('paper', 'live', 'unreadable'))
@deal.ensure(
    lambda _: _.result[0] != 'paper' or (
        'paper rules for an executor whose own mode is not paper' if _.own_mode_paper is not True
        else 'paper rules on a statement that cannot be read' if not identity_is_readable(_.identity)
        else 'paper rules beside a trader whose mode is not paper' if _.identity['mode'] != 'paper'
        else 'paper rules beside a trader that does not state a paper account' if (
            _.identity['paper_account'] is not True)
        else 'paper rules on an account that is not a paper account' if not (
            isinstance(_.identity['account'], str) and _.identity['account'].startswith('D'))
        else True))
@deal.ensure(
    lambda _: (_.result[0] == 'unreadable') == (not identity_is_readable(_.identity)),
    message='unreadable exactly when the statement is not one')
@deal.safe
def opening_rules(own_mode_paper: bool, identity: Optional[Mapping[str, object]]) -> Tuple[str, str]:
    """('paper' | 'live' | 'unreadable', why) for one open.

    ``own_mode_paper`` is the executor's own flag (its process's mode is the
    word ``paper``); ``identity`` is what trader_service answered to
    ``get_trading_identity``, or None when it did not answer.

    'paper' needs all three: the executor's own mode, the trader's mode, and
    the trader's account. 'unreadable' refuses the open. 'live' is every
    other readable statement: the caller then requires the live arm and
    skips a ``paper_only`` strategy.
    """
    if not identity_is_readable(identity):
        return ('unreadable',
                "the trader's account and mode could not be read (get_trading_identity) - "
                'opens refused, closes unaffected')
    assert identity is not None
    mode, account = identity['mode'], identity['account']
    if identity['paper_account'] is not True or mode != 'paper':
        return ('live', f'the trader states mode {mode} on account {account}')
    if own_mode_paper is not True:
        return ('live', "the executor's own mode is not paper")
    return ('paper', f'the trader states mode paper on paper account {account}')
