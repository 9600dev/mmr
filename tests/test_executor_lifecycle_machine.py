"""The executor's holding lifecycle over arbitrary event sequences.

Every ordering, idempotency and "never" rule of the AutoExecutor - the stop is
cancelled before the close, one close per holding, each fill once, an exit is
never lost - existed only as hand-written traces: 1,611 scenario tests, each
one sequence somebody thought of. The interleavings nobody thought of are where
its defects were found (2026-12 review: a holding given up on the close path, a
reconciliation loop that stops early, an orphan stop after an external close).

This is the same executor - real ``AutoExecutor``, real DuckDB state, real
SQLite journal, its own queue and worker dispatch - driven by a Hypothesis
state machine against the model broker of tests/executor_model_broker.py:
two strategies, two instruments (one of them shared, one with manual shares in
the account), and an order book whose fills, cancels, lost replies, refusals
and unreadable snapshots are events the machine chooses.

THE INVARIANTS (named as in the review; harms, not mechanisms)

  after every step
    M0  one entry           never a second entry beside one that can still execute, and
                            beside shares already owned only the pyramid add its signal
                            allowed (review property S10-3: no double buy)
    M1  never oversell      the executor never asks to sell more than the strategy
                            owns, counting what it already has working
    M2  one close           never a second executable close for a holding, never a
                            re-send of a submission whose outcome is unknown
    M3  nothing left behind once a holding is retired no SELL in the strategy's
                            name is still working   [BUG-16: a close is tolerated]
    M4  stop or close       never a stop placed or left beside a close, never two
                            stops, stops never cover more than the holding
    M5  only what was asked a close is sent only if an exit was asked for after the
                            entry it sells was placed (a timer bound to an earlier
                            entry does not count)
    M7  not given up        a holding is retired as closed-elsewhere only when the
                            account really holds none of the instrument
  after a management pass with nothing wrong
    M8  each fill once      what the executor attributes to a strategy is what the
                            broker filled for it
  at the end, once every fault is cleared and the market has filled the exits
    M6  no exit is lost     every holding an exit was asked for is gone, nothing is
                            left working for it, and every holding that remains
                            is covered by exactly its own stop

WHAT THE MACHINE DOES NOT DO, AND WHY
  * A request never VANISHES before the trader sees it. A submission with no
    reply and no order leaves an intent only an operator can release (by
    design; pinned in tests/test_executor_holding_scenarios.py), so M6 would
    not hold and would not be the executor's fault. It follows that the second
    half of M2 - no re-send of a submission whose outcome is unknown - cannot
    be violated in here: an order that was submitted is always there for a
    complete snapshot to show. That half is pinned by the scenarios (the
    service dying at every call of a close, the close in flight without an
    order id, the approval that never reached the trader).
  * The service is not restarted while an exit request exists only in memory
    (journal outage): the executor says so itself at CRITICAL.
  * The position is sold elsewhere only while one strategy holds the
    instrument, and no other strategy enters it until that holding is retired:
    whose shares an outside sale took is not something the executor can know
    (documented: external trading can require ownership reconciliation).
  * Somebody else's resting SELL only reserves the position (the trader then
    answers DEFERRED); it never fills.
  * A position report trails an OPENING fill only, never a reduction (the
    model's world, tests/executor_model_broker.py). At IB every position
    update follows its execution by a fraction of a second; what a stop or a
    close sized inside that gap AFTER a sale does is decided on the server
    (reduction coordination, the position read at the send) and is not
    modelled here.
  * What is left of BUG-16 - the holding's own resting CLOSE order, still
    working after the holding was retired as closed elsewhere - is noted and
    then cancelled, as an operator has to today. Left alone it executes later
    against whatever was bought since - at 1,500 runs of 40 steps the machine
    found it selling the OTHER strategy's new entry - and one known defect
    would be reported under every invariant in turn. A STOP is not tolerated:
    since owner decision 20 the executor cancels every stop it owns for the
    instrument before it retires the holding, and waits for each cancel. The
    close is not covered by that answer ('decision needed: 20'); the day it
    is, ``TOLERATE_BUG_16 = False`` makes any such order a failure.
  * Until BUG-121 was fixed M6 did not count one exit as lost: a close the
    executor DEFERRED behind another strategy's working SELL and had not sent.
    Found by this machine at 1,500 runs of 40 steps (a SELL inside the gap
    between a fill and its position report, beside the other strategy's stop:
    the exit then waited for that stop to go, not for the report to arrive)
    and pinned in the scenarios. Since owner decision 67 a deferral the
    executor predicted itself is examined again at every due retry, and
    ``TOLERATE_DEFERRAL_BEHIND_ANOTHER_STRATEGY`` is False: M6 counts that exit
    like any other. (``test_an_exit_deferred_inside_a_reporting_gap_is_not_lost``
    drives the sequence through this machine's own rules.)
  * Every order is reported with its number and a known fill quantity. The
    model broker can report an order by reference alone (order id 0) and with
    a fill quantity the trader cannot state, and no rule here asks it to; nor
    is an order ever reported under an ambiguous identity. So a close that is
    in flight WITHOUT an order id - and the three statuses in which it still
    reserves its holding's reduction - is never in front of an invariant.
    Deleting one of those statuses passed both profiles (2026-12-11 review);
    each is pinned in the scenarios, on its real route and on a hand-made row.
  * M6 is judged after the market has filled every resting close, round after
    round. An exit that is held back by ANOTHER holding's resting close - the
    same strategy's other instrument, the other strategy's shares of the same
    one - therefore ends clean: the other close fills, and the exit follows a
    round later. What that costs when the other close never fills (a
    submission the trader did not answer waits for an operator, and a request
    never vanishes in here - first bullet) is not seen. An executor that looked
    for competing closes by strategy alone passed both profiles and a run of
    exactly that sequence driven by hand (2026-12-11 review); the scenarios
    pin it for the exit, for the rest of a part-filled exit and for the stop.

WHERE A RUN STARTS
    Every run starts from an account (manual shares or none, a cooldown or
    none, up to one entry per key) and then from a SCENE: nothing more, or the
    first few steps of a run chosen instead of drawn - a fill whose position
    report trails it and a management pass at once, five minutes passing, a
    holding sold elsewhere, the cancel of its stop refused, somebody else's
    order resting. A scene calls the same rule methods a run draws and checks
    the invariants after each, so it reaches nothing the rules could not; the
    ones that need a holding make an entry of their own, so that arriving does
    not depend on the account having drawn one. There is one machine per
    scene, each with a fixed share of the profile's runs (``SCENE_SHARE``).

    The scenes exist because the default budget does not get there by chance.
    The review of the first version of this machine measured it (2026-12-10,
    this file alone, 123 runs): one management pass inside a fill's reporting
    gap, seven external retirements - and three wrong implementations of
    exactly those paths passed: a retirement that cancels nothing, one that
    does not wait for its cancel, and one that does not wait for the position
    report. Scenes drawn as an argument of one machine, and relying on the
    account's own entries, reached the first two in every context measured and
    the third in two of three (not when run after the rest of the suite); and
    a scene meant for one run in nine got anything from two to twenty-eight.

    ``test_each_scene_arrives_where_it_says_and_the_run_ends_clean`` drives
    each machine through its scene BY HAND from a fixed account: a scene that
    stopped reaching its state fails there, and so does the executor when it
    breaks an invariant on one of those paths - whatever Hypothesis explores.

PROFILES
    default   ``MMR_EXECUTOR_MACHINE`` unset: 120 runs of 25 steps over the six
              machines, derandomized, about a minute.
    nightly   ``MMR_EXECUTOR_MACHINE=nightly``: 2,500 runs of 40 steps, a
              fresh seed each time (``--hypothesis-seed=N`` reproduces one,
              under the same command). ``-k TestHoldingLifecycle`` selects
              the six machines and nothing else.

    "Derandomized" means the same COMMAND explores the same runs every time. It
    does not mean one fixed set of runs: Hypothesis also draws from the
    constants it collects in every project module imported so far, so this
    file run alone, this file run after the rest of the suite, and either of
    them after a literal has changed anywhere under trader/, explore different
    runs (2026-12-10 review: the 21st run differed with and without pytest's
    conftest imports) - and so does any change to what a rule does, because
    every later draw then lands elsewhere. What the default profile FINDS is
    therefore a statement about one command and one version of the code, and
    was measured that way; what must be found every time is pinned in the
    scenarios and in the scene runs below. A failure prints the steps that led
    to it and a ``@reproduce_failure`` blob (put it on the machine class the
    failure names); either replays the run in any context.
    ``--hypothesis-show-statistics`` lists, per machine, what its runs reached
    (the ``reached:`` events).
"""
import collections
import math
import os
import re
import tempfile
from types import SimpleNamespace

import pytest
from hypothesis import HealthCheck, currently_in_test_context, event, settings, strategies as st
from hypothesis.stateful import RuleBasedStateMachine, initialize, invariant, precondition, rule

import executor_model_broker
from executor_model_broker import ALPHA, BRAVO, ExecutorHarness, ModelBroker
from trader.strategy import auto_executor as auto_executor_module
from trader.strategy import execution_intents as execution_intents_module
from trader.strategy import execution_queue as execution_queue_module
from trader.strategy.auto_executor import AutoExecutionError, AutoExecutor
from trader.strategy.execution_intents import timestamp_text

ORB, VWAP = 'orb_alpha', 'vwap_bravo'
KEYS = [(ORB, ALPHA.conid), (ORB, BRAVO.conid), (VWAP, ALPHA.conid)]
keys = st.sampled_from(KEYS)
gaps = st.sampled_from([5, 20, 61, 301])
fills = st.sampled_from(['all', 'part', 'none'])
EPSILON = 1e-9

# A scene: (rule method, its arguments) in order. See "WHERE A RUN STARTS".


def _own_entry(lag):
    """The entry a scene makes for itself, so that reaching its state does not depend on the
    account having drawn the right one: 40 of BRAVO for ORB, filled at once. BRAVO is the
    instrument no other strategy and no manual share is in. (When the account already has an
    entry there, this BUY is refused or skipped by the executor like any other.)"""
    return ('the_strategy_buys', dict(key=(ORB, BRAVO.conid), quantity=40, fill='all', lag=lag,
                                      max_hold=None, adds=0, gap=5))


_SETTLED = (('time_passes', dict(seconds=301)), ('management_runs', {}))
_SOLD = (_own_entry(lag=False),) + _SETTLED + (
    ('the_world_intervenes', dict(event='sold elsewhere', instrument=ALPHA, index=0)),
    ('the_world_intervenes', dict(event='sold elsewhere', instrument=BRAVO, index=0)))
SCENES = {
    'as it is': (),
    # A fill whose position report trails it, and a management pass with nothing in between:
    # the pass reads an account that does not list what was just bought.
    'a fill unreported, managed at once': (_own_entry(lag=True), ('management_runs', {})),
    # Reports have arrived, stops are placed and tracked, every grace and cooldown is over.
    'five minutes on': _SETTLED,
    # A holding of its own, settled; then the operator flattens, in TWS, each instrument that one
    # strategy alone is in. The executor has not looked yet: the holdings are still attributed,
    # their stops still working.
    'sold elsewhere': _SOLD,
    # ...and the executor looks while the trader refuses the first cancel it is asked for.
    'sold elsewhere, the cancel refused': _SOLD + (('something_goes_wrong', dict(fault='cancel refused', turns=1)),
                                                   ('management_runs', {})),
    # Somebody else's SELL rests on each instrument held, for all of it.
    'a foreign order rests': _SETTLED + (
        ('the_world_intervenes', dict(event='foreign order rests', instrument=ALPHA, index=0)),
        ('the_world_intervenes', dict(event='foreign order rests', instrument=BRAVO, index=0))),
}
# How a profile's runs are shared between the scenes, in twelfths. Each scene has a machine of
# its own (below), so its share is a count, not a chance: drawn as an argument of ONE machine,
# a scene meant for one run in nine got fifteen runs of 125 under one version of this file and
# two of 129 under the next (measured 2026-12-10).
SCENE_SHARE = {'as it is': 3, 'a fill unreported, managed at once': 2, 'five minutes on': 1,
               'sold elsewhere': 3, 'sold elsewhere, the cancel refused': 2, 'a foreign order rests': 1}


class HoldingLifecycle(RuleBasedStateMachine):
    #: Where every run of this machine starts (a key of SCENES). One subclass per scene, below.
    SCENE = 'as it is'
    #: What is left of BUG-16 (decision needed: 20 - a retired holding's resting close
    #: order): a CLOSE left working for a holding that was retired as closed-elsewhere
    #: is tolerated until that is decided. A stop is not, and nothing else about M3 is.
    TOLERATE_BUG_16 = True
    #: BUG-121 (tests/test_executor_holding_scenarios.py, the exit deferred while its
    #: position report trailed): a deferred, unsent close waited for the other strategy's
    #: ORDER to go, whether or not it still reserved the position, and while that was a
    #: known defect such an exit was not counted as lost at the end. It is fixed (owner
    #: decision 67: a deferral the executor predicted is examined again at every due
    #: retry), so it is no longer tolerated: M6 counts that exit like any other.
    TOLERATE_DEFERRAL_BEHIND_ANOTHER_STRATEGY = False

    def __init__(self):
        super().__init__()
        self.h = ExecutorHarness()
        self.broker = self.h.broker
        self.failed = False
        self.retirements_judged = 0                     # how many recorded retirements M7 has seen
        self.sold_elsewhere = set()                     # keys whose shares were sold outside, not yet retired
        self.entry_now = {}                             # key -> entry bar of the holding it has now
        self.faulty_turns = 0                           # executor turns until a read / journal fault clears
        self.earlier_entries = collections.defaultdict(list)
        self.reached = set()                            # what this run got to (reported, never asserted)

    def teardown(self):
        try:
            if not self.failed:
                self._settle()
                self._no_exit_is_lost()
                self._report_what_was_reached()
        finally:
            self.h.close()

    def _report_what_was_reached(self):
        """For ``pytest --hypothesis-show-statistics``: how many runs of a session got where
        (runs that ended clean). Nothing here is asserted; it is how the reach of a profile is
        MEASURED rather than assumed."""
        placed = collections.Counter(fact['kind'] for fact in self.broker.facts.values())
        for kind, what in (('open', 'an entry was placed'), ('stop', 'a stop was placed'),
                           ('close', 'a close was sent'), ('emergency', 'an emergency reduction was sent'),
                           ('foreign', "somebody else's order rested")):
            if placed[kind]:
                self.reached.add(what)
        for retirement in self.h.retirements:
            if retirement['status'] == 'CLOSED_EXTERNALLY':
                path = 'by reconciliation' if 'position absent' in retirement['reason'] else 'by a pending close'
                self.reached.add(f'a holding was retired as closed elsewhere {path}')
                if retirement['tracked_stop_cancelled']:
                    self.reached.add(f'a holding was retired as closed elsewhere {path}, its tracked stop cancelled first')
        if any(row['payload'].get('deferred_count') for row in self.h.intents(kind='CLOSE')):
            self.reached.add('a close was deferred')
        if currently_in_test_context():
            for what in sorted(self.reached):
                event(f'reached: {what}')

    def _require(self, condition, message):
        if not condition:
            self.failed = True
            raise AssertionError(message)

    def _plan_fill(self, quantity, fill):
        self.broker.fill_next = {'all': None, 'part': float(max(1, quantity // 3)), 'none': 0.0}[fill]

    def _held(self, key):
        return self.h.holding(*key)

    def _entering(self, key):
        return bool(self.broker.working(owner=key[0], conid=key[1], action='BUY'))

    # ------------------------------------------------------------------ set-up
    @initialize(manual=st.sampled_from([0, 100]), cooldown=st.sampled_from([0.0, 300.0]),
                entries=st.lists(st.tuples(keys, st.sampled_from([7, 40, 140]), fills, st.booleans(),
                                           st.sampled_from([None, 2]), st.sampled_from([0, 1])),
                                 max_size=3, unique_by=lambda entry: entry[0]))
    def an_account(self, manual, cooldown, entries):
        """Where a run starts: manual shares or none, a cooldown or none, up to one entry per
        key already made - filled, part filled or still working, its position report arrived
        or not - and then this machine's scene (see the module docstring). (Hypothesis
        switches rules off for whole runs; a run in which the strategy never buys, or the
        executor never gets a management pass, would otherwise have nothing to exercise.)"""
        if manual:
            self.broker.hold_manual(ALPHA.conid, manual)
        self.h.cooldown_seconds = self.h.executor.cooldown_seconds = cooldown
        for key, quantity, fill, lag, max_hold, adds in entries:
            self._buy(key, quantity, fill, lag, max_hold, adds, gap=5)
        for step, arguments in SCENES[self.SCENE]:
            self.judged()                           # as Hypothesis does between two steps of a run
            getattr(self, step)(**arguments)

    def judged(self):
        """Both invariants, in the order Hypothesis checks them after a step."""
        self.nothing_harmful_was_asked_for()
        self.the_book_and_the_holdings_agree_on_what_is_allowed()

    # ----------------------------------------------------- the strategy's events
    def _served(self):
        """The executor has had a turn: a read fault or a journal outage that was
        armed for a number of turns is one turn closer to clearing."""
        if self.faulty_turns:
            self.faulty_turns -= 1
            if not self.faulty_turns:
                self.broker.snapshot_fault = None
                self.h.mend_journal()

    def _buy(self, key, quantity, fill, lag, max_hold, adds, gap):
        if any(other != key and other[1] == key[1] for other in self.sold_elsewhere):
            return      # see the module docstring: nobody enters beside a stale attribution
        self.h.advance(gap)
        self._plan_fill(quantity, fill)
        self.broker.report_lag = lag
        try:
            self.h.buy(*key, quantity, max_hold_bars=max_hold, pyramid_max_adds=adds)
        finally:
            self.broker.fill_next, self.broker.report_lag = None, False
            self._served()

    @rule(key=keys, quantity=st.sampled_from([7, 40, 140]), fill=st.sampled_from(['all', 'all', 'part', 'none']),
          lag=st.sampled_from([False, False, False, True]), max_hold=st.sampled_from([None, 2]),
          adds=st.sampled_from([0, 1]), gap=gaps)
    def the_strategy_buys(self, key, quantity, fill, lag, max_hold, adds, gap):
        self._buy(key, quantity, fill, lag, max_hold, adds, gap)

    @rule(key=keys, fill=fills, gap=gaps)
    def the_strategy_sells(self, key, fill, gap):
        self.h.advance(gap)
        self._plan_fill(140, fill)
        try:
            self.h.sell(*key)
        finally:
            self.broker.fill_next = None
            self._served()

    @rule(key=keys, fill=fills, gap=gaps, earlier=st.sampled_from([False, False, False, True]))
    def a_bar_completes(self, key, fill, gap, earlier):
        """``earlier``: the bar is a timer that was queued for an entry the key no longer holds."""
        if earlier and not self.earlier_entries[key]:
            return
        self.h.advance(gap)
        self._plan_fill(140, fill)
        try:
            if earlier:
                self.h.bar(*key, entry_bar_ts=self.earlier_entries[key][-1], due=lambda *_: False)
            else:
                self.h.bar(*key, due=self._timer_is_current)
        finally:
            self.broker.fill_next = None
            self._served()

    @rule(key=keys, fill=fills)
    def the_operator_closes(self, key, fill):
        self._plan_fill(140, fill)
        try:
            self.h.operator_close(*key, 'lifecycle machine')
        except AutoExecutionError:
            self._require(self._held(key) is None, f'{key}: an operator close of a held position was refused')
        except OSError:
            # An operator's close is not journal-independent: with the journal down it fails,
            # loudly, on the operator's own thread (a strategy's SELL takes the emergency path).
            self._require(self.h.journal_broken, f'{key}: an operator close failed with the journal healthy')
        finally:
            self.broker.fill_next = None
            self._served()

    def _entry_fills(self, key):
        """Every entry order of the key with (its entry bar as the executor recorded it, what
        the broker has filled, what the executor has applied of it)."""
        applied = {row['intent_id']: (row['payload']['bar_ts'], row['payload'].get('cumulative_filled') or 0.0)
                   for row in self.h.executor.intents.cached() if row['kind'] == 'OPEN'}
        for order in self.broker.placed(owner=key[0], conid=key[1], action='BUY'):
            bar, seen = applied.get(order['clientIntentId'], (None, 0.0))
            yield bar, order['filled'], seen

    def _timer_is_current(self, strategy, conid):
        """A due time exit is a request - unless a LATER entry of the key has fills the executor
        has not applied yet: applying them moves the holding to that entry's bar and policy
        (latest BUY wins), and the timer for the earlier entry is then rightly ignored."""
        held = self._held((strategy, conid))
        if held is None:
            return False
        entry = timestamp_text(held['entry_bar_ts'])
        return not any(filled > seen + EPSILON and bar != entry
                       for bar, filled, seen in self._entry_fills((strategy, conid)))

    # ------------------------------------------------------------- the executor
    def _nothing_is_wrong(self):
        return (self.broker.snapshot_fault is None and not self.h.journal_broken and not self.broker.faults
                and not self.broker.stale_reports
                and not any(row['status'] == 'PendingCancel' for row in self.broker.orders.values()))

    @rule()
    def management_runs(self):
        healthy = self._nothing_is_wrong()
        if self.broker.stale_reports:
            self.reached.add("a management pass inside a fill's reporting gap")
        self.h.manage()
        self._served()
        if healthy and not self.broker.faults:
            self._each_fill_counted_once()

    @rule(seconds=st.sampled_from([5, 61, 301]))
    def time_passes(self, seconds):
        self.h.advance(seconds)

    # --------------------------------------------------------------- the broker
    def _own_working(self):
        return sorted((row for row in self.broker.working() if self.broker.fact(row)['kind'] != 'foreign'),
                      key=lambda row: row['permId'])

    @precondition(lambda self: self._own_working())
    @rule(index=st.integers(0, 7), share=st.sampled_from([1, 1, 2, 4]))
    def the_broker_fills_an_order(self, index, share):
        orders = self._own_working()
        row = orders[index % len(orders)]
        self.broker.fill(row['permId'] - 10_000, max(1.0, self.broker.remainder(row) // share))

    @rule(fault=st.sampled_from(['approve reply lost', 'approve refused', 'stop reply lost', 'stop refused',
                                 'emergency reply lost', 'emergency refused', 'cancel refused', 'cancel pending',
                                 'fill during cancel', 'orders unreadable', 'positions unreadable',
                                 'trader silent', 'journal down']),
          turns=st.sampled_from([1, 2]))
    def something_goes_wrong(self, fault, turns):
        """One-shot faults hit the next request of their kind; read faults and a journal
        outage last for the executor's next one or two turns."""
        broker = self.broker
        if fault in ('orders unreadable', 'positions unreadable', 'trader silent'):
            broker.snapshot_fault = {'orders unreadable': 'incomplete', 'positions unreadable': 'positions_incomplete',
                                     'trader silent': 'raise'}[fault]
            self.faulty_turns = turns
        elif fault == 'journal down':
            self.h.break_journal()
            self.faulty_turns = turns
        elif fault == 'fill during cancel':
            broker.faults['cancel'] = ('fill', 3.0)
        elif fault.startswith('cancel'):
            broker.faults['cancel'] = 'refuse' if fault == 'cancel refused' else 'pending'
        else:
            kind, outcome = fault.split(' ', 1)
            broker.faults[{'stop': 'protective'}.get(kind, kind)] = 'lose_reply' if outcome == 'reply lost' else 'refuse'

    # ---------------------------------------------------------------- the world
    @rule(event=st.sampled_from(['sold elsewhere', 'sold elsewhere', 'foreign order rests', 'foreign orders go',
                                 'broker ends an order', 'reports arrive', 'cancels confirmed', 'restart', 'restart']),
          instrument=st.sampled_from([ALPHA, ALPHA, BRAVO]), index=st.integers(0, 7))
    def the_world_intervenes(self, event, instrument, index):
        broker, conid = self.broker, instrument.conid
        if event == 'sold elsewhere':
            involved = [key for key in KEYS if key[1] == conid
                        and (self._held(key) is not None or self._entering(key) or broker.owned_by(*key) > 0)]
            if len(involved) <= 1 and broker.position(conid) > 0:
                owners = [key for key in involved if self._held(key) is not None or broker.owned_by(*key) > 0]
                if any(self._held(key) is not None and broker.working_stops(*key) for key in owners):
                    self.reached.add('a position was sold elsewhere while its holding had a stop working')
                broker.external_flatten(conid)      # the operator flattens the instrument in TWS
                self.sold_elsewhere.update(owners)  # until the executor retires what it attributes
        elif event == 'foreign order rests':
            if broker.position(conid) > 0:
                broker.foreign_sell_order(conid, broker.position(conid))
        elif event == 'foreign orders go':
            for row in broker.working(kinds=('foreign',)):
                broker.broker_cancels(row['permId'] - 10_000)
        elif event == 'broker ends an order':
            orders = self._own_working()
            if orders:
                broker.broker_cancels(orders[index % len(orders)]['permId'] - 10_000)
        elif event == 'reports arrive':
            broker.deliver_position_reports()
        elif event == 'cancels confirmed':
            for order_id in list(broker.orders):
                broker.confirm_cancel(order_id)
        elif (not self.h.journal_broken and not self.h.executor._emergency_exits
              and not self.h.executor._exit_overflow and not self.h.executor._bar_overflow):
            self.h.restart()                        # nothing lives only in memory: the service restarts
            self.reached.add('the service restarted')

    # --------------------------------------------------------------- invariants
    @invariant()
    def nothing_harmful_was_asked_for(self):
        """M0, M1, M2, M4, M5 - judged by the model at the instant of each request."""
        self._require(not self.broker.violations, '; '.join(self.broker.violations))

    @invariant()
    def the_book_and_the_holdings_agree_on_what_is_allowed(self):
        rows = self.h.rows()
        held, latest = {}, {}
        for strategy, conid, status, quantity, _reason in rows:
            latest[(strategy, int(conid))] = status
            if status == 'OPEN':
                held[(strategy, int(conid))] = float(quantity)
        for retirement in self.h.retirements[self.retirements_judged:]:
            self._require(retirement['status'] != 'CLOSED_EXTERNALLY' or retirement['held_at_broker'] <= 0, (
                f"M7 {retirement['strategy']}/{retirement['conid']}: the holding was retired as closed elsewhere "
                f"({retirement['reason']}) while the account still held {retirement['held_at_broker']:g}"))
            self.sold_elsewhere.discard((retirement['strategy'], retirement['conid']))
        self.retirements_judged = len(self.h.retirements)
        for key in KEYS:
            working = self.broker.working(owner=key[0], conid=key[1], action='SELL')
            closes = self.broker.working_closes(*key)
            stops = self.broker.working_stops(*key)
            if key not in held and working:
                # BUG-16, what is left of it: an external retirement cancels every STOP the
                # executor owns for the instrument (owner decision 20) and not the holding's
                # resting close. Leaving a stop, tracked or not, or anything after an ordinary
                # close, is not tolerated.
                tolerated = (self.TOLERATE_BUG_16 and latest.get(key) == 'CLOSED_EXTERNALLY' and not stops
                             and not any((*key, row['orderId']) in self.h.tracked_stops for row in working))
                self._require(tolerated, (
                    f"M3 {key}: no holding is open and SELL order(s) {[row['orderId'] for row in working]} "
                    f"in the strategy's name can still execute (holding last {latest.get(key)})"))
                # What the defect left is cancelled here, as an operator has to today. Left to
                # execute it sells whatever is bought next - the next entry of this strategy, or
                # ANOTHER strategy's (found by this machine at 1,500 runs of 40 steps; both are
                # pinned in the scenarios) - and the machine would go on reporting BUG-16 in the
                # guise of every other invariant.
                self.reached.add('an order left working by BUG-16 (tolerated, then cancelled)')
                for row in working:
                    self.broker.broker_cancels(row['permId'] - 10_000)
                continue
            self._require(len(closes) <= 1, f'M2 {key}: {len(closes)} closes can execute at once')
            self._require(not (closes and stops), f'M4 {key}: a stop and a close are working together')
            covered = sum(self.broker.remainder(row) for row in stops)
            self._require(covered <= held.get(key, 0.0) + EPSILON or key not in held, (
                f'M4 {key}: stops cover {covered:g} of a holding of {held.get(key, 0.0):g}'))
        # Bookkeeping for the rules above.
        for key in KEYS:
            position = self._held(key) if key in held else None
            entry = position['entry_bar_ts'] if position else None
            if entry != self.entry_now.get(key):
                if self.entry_now.get(key) is not None:
                    self.earlier_entries[key].append(self.entry_now[key])
                self.entry_now[key] = entry
            if (key in self.sold_elsewhere and key not in held and self.broker.owned_by(*key) < EPSILON
                    and not any(filled > seen + EPSILON for _bar, filled, seen in self._entry_fills(key))):
                self.sold_elsewhere.discard(key)    # nothing attributed, nothing owned, nothing unseen

    def _each_fill_counted_once(self):
        """M8, after a management pass during which nothing was wrong."""
        for key in KEYS:
            held = self._held(key)
            attributed = float(held['quantity']) if held else 0.0
            owned = self.broker.owned_by(*key)
            if key in self.sold_elsewhere:
                self._require(attributed >= owned - EPSILON, (
                    f'M8 {key}: {attributed:g} attributed, the broker filled {owned:g} for the strategy'))
            else:
                self._require(abs(attributed - owned) < EPSILON, (
                    f'M8 {key}: {attributed:g} attributed, the broker filled {owned:g} for the strategy'))

    # -------------------------------------------------------------------- the end
    def _settle(self):
        """Every fault is cleared and nobody else's order reserves anything. Then, round after
        round, the market fills the exits and half of what is left of every working entry, time
        passes (longer than every backoff and grace the executor has), and management runs."""
        broker = self.broker
        broker.faults.clear()
        broker.snapshot_fault, broker.fill_next, broker.report_lag = None, None, False
        self.faulty_turns = 0
        self.h.mend_journal()
        before = None
        for round_number in range(12):
            broker.deliver_position_reports()
            for row in broker.working():
                order_id = row['permId'] - 10_000
                kind = broker.fact(row)['kind']
                if kind == 'foreign':
                    broker.broker_cancels(order_id)
                elif row['status'] == 'PendingCancel':
                    broker.confirm_cancel(order_id)
                elif kind in ('close', 'emergency'):
                    broker.fill(order_id)
                elif kind == 'open':
                    broker.fill(order_id, math.ceil(broker.remainder(row) / 2))
            self.h.advance(301)
            self.h.manage()
            self.nothing_harmful_was_asked_for()
            self.the_book_and_the_holdings_agree_on_what_is_allowed()
            after = (sorted((row['permId'], row['status'], row['filled']) for row in broker.orders.values()),
                     self.h.rows(), len(self.h.executor._emergency_exits))
            if round_number >= 1 and after == before:
                break                               # a whole round changed nothing: the book is quiet
            before = after
        self._each_fill_counted_once()

    def _deferred_behind_another_strategy(self, key):
        """The key's close is deferred and unsent, and an order its deferral names is a SELL of
        ANOTHER strategy that is still working (nobody else's orders are left by now)."""
        others = {int(row['orderId']) for row in self.broker.working(conid=key[1], action='SELL')
                  if row['orderRef'] != key[0]}
        for intent in self.h.intents(strategy=key[0], conid=key[1], kind='CLOSE', active=True):
            payload = intent['payload']
            named = {int(order_id) for order_id in re.findall(r'(\d+) \(owner ', str(payload.get('deferred_reason') or ''))}
            if (intent['status'] == 'WAITING' and payload.get('deferred_at') is not None
                    and not payload.get('order_ids') and named & others):
                return True
        return False

    def _no_exit_is_lost(self):
        """M6, and what a quiet book looks like."""
        broker = self.broker
        for key in KEYS:
            held = self._held(key)
            asked = broker.exit_requests.get(key, float('-inf')) >= broker.entry_placed.get(key, float('inf'))
            working = broker.working(owner=key[0], conid=key[1], action='SELL')
            if asked and self.TOLERATE_DEFERRAL_BEHIND_ANOTHER_STRATEGY and self._deferred_behind_another_strategy(key):
                asked = False                           # the known defect, and only it
                self.reached.add("an exit left deferred behind another strategy's order (tolerated)")
            if asked:
                self._require(held is None, (
                    f"M6 {key}: an exit was asked for and {held and held['quantity']} is still held after every "
                    f"fault was cleared; intents: "
                    f"{[(row['kind'], row['status']) for row in self.h.intents(strategy=key[0], conid=key[1], active=True)]}"))
                self._require(broker.owned_by(*key) < EPSILON, (
                    f'M6 {key}: an exit was asked for and the strategy still owns {broker.owned_by(*key):g} at the broker'))
            if held is None:
                continue
            quantity = min(float(held['quantity']), broker.position(key[1]))
            if self._entering(key) or quantity <= 0 or not held['cost_evaluable']:
                continue
            self._require(not broker.working_closes(*key), f'M6 {key}: a close is still working at the end')
            covered = sum(broker.remainder(row) for row in working)
            self._require(abs(covered - quantity) < EPSILON, (
                f'M6 {key}: a holding of {quantity:g} is left with stops covering {covered:g}'))


PROFILES = {
    'default': dict(max_examples=120, stateful_step_count=25, derandomize=True, print_blob=True),
    'nightly': dict(max_examples=2500, stateful_step_count=40, derandomize=False, print_blob=True),
}
PROFILE = os.environ.get('MMR_EXECUTOR_MACHINE', 'default')
if PROFILE not in PROFILES:
    raise RuntimeError(f'MMR_EXECUTOR_MACHINE={PROFILE!r}: expected one of {sorted(PROFILES)}')



# One machine per scene. They differ in nothing but where their runs start, and each gets its
# share of the profile's runs (SCENE_SHARE).
class FromTheAccountAsItIs(HoldingLifecycle):
    SCENE = 'as it is'


class FromAFillUnreported(HoldingLifecycle):
    SCENE = 'a fill unreported, managed at once'


class FromFiveMinutesOn(HoldingLifecycle):
    SCENE = 'five minutes on'


class FromAHoldingSoldElsewhere(HoldingLifecycle):
    SCENE = 'sold elsewhere'


class FromACancelRefused(HoldingLifecycle):
    SCENE = 'sold elsewhere, the cancel refused'


class FromBesideAForeignOrder(HoldingLifecycle):
    SCENE = 'a foreign order rests'


MACHINES = {machine.SCENE: machine for machine in (
    FromTheAccountAsItIs, FromAFillUnreported, FromFiveMinutesOn, FromAHoldingSoldElsewhere,
    FromACancelRefused, FromBesideAForeignOrder)}


def _as_a_test(machine):
    """The machine's test case with its share of the profile's runs, and a time limit of its
    own (the suite's usual per-test limit, 60 s, is for unit tests)."""
    budget = dict(PROFILES[PROFILE])
    budget['max_examples'] = budget['max_examples'] * SCENE_SHARE[machine.SCENE] // sum(SCENE_SHARE.values())
    machine.TestCase.settings = settings(
        deadline=None, database=None,
        suppress_health_check=[HealthCheck.too_slow, HealthCheck.data_too_large, HealthCheck.filter_too_much],
        **budget)
    return pytest.mark.timeout(7200 if PROFILE == 'nightly' else 900)(machine.TestCase)


TestHoldingLifecycleFromTheAccountAsItIs = _as_a_test(FromTheAccountAsItIs)
TestHoldingLifecycleFromAFillUnreported = _as_a_test(FromAFillUnreported)
TestHoldingLifecycleFromFiveMinutesOn = _as_a_test(FromFiveMinutesOn)
TestHoldingLifecycleFromAHoldingSoldElsewhere = _as_a_test(FromAHoldingSoldElsewhere)
TestHoldingLifecycleFromACancelRefused = _as_a_test(FromACancelRefused)
TestHoldingLifecycleFromBesideAForeignOrder = _as_a_test(FromBesideAForeignOrder)


# ---------------------------------------------------------------------------
# Every scene, driven by hand: it arrives where it says, and the run ends clean.
# ---------------------------------------------------------------------------
# What Hypothesis explores from a scene changes with the command (see PROFILES).
# These runs do not: one fixed account per scene, the scene, the invariants,
# the end of the run (M6 included). They fail when a scene stops reaching the
# state it exists for - and when the executor breaks an invariant on the way
# there or on the way out, which is what the three wrong implementations named
# in the module docstring do.

def _filled(key, quantity, lag=False):
    """One entry of ``an_account``: fully filled, its position report trailing or not."""
    return (key, quantity, 'all', lag, None, 0)


def _stops(state):
    return {(row['orderRef'], row['conId']): (ModelBroker.remainder(row), row['status'])
            for row in state.broker.working_stops()}


def _tracked(state, key):
    held = state.h.holding(*key)
    return held is not None and (*key, held['protective_order_id']) in state.h.tracked_stops and any(
        row['orderId'] == held['protective_order_id'] for row in state.broker.working_stops(*key))


def _arrived_as_it_is(state):
    assert state.h.rows() == [(ORB, ALPHA.conid, 'OPEN', 140.0, None)]
    assert _stops(state) == {(ORB, ALPHA.conid): (140.0, 'Submitted')} and _tracked(state, (ORB, ALPHA.conid))


def _arrived_with_a_fill_unreported(state):
    """The pass ran inside the reporting gap: the account read is complete, lists the OTHER
    instrument and not the one just bought; that entry has filled; and its holding is still
    there - unprotected, since no stop can be planned for a position the broker has not
    reported."""
    assert state.broker.stale_reports == {BRAVO.conid: 0.0}
    assert [row['conId'] for row in state.broker.position_rows()] == [ALPHA.conid]
    assert state.h.intents(kind='OPEN', active=True) == []
    assert "a management pass inside a fill's reporting gap" in state.reached
    assert state.h.rows() == [(ORB, ALPHA.conid, 'OPEN', 140.0, None), (ORB, BRAVO.conid, 'OPEN', 40.0, None)]
    assert state.h.retirements == [] and _stops(state) == {(ORB, ALPHA.conid): (140.0, 'Submitted')}


def _arrived_five_minutes_on(state):
    """The report that trailed has arrived; the stop first sized on the 100 manual shares the
    account was seen to hold has been replaced by one for the whole holding, and is tracked."""
    assert state.broker.stale_reports == {} and state.broker.position(ALPHA.conid) == 240
    assert state.h.rows() == [(ORB, ALPHA.conid, 'OPEN', 140.0, None)]
    assert _stops(state) == {(ORB, ALPHA.conid): (140.0, 'Submitted')} and _tracked(state, (ORB, ALPHA.conid))
    assert len(state.broker.placed(kinds=('stop',))) == 2


def _arrived_sold_elsewhere(state):
    """Both instruments are gone from the account (the manual shares with them) and the executor
    has not looked: both holdings attributed, both tracked stops still working."""
    assert state.broker.position(ALPHA.conid) == state.broker.position(BRAVO.conid) == 0
    assert state.h.rows() == [(ORB, ALPHA.conid, 'OPEN', 140.0, None), (ORB, BRAVO.conid, 'OPEN', 40.0, None)]
    assert _stops(state) == {(ORB, ALPHA.conid): (140.0, 'Submitted'), (ORB, BRAVO.conid): (40.0, 'Submitted')}
    assert _tracked(state, (ORB, ALPHA.conid)) and _tracked(state, (ORB, BRAVO.conid))
    assert state.sold_elsewhere == {(ORB, ALPHA.conid), (ORB, BRAVO.conid)} and state.h.retirements == []


def _arrived_with_the_cancel_refused(state):
    """The executor has looked, asked for the cancel and been refused: the holding is still
    attributed and its tracked stop still working - nothing was retired around it."""
    stop, = state.broker.working_stops(ORB, BRAVO.conid)
    assert state.broker.cancel_calls == [stop['orderId']] and state.broker.faults == {}
    assert state.broker.position(BRAVO.conid) == 0 and state.broker.position(ALPHA.conid) == 0
    assert state.h.rows() == [(ORB, BRAVO.conid, 'OPEN', 40.0, None)] and _tracked(state, (ORB, BRAVO.conid))
    assert state.h.retirements == []


def _arrived_beside_a_foreign_order(state):
    resting, = state.broker.working(kinds=('foreign',))
    assert (resting['conId'], resting['action'], resting['totalQuantity']) == (ALPHA.conid, 'SELL', 247.0)
    assert state.h.rows() == [(ORB, ALPHA.conid, 'OPEN', 140.0, None), (VWAP, ALPHA.conid, 'OPEN', 7.0, None)]
    assert _stops(state) == {(ORB, ALPHA.conid): (140.0, 'Submitted'), (VWAP, ALPHA.conid): (7.0, 'Submitted')}


def _retired_elsewhere(*keys):
    """How a run that started with holdings sold elsewhere must have ended: each retired once,
    as closed elsewhere, by a turn that cancelled its tracked stop first."""
    def ended(state):
        assert [(row['strategy'], row['conid'], row['status'], row['tracked_stop_cancelled'])
                for row in state.h.retirements] == [(*key, 'CLOSED_EXTERNALLY', True) for key in keys]
        assert state.broker.working() == []
    return ended


# scene -> (manual shares of ALPHA, the entries already made, where it arrives, how the run ends).
# The 40 of BRAVO in three of them are the scene's own entry.
DIRECTED = {
    'as it is': (0, [_filled((ORB, ALPHA.conid), 140)], _arrived_as_it_is, None),
    'a fill unreported, managed at once': (0, [_filled((ORB, ALPHA.conid), 140)], _arrived_with_a_fill_unreported, None),
    'five minutes on': (100, [_filled((ORB, ALPHA.conid), 140, lag=True)], _arrived_five_minutes_on, None),
    'sold elsewhere': (100, [_filled((ORB, ALPHA.conid), 140)],
                       _arrived_sold_elsewhere, _retired_elsewhere((ORB, ALPHA.conid), (ORB, BRAVO.conid))),
    'sold elsewhere, the cancel refused': (100, [], _arrived_with_the_cancel_refused,
                                           _retired_elsewhere((ORB, BRAVO.conid))),
    'a foreign order rests': (100, [_filled((ORB, ALPHA.conid), 140), _filled((VWAP, ALPHA.conid), 7)],
                              _arrived_beside_a_foreign_order, None),
}


def test_every_scene_has_a_machine_a_share_of_the_runs_and_a_run_by_hand():
    assert set(DIRECTED) == set(SCENES) == set(MACHINES) == set(SCENE_SHARE)
    runs = {scene: machine.TestCase.settings.max_examples for scene, machine in MACHINES.items()}
    assert all(count >= 10 for count in runs.values()), runs
    assert sum(runs.values()) <= PROFILES[PROFILE]['max_examples'], runs
    if PROFILE == 'default':
        assert runs == {'as it is': 30, 'a fill unreported, managed at once': 20, 'five minutes on': 10,
                        'sold elsewhere': 30, 'sold elsewhere, the cancel refused': 20, 'a foreign order rests': 10}


@pytest.mark.parametrize('scene', sorted(SCENES))
def test_each_scene_arrives_where_it_says_and_the_run_ends_clean(scene):
    manual, entries, arrived, ended = DIRECTED[scene]
    state = MACHINES[scene]()
    try:
        state.an_account(manual=manual, cooldown=0.0, entries=entries)
        state.judged()
        arrived(state)
    except BaseException:
        state.failed = True                         # a run that has failed is not settled as well
        raise
    finally:
        state.teardown()                            # the end of a run: every fault cleared, then M6
    if ended is not None:
        ended(state)


def test_an_exit_deferred_inside_a_reporting_gap_is_not_lost():
    """BUG-121 through this machine's own rules - the run its long profile found, and the one
    M6 used to look away from (``TOLERATE_DEFERRAL_BEHIND_ANOTHER_STRATEGY``). ORB holds 7 of
    ALPHA under its stop. VWAP's entry of 140 fills and its position report trails. VWAP's SELL
    arrives inside that gap: the account is seen to hold 7, every one of them reserved by ORB's
    stop, and the exit is deferred with nothing sent. Then the run ends as every run does -
    reports arrive, faults clear, time passes - and M6 is asked with nothing tolerated: ORB's
    stop is still working, as it must be, and VWAP's exit has gone out all the same."""
    key, other = (VWAP, ALPHA.conid), (ORB, ALPHA.conid)
    state = FromTheAccountAsItIs()
    assert state.TOLERATE_DEFERRAL_BEHIND_ANOTHER_STRATEGY is False
    try:
        state.an_account(manual=0, cooldown=0.0, entries=[_filled(other, 7)])
        state.judged()
        state.the_strategy_buys(key=key, quantity=140, fill='all', lag=True, max_hold=None, adds=0, gap=20)
        state.judged()
        state.the_strategy_sells(key=key, fill='all', gap=5)
        state.judged()
        waiting, = state.h.intents(strategy=VWAP, conid=ALPHA.conid, kind='CLOSE', active=True)
        assert waiting['status'] == 'WAITING', waiting
        assert waiting['payload']['deferred_reason'].endswith('(predicted before cancelling own protection)')
        assert state.broker.stale_reports == {ALPHA.conid: 7.0}, 'premise: the report still trails'
        assert state.broker.placed(owner=VWAP, action='SELL', kinds=('close',)) == [], 'premise: nothing was sent'
        assert state._deferred_behind_another_strategy(key), 'premise: the state the tolerance was written for'
        owners_stop, = state.broker.working_stops(*other)
    except BaseException:
        state.failed = True                         # a run that has failed is not settled as well
        raise
    finally:
        state.teardown()                            # the end of a run: every fault cleared, then M6
    sold, = state.broker.placed(owner=VWAP, action='SELL', kinds=('close',))
    assert (sold['totalQuantity'], sold['status']) == (140, 'Filled')
    assert state.broker.owned_by(*key) == 0 and state.broker.position(ALPHA.conid) == 7
    assert state.broker.working_stops(*other) == [owners_stop] and state.broker.violations == []


# ---------------------------------------------------------------------------
# The judge is not blind: each harm, asked for directly, is recorded.
# ---------------------------------------------------------------------------
# The machine's invariants are only as good as the model's judgement of a
# request. These ask the model broker for each harmful thing BY HAND - no
# executor involved - so a model that silently stopped judging fails here, not
# as a machine that passes whatever the executor does.

def _owned_position(quantity=140):
    """A model broker in which ``orb_alpha`` owns ``quantity`` of ALPHA, bought by its own order."""
    broker = ModelBroker()
    assert _ask_to_enter(broker, quantity, 'entry').is_success()
    assert broker.owned_by(ORB, ALPHA.conid) == broker.position(ALPHA.conid) == quantity
    return broker


def _ask_to_enter(broker, quantity, intent_id):
    proposal_id, _leverage, _snapshot = broker.propose(
        symbol=ALPHA.symbol, action='BUY', quantity=quantity, sec_type='STK', exchange=ALPHA.exchange,
        currency=ALPHA.currency, metadata={'strategy': ORB, 'client_intent_id': intent_id, 'con_id': ALPHA.conid})
    return broker.approve(proposal_id)


def _ask_to_close(broker, quantity, intent_id='close'):
    proposal_id, _leverage, _snapshot = broker.propose(
        symbol=ALPHA.symbol, action='SELL', quantity=quantity, sec_type='STK', exchange=ALPHA.exchange,
        currency=ALPHA.currency, metadata={'strategy': ORB, 'client_intent_id': intent_id, 'con_id': ALPHA.conid})
    return broker.approve(proposal_id)


def _ask_for_a_stop(broker, quantity, intent_id='stop'):
    return broker.place_protective_order(
        symbol=ALPHA.symbol, action='SELL', quantity=quantity, order_type='STP', aux_price=92.0, tif='GTC',
        sec_type='STK', exchange=ALPHA.exchange, currency=ALPHA.currency, con_id=ALPHA.conid, order_ref=ORB,
        client_intent_id=intent_id)


def test_the_model_accepts_what_a_correct_executor_asks_for():
    broker = _owned_position()
    assert _ask_for_a_stop(broker, 140).is_success()
    stop, = broker.working_stops(ORB, ALPHA.conid)
    assert broker.cancel(stop['orderId']).is_success()
    broker.note_exit_request(ORB, ALPHA.conid)
    assert _ask_to_close(broker, 140).is_success()
    assert broker.violations == [] and broker.position(ALPHA.conid) == 0 and broker.owned_by(ORB, ALPHA.conid) == 0


@pytest.mark.parametrize('harm, expected', [
    ('second entry beside a working one', 'M0'), ('entry beside a holding with no add allowed', 'M0'),
    ('sells more than it owns', 'M1'), ('sells the manual shares', 'M1'), ('second close', 'M2'),
    ('same intent submitted twice', 'M2'), ('close beside its own stop', 'M4'), ('stop beside a close', 'M4'),
    ('second stop', 'M4'), ('close nobody asked for', 'M5'), ('close for an entry made after the request', 'M5'),
    ('emergency reduction for more than it owns', 'M1'), ('emergency reduction sent twice', 'M2'),
])
def test_the_model_records_each_harm_when_it_is_asked_for(harm, expected):
    broker = _owned_position()
    broker.note_exit_request(ORB, ALPHA.conid)
    if harm == 'second entry beside a working one':
        broker.adds_allowed[(ORB, ALPHA.conid)] = 5
        broker.fill_next = 0
        _ask_to_enter(broker, 7, 'add-1')
        _ask_to_enter(broker, 7, 'add-2')
    elif harm == 'entry beside a holding with no add allowed':
        _ask_to_enter(broker, 7, 'add-1')
    elif harm == 'sells more than it owns':
        _ask_to_close(broker, 141)
    elif harm == 'sells the manual shares':
        broker.hold_manual(ALPHA.conid, 100)
        _ask_to_close(broker, 240)                  # the account holds 240; the strategy owns 140 of them
    elif harm == 'second close':
        broker.fill_next = 0
        _ask_to_close(broker, 70, 'close-1')
        _ask_to_close(broker, 70, 'close-2')
    elif harm == 'same intent submitted twice':
        broker.fill_next = 0
        _ask_to_close(broker, 70)
        assert not _ask_to_close(broker, 70).is_success()
    elif harm == 'close beside its own stop':
        _ask_for_a_stop(broker, 70)
        _ask_to_close(broker, 70)
    elif harm == 'stop beside a close':
        broker.fill_next = 0
        _ask_to_close(broker, 70)
        _ask_for_a_stop(broker, 70)
    elif harm == 'second stop':
        _ask_for_a_stop(broker, 70, 'stop-1')
        _ask_for_a_stop(broker, 70, 'stop-2')
    elif harm == 'close nobody asked for':
        broker.exit_requests.clear()
        _ask_to_close(broker, 140)
    elif harm == 'close for an entry made after the request':
        broker.clock.advance(60)
        broker.adds_allowed[(ORB, ALPHA.conid)] = 1
        _ask_to_enter(broker, 7, 'add')
        _ask_to_close(broker, 147)
    elif harm == 'emergency reduction for more than it owns':
        broker.hold_manual(ALPHA.conid, 100)
        broker.emergency_close_position(con_id=ALPHA.conid, quantity=200, strategy_name=ORB,
                                        client_intent_id='emergency-1')
    else:
        broker.fill_next = 0
        broker.emergency_close_position(con_id=ALPHA.conid, quantity=140, strategy_name=ORB,
                                        client_intent_id='emergency-1')
        broker.emergency_close_position(con_id=ALPHA.conid, quantity=140, strategy_name=ORB,
                                        client_intent_id='emergency-1')
    assert [violation.split()[0] for violation in broker.violations] == [expected], broker.violations


def test_the_models_account_read_never_shows_more_than_is_held_once_shares_have_been_sold():
    """The model's world, as its docstring states it: a position report can trail an OPENING
    fill; it never trails a reduction. The first version kept showing the report that trailed
    an add after the holding's own stop had sold the position down - 94 shown, 7 held - and
    the long run then reported, as an oversell by the executor, a stop sized on a number
    the model says is never shown (2026-12-11; the executor's clamp was right)."""
    broker = _owned_position(94)
    assert _ask_for_a_stop(broker, 94).is_success()
    broker.adds_allowed[(ORB, ALPHA.conid)] = 1
    broker.report_lag = True
    assert _ask_to_enter(broker, 7, 'add').is_success()
    broker.report_lag = False
    assert broker.position(ALPHA.conid) == 101
    assert [row['position'] for row in broker.position_rows()] == [94], 'premise: the add is not reported yet'
    stop, = broker.working_stops(ORB, ALPHA.conid)

    assert broker.fill(stop['orderId']) == 94       # the stop sells 94 of the 101

    assert broker.position(ALPHA.conid) == 7
    assert [row['position'] for row in broker.position_rows()] == [7]
    assert broker.violations == []


def test_the_models_reduce_only_endpoint_displaces_the_owners_stop_and_sells_no_more_than_the_account_holds():
    """The one place the model follows the trader instead of judging: the executor's emergency
    path is designed to rely on it (it cannot cancel anything with its journal down)."""
    broker = _owned_position()
    _ask_for_a_stop(broker, 140)
    broker.external_sell(ALPHA.conid, 100)          # 40 left in the account
    broker.note_exit_request(ORB, ALPHA.conid)
    reply = broker.emergency_close_position(con_id=ALPHA.conid, quantity=40, strategy_name=ORB,
                                            client_intent_id='emergency-1')
    assert reply.is_success() and broker.working_stops(ORB, ALPHA.conid) == []
    sold, = broker.placed(kinds=('emergency',))
    assert sold['totalQuantity'] == 40 and broker.position(ALPHA.conid) == 0 and broker.violations == []


def test_the_model_reports_an_order_whose_fills_the_trader_lost_track_of_as_the_trader_does():
    """``lose_track_of_fills``: the row is SHOWN with ``fillQuantityKnown`` false and the status
    'Unknown', the broker's own status beside it (the real tracker's shape for it), while the
    order goes on working at the broker - and a fill that completes it is a known quantity
    again. The scenario that pins the executor's UNKNOWN close leans on exactly this."""
    broker = _owned_position()
    broker.note_exit_request(ORB, ALPHA.conid)
    broker.fill_next = 0
    assert _ask_to_close(broker, 140).is_success()
    resting, = broker.working_closes(ORB, ALPHA.conid)
    order_id = resting['orderId']

    broker.lose_track_of_fills(order_id)

    shown, = [row for row in broker.execution_snapshot()['orders'] if row['permId'] == resting['permId']]
    assert (shown['status'], shown['brokerStatus'], shown['fillQuantityKnown']) == ('Unknown', 'Submitted', False)
    assert broker.working_closes(ORB, ALPHA.conid) == [resting], 'the order itself can still execute'
    assert broker.fill(order_id, 40) == 40
    shown, = [row for row in broker.execution_snapshot()['orders'] if row['permId'] == resting['permId']]
    assert (shown['status'], shown['filled'], shown['fillQuantityKnown']) == ('Unknown', 40, False)
    assert broker.fill(order_id) == 100             # the rest: the order is complete
    shown, = [row for row in broker.execution_snapshot()['orders'] if row['permId'] == resting['permId']]
    assert (shown['status'], shown['brokerStatus'], shown['filled'], shown['fillQuantityKnown']) \
        == ('Filled', 'Filled', 140, True)
    assert broker.position(ALPHA.conid) == 0 and broker.violations == []


# ---------------------------------------------------------------------------
# The harness gives the process back as it found it.
# ---------------------------------------------------------------------------
# While it lives a harness changes the PROCESS: the environment, the clock of
# three production modules, the level of the executor's logger. Everything in
# this package runs on that, so one harness that does not give it all back
# changes every test after it in the session - silently.

def _what_a_harness_changes():
    return (auto_executor_module.time, auto_executor_module.dt, execution_intents_module.time,
            execution_queue_module.time, auto_executor_module.logging.level,
            {name: os.environ.get(name) for name in (
                'MMR_AUTO_EXECUTE_DISABLED', 'MMR_PROTECTIVE_STOP_PCT', 'MMR_POSITION_REPORT_GRACE_S',
                'MMR_STALE_BAR_MULTIPLE', 'MMR_EMPTY_BROKER_GRACE_S', 'MMR_AUTO_EXECUTE_LIVE')})


@pytest.mark.parametrize('ending', ['closed', 'never finished building'])
def test_a_harness_gives_the_process_back_as_it_found_it(monkeypatch, ending):
    """``never finished building``: the executor's constructor raises. Nobody holds a harness
    to close, so it has to undo itself - the first version left the model clock installed in
    three production modules for the rest of the session (2026-12-11 review)."""
    monkeypatch.setenv('MMR_PROTECTIVE_STOP_PCT', '3')      # something of the caller's own to give back
    monkeypatch.setenv('MMR_AUTO_EXECUTE_DISABLED', '1')
    made = []

    def recording_mkdtemp(**kwargs):
        made.append(tempfile.mkdtemp(**kwargs))
        return made[-1]

    monkeypatch.setattr(executor_model_broker, 'tempfile', SimpleNamespace(mkdtemp=recording_mkdtemp))
    before = _what_a_harness_changes()

    if ending == 'closed':
        with ExecutorHarness() as harness:
            assert _what_a_harness_changes() != before, 'premise: a living harness does change the process'
            assert os.environ['MMR_PROTECTIVE_STOP_PCT'] == '8' and 'MMR_AUTO_EXECUTE_DISABLED' not in os.environ
            assert auto_executor_module.time is harness.clock
    else:
        def cannot_be_built(self, *args, **kwargs):
            assert auto_executor_module.time is not before[0], 'premise: the model clock was installed by then'
            raise RuntimeError('the executor could not be built')

        monkeypatch.setattr(AutoExecutor, '__init__', cannot_be_built)
        with pytest.raises(RuntimeError, match='the executor could not be built'):
            ExecutorHarness()

    assert _what_a_harness_changes() == before
    assert len(made) == 1 and not os.path.exists(made[0]), 'its temporary stores were left behind'
