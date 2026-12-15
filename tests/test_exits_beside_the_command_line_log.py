"""Exits typed at the command line while the command line keeps its log records (BUG-447).

``main()`` no longer switches logging off for the process: while a command
runs, every record is stopped at the logger it is logged on and the ones at
WARNING or above are written to the command line's own file. ``main()`` is the
door every operator command passes - `close`, `sell`, `protect` among them - and
this system's first rule is that an exit is never refusable. Nothing in the
change decides anything about an order; this file MEASURES that, in the states
the change is about:

* ``logged``: the SDK logs a warning and an error while the exit is being placed
  (what the close path does when it cannot ask the strategy service who holds
  the instrument) - the records the command line now keeps;
* ``nowhere``: the same, and the command line's file cannot be written (the
  log directory is a file) - the records are dropped, as all were;
* ``late``: a logger and a handler appear in the middle of the command (a
  vendor client imported inside a handler), and are logged on.

Per exit and state: every order as it crossed the IB adapter, every cancel and
every close handed to a strategy's executor - the observation of
tests/test_exits_under_the_role_gate.py, whose scenarios (written down there,
order by order, from the tree before the role gate changed) are reused: a plain
close, a partial close, the cover of a short, a close beside a working stop
(displaced), a close beside a strategy's stop (deferred, the stop left
working), a close of a strategy's holding (handed to its executor), a partial
close typed as a sell, a sell through zero (the reduction, then the opening
half), protect, and a strategy's own close placed by its executor.

HOW TO REPEAT IT. The file passes on the tree before the change and on the tree
with it (``AFTER``), holding both to the same orders. What differs is only
where the records went, which is asserted for the tree that has the change.
"""
from __future__ import annotations

import logging
import sys

import pytest

import test_exits_under_the_role_gate as exits
import trader.mmr_cli as cli
from agent_surface_harness import no_role_from_the_shell, nothing_leaves_the_process  # noqa: F401 (fixtures)
from trader.common import logging_helper

# Does the tree under test have the change? (The function is the one the change adds.)
AFTER = hasattr(logging_helper, 'command_line_logging')

EXITS = [
    'a plain close',
    'a partial close',
    'the cover of a short',
    'a close beside a working stop of the operator\'s - the stop is displaced',
    'a close beside a strategy\'s stop - deferred, the stop left working',
    'a close of a strategy\'s holding - handed to its executor',
    'a partial close typed as a sell',
    'a sell through zero - the reduction, then the opening half',
    'protect beside a working stop - the stop is replaced',
    'a strategy\'s close, placed by its executor in a process that has a role',
]
STATES = ['logged', 'nowhere', 'late']


def _in_the_state(state, tmp_path, monkeypatch):
    """Arrange the state and have the command log inside it: around the real
    dispatcher, so the records are logged where the SDK logs its own - after
    main() has set logging up for the command and before it hands it back."""
    log_dir = tmp_path / 'logs'
    if state == 'nowhere':
        log_dir.write_text('')                                   # a file where the directory should be
    else:
        log_dir.mkdir()
    monkeypatch.setattr(logging_helper, 'MMR_LOG_DIR', str(log_dir))
    real_dispatch = cli.dispatch

    def dispatch(mmr, args):
        sdk_log = logging.getLogger('trader.sdk')
        sdk_log.warning('close: could not ask strategy_service who holds the instrument; closing directly')
        vendor, on_stdout = logging.getLogger('a_vendor_client_imported_inside_a_handler'), None
        if state == 'late':
            on_stdout = logging.StreamHandler(sys.stdout)
            vendor.addHandler(on_stdout)
            vendor.error('a vendor line')
        try:
            return real_dispatch(mmr, args)
        finally:
            sdk_log.error('logged while the exit was on its way')
            if on_stdout is not None:
                vendor.removeHandler(on_stdout)

    monkeypatch.setattr(cli, 'dispatch', dispatch)
    return log_dir


@pytest.mark.parametrize('state', STATES)
@pytest.mark.parametrize('name', EXITS)
def test_what_reaches_the_broker_is_what_it_was(name, state, tmp_path, monkeypatch, capsys):
    case = exits.SCENARIOS[name]
    log_dir = _in_the_state(state, tmp_path, monkeypatch)

    observed = exits._observe(name, None, tmp_path, monkeypatch)

    assert observed == exits._expected(case, None)
    assert observed['refused'] is False
    if not AFTER or case.typed is None:
        return                                # the base tree; or no command was typed (the executor's own order)
    kept = log_dir / 'cli.log'
    if state == 'nowhere':
        assert log_dir.read_text() == ''
        return
    lines = kept.read_text(encoding='utf8').splitlines()
    assert any('could not ask strategy_service' in line and f'[mmr {case.typed[0]} pid=' in line for line in lines)
    assert any('logged while the exit was on its way' in line and '::ERROR::' in line for line in lines)
    assert ('a vendor line' in kept.read_text(encoding='utf8')) is (state == 'late')


def test_the_five_kinds_of_exit_are_among_them():
    """A plain close, a partial close, an exit beside a working stop, the
    reduction half of a position-crossing order, a strategy's close."""
    sent = {name: exits.SCENARIOS[name] for name in EXITS}
    assert sent['a plain close'].sent == [exits.MKT('AUDIT', 'SELL', 100)]
    assert sent['a partial close'].sent == [exits.MKT('AUDIT', 'SELL', 40)]
    assert sent['a close beside a working stop of the operator\'s - the stop is displaced'].cancels == [1]
    assert sent['a sell through zero - the reduction, then the opening half'].sent[0] == exits.MKT('AUDIT', 'SELL', 100)
    assert sent['a close of a strategy\'s holding - handed to its executor'].handed == [('orb_audit', 100)]
    assert sent['a strategy\'s close, placed by its executor in a process that has a role'].sent[-1] == exits.MKT(
        'AUDIT', 'SELL', 100, 'orb_audit')
