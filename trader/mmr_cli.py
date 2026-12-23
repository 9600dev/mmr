"""MMR CLI + interactive REPL.

Usage::

    # One-shot commands
    python -m trader.mmr_cli portfolio
    python -m trader.mmr_cli buy AMD --market --quantity 10

    # Interactive REPL (no args)
    python -m trader.mmr_cli
"""

if __name__ == '__main__':
    # Run as a program on the host of a Docker install, a command that reads
    # the database is the container's: hand it over BEFORE the imports below
    # (0.6 s of pandas, ib_async and the SDK that the container loads again).
    # Returns, and this module goes on as it always did, in every case that is
    # not plainly that one (trader/cli_front.py says which).
    from trader.cli_front import hand_over_if_plain as _hand_over_if_plain, wide_unless_stated as _wide_unless_stated
    _wide_unless_stated()
    _hand_over_if_plain()

from pathlib import Path
from rich.console import Console, Group
from rich.columns import Columns
from rich.live import Live
from rich.pager import Pager as _RichPager
from rich.panel import Panel
from rich.table import Table
from rich.text import Text
from rich.markup import escape
from trader.sdk import MMR, figure_in_full, resize_bound_refusal
from typing import Any, Dict, List, NamedTuple, Optional, Set, Tuple

import argparse
import asyncio
import json
import logging
import math
import numbers
import os
import pathlib
import collections
import shlex
import sys
import time

class _ExitAwareConsole(Console):
    """Console whose red error lines also set the process exit code.

    Handlers report failures in text mode as ``console.print('[red]...')``;
    recording that here gives every one of them a non-zero exit status
    without touching each call site. Tables (where red marks a negative
    number) are renderables, not strings, so they are unaffected.
    """

    def print(self, *objects, **kwargs):  # type: ignore[override]
        if objects and isinstance(objects[0], str):
            head = objects[0].lstrip()
            if head.startswith(('[red]', '[bold red]', '[red bold]')):
                _set_exit_code(1)
            if _json_mode:
                # Kept for a command that ends without a JSON document of
                # its own (main(), _json_document_owed).
                _console_said.append(_markup_as_text(objects[0]))
        return super().print(*objects, **kwargs)

    def on_broken_pipe(self) -> None:
        """A write found the output stream closed (the reader of the pipe is gone).

        Everywhere but in one place this ends the command, as Rich's own method
        does and as it always did: status 1, at the write. The one place is
        `close-all-positions` past its confirmation (the owner's decision 5a of
        2026-12-13: "close-all no longer dies at the helper's timeout"). There
        the working orders - the stops - are cancelled first and the closes go
        out one after another, so a command that ended at its next write left
        every position after that write open and unprotected: an agent helper
        that stopped waiting and ended its `docker exec`, a `| head`. With
        ``_finish_despite_closed_output`` set, the console goes quiet, the exit
        status is 1 and the command goes on to its last close - and ENDS there,
        as it would have ended here (``_closed_output_was_met``): the console
        stays quiet and stdout points at devnull from now on, so no later
        write of this process can fail, and a REPL session that went on would
        run its next commands with nobody able to see what they do."""
        global _closed_output_was_met
        _set_exit_code(1)
        if not _finish_despite_closed_output:
            super().on_broken_pipe()             # quiet, stdout to devnull, SystemExit(1): as it was
            return
        _closed_output_was_met = True
        self.quiet = True
        try:
            # What Rich does before it exits, so that the interpreter's own
            # flush at the end of the process does not fail a second time.
            devnull = os.open(os.devnull, os.O_WRONLY)
            os.dup2(devnull, sys.stdout.fileno())
            os.close(devnull)
        except (OSError, ValueError, AttributeError):
            pass                                 # a stream with no descriptor: quiet is enough


console = _ExitAwareConsole()

# True only while `close-all-positions` is between its confirmation and its
# last close: see _ExitAwareConsole.on_broken_pipe. Set by the handler, put
# back by _closed_output_ends_nothing_after_consent whatever the handler did -
# the next command of a REPL session ends at a closed stream like every other.
_finish_despite_closed_output = False
# True when a write of that liquidation found its stream closed and the command
# went on: once the handler has returned, the process ends as Rich would have
# ended it at that write (SystemExit(1)) - only later, after the last close.
_closed_output_was_met = False

# Module-level flag set per dispatch() call
_json_mode = False

# What the console was told while a --json command ran, as plain text, in
# order. In --json mode the console writes to standard error; when a command
# ends having written NOTHING to standard output - a handler that reports a
# failure, or "nothing found", only as a console line - these words are the
# one document it owes (main()).
# Bounded: a command that streams (`--json listen`) speaks to the console for
# as long as it runs. The LAST lines are the ones a failure ends with.
_CONSOLE_SAID_KEPT = 200
_console_said: collections.deque = collections.deque(maxlen=_CONSOLE_SAID_KEPT)


def _markup_as_text(markup: str) -> str:
    """A console line without its markup, on one line; the line as it is when
    it cannot be read as markup. Nothing here raises."""
    try:
        from rich.text import Text
        return ' '.join(Text.from_markup(markup).plain.split())
    except Exception:
        return ' '.join(str(markup).split())


class _StdoutWatch:
    """Standard output, for the length of one --json command: it remembers
    whether anything but whitespace was written to it."""

    def __init__(self, stream):
        self.stream = stream
        self.wrote = False

    def write(self, text):
        if isinstance(text, str) and text.strip():
            self.wrote = True
        return self.stream.write(text)

    def __getattr__(self, name):
        return getattr(self.stream, name)


def _json_document_owed(wrote: bool) -> None:
    """`--json` promises one document on standard output. A command that
    ends having written none, and that said something on the console, is
    answered with those words: ``{"success": <the exit status is 0>,
    "message": ...}``.

    Found 2026-12-21: `mmr --json options chain NOPE` and `mmr --json universe
    remove nope BHP` printed nothing on standard output and exited 0, and a
    handler that reports a failure as a red console line exited 1 with
    standard output empty - a caller that parses the reply had nothing to
    parse. A command that wrote anything of its own is left exactly as it
    was, and one that said nothing at all still prints nothing."""
    if wrote or not _console_said:
        return
    print(_json_dumps({'success': not _exit_code, 'message': '\n'.join(line for line in _console_said if line)}))
# Process exit code for one-shot invocations. Any failure the CLI reports
# (print_status(success=False), a JSON failure payload, a red error line)
# sets it, and main() exits with it — so `mmr ...` callers (the LLM loop,
# cron, scripts) can detect failure from the exit status, not by parsing.
_exit_code = 0
# What the last command the REPL handed to the container ended with.
_container_status = 0


def _set_exit_code(code: int = 1) -> None:
    global _exit_code
    if code and not _exit_code:
        _exit_code = code


def _normalize_failure(payload):
    """Failure payloads share one contract: ``success: false`` + ``message``.

    Historically three shapes existed ({success,message}, {success,error},
    {error: true, message}); keep every original key and add the missing ones.
    Also records the failure in the process exit code.
    """
    if not isinstance(payload, dict):
        return payload
    failed = payload.get('success') is False or payload.get('error') is True
    if not failed:
        return payload
    _set_exit_code(1)
    out = dict(payload)
    out['success'] = False
    if not out.get('message'):
        err = out.get('error')
        out['message'] = err if isinstance(err, str) and err else 'failed'
    return out


# ------------------------------------------------------------------
# Output helpers
# ------------------------------------------------------------------

def _json_dumps(payload) -> str:
    """json.dumps, but emitting RFC-8259 JSON.

    Python's json module writes bare NaN / Infinity / -Infinity by default,
    which is NOT valid JSON: jq, Go, Rust and JavaScript's JSON.parse all
    reject it. `mmr --json` is the machine-readable interface the LLM trading
    loop consumes, so it must parse everywhere. Found 2026-07-27 by proposing
    an order with a NaN quantity and watching the output become unparseable.
    Non-finite floats become null, which every parser accepts and which is the
    honest encoding of "not a number".
    """
    import math
    from decimal import Decimal

    def _clean(o):
        if isinstance(o, float):
            return o if math.isfinite(o) else None
        if isinstance(o, Decimal):
            # ib_async 3 holds order / position / execution numbers as
            # Decimal. They are converted where they are read, but one that
            # reaches here must still leave as a JSON NUMBER: `default=str`
            # below would write "11" where every reader expects 11.0.
            return float(o) if o.is_finite() else None
        if isinstance(o, dict):
            return {k: _clean(v) for k, v in o.items()}
        if isinstance(o, (list, tuple)):
            return [_clean(v) for v in o]
        return o

    return json.dumps(_clean(_normalize_failure(payload)), default=str, allow_nan=False)


class _Markup(str):
    """Console markup handed to a table helper ON PURPOSE (a coloured cell).

    ``print_df``, ``print_dict`` and ``print_list`` draw every other value as
    text; a caller that wants a cell coloured says so by wrapping it."""


def _cell(value, emoji=None):
    """``value`` as a table cell that is TEXT: nothing in it is console markup.

    A table cell is read as markup like any printed line, so a value the
    command line did not write - a proposal's group, a refusal, a symbol -
    lost every "[lower-case ...]" part and raised MarkupError on a "[/...]".
    Drawn exactly as a plain string cell was (emoji codes, the column's style,
    justification and wrapping), minus the markup. ``None`` (an empty cell),
    a ``_Markup`` and anything the console draws itself (a ``Text``) pass
    through unchanged.

    ``emoji=False`` also leaves a word between two colons that names an emoji
    (":x:", ":100:", the ":b:" of "a:b:c") as it is, where the console's
    default replaces it by the emoji: for a proposal's stored text.
    """
    if value is None or isinstance(value, _Markup) or hasattr(value, '__rich_console__'):
        return value
    return console.render_str(str(value), markup=False, highlight=False, emoji=emoji)


def _decimal_text(val: float) -> str:
    """A number of a table: two decimals, and more where two would hide it - a price of
    0.0034 read 0.00, and its change of 0.0011 as +0.00."""
    if not 0 < abs(val) < 0.1:
        return f'{val:,.2f}'
    text = f'{val:.{min(12, 2 - math.floor(math.log10(abs(val))))}f}'.rstrip('0')
    return text if len(text.partition('.')[2]) >= 2 else f'{val:.2f}'


class _LessPager(_RichPager):
    """Long output through ``less``, or straight to the terminal when there is none.

    Rich asks ``pydoc`` for a pager. In the container, which had no ``less``, pydoc tries
    ``more`` on an empty file to see whether it works, and that ``more`` waits for a key:
    every long table began with a bare ``--More--(END)``. ``-F`` prints what fits on one
    screen and returns, ``-R`` keeps the colours, ``-X`` leaves the text on the screen."""

    def show(self, content: str) -> None:
        import shutil
        import subprocess
        less = shutil.which('less')
        if less is None or not (sys.stdin.isatty() and sys.stdout.isatty()):
            sys.stdout.write(content)
            sys.stdout.flush()
            return
        try:
            subprocess.run([less, '-FRX'], input=content.encode('utf-8', 'replace'))
        except KeyboardInterrupt:
            pass


def _helper_cell(value):
    """A cell of ``print_df`` / ``print_dict`` / ``print_list``: ``str(value)``
    drawn as text, unless the caller marked it as markup (``_Markup``)."""
    return value if isinstance(value, _Markup) else _cell(str(value))


def _frame_json(df, title, notes=None):
    document = {"data": [], "title": title}
    if df is not None and not df.empty:
        document["data"] = json.loads(df.to_json(orient='records', date_format='iso'))
    if notes:
        document["notes"] = [str(note) for note in notes]
    return _json_dumps(document)


def _give_figures_their_width(table, width: int) -> bool:
    """Take what a table is too wide by from its long texts, not from every
    column alike: that took a narrow column whole. `mmr risk` on a terminal of 80
    printed each limit without its value. A text of up to three lines wraps, a
    longer one is cut as before. Nothing changes for a table that fits. False for
    one that has no text long enough to give way: drawn, it would cut its figures."""
    from rich.text import Text

    def drawn(cell) -> Text:
        return cell if isinstance(cell, Text) else Text.from_markup(str(cell))
    natural = [max(drawn(cell).cell_len for cell in (column.header, *column.cells)) for column in table.columns]
    room = width - 3 * len(natural) - 1
    if sum(natural) <= room:
        return True
    texts = sorted((size, at) for at, size in enumerate(natural)
                   if size > 14 and table.columns[at].justify != 'right')
    left = room - (sum(natural) - sum(size for size, _ in texts))
    if not texts or left < 8 * len(texts):
        return False
    for done, (size, at) in enumerate(texts):
        share = min(size, left // (len(texts) - done))
        left -= share
        column = table.columns[at]
        column.width, column.ratio, column.min_width = share, None, None
        column.no_wrap, column.overflow = False, 'fold'
        for row, cell in enumerate(column._cells):
            text = drawn(cell)
            if text.cell_len > 3 * share:
                text = text.copy()
                text.truncate(3 * share, overflow='ellipsis')
                column._cells[row] = text
    for at, size in enumerate(natural):
        if all(at != other for _, other in texts):
            table.columns[at].min_width = size
    return True


def _rows_as_text(table, width: int) -> list:
    """The rows of a table that has no room, as `name value` pairs and nothing cut:
    `mmr positions` on a terminal of 80 read "831...." and a quote "13..."."""
    from rich.text import Text
    said = [Text(str(table.title), style='bold')] if table.title else []
    for at in range(table.row_count):
        line, begun = Text(), False
        for column in table.columns:
            cell = column._cells[at]
            pair = Text.assemble((f'{column.header} ', 'dim'), cell if isinstance(cell, Text) else Text.from_markup(str(cell)))
            if begun and line.cell_len + 2 + pair.cell_len > width:
                said.append(line)
                line = Text('  ')
            elif begun:
                line.append('  ')
            line.append_text(pair)
            begun = True
        said.append(line)
    return said


def print_df(df, title=None, notes=None):
    """Render a pandas DataFrame as a rich table (or JSON if _json_mode).

    ``notes``: lines the command has to say about the rows (`mmr portfolio`:
    which rows the positions read does not report). In JSON they are the
    additive key ``notes`` of the one document, present only when there is
    something to say; on the screen they are printed under the table, as text.
    """
    if _json_mode:
        print(_frame_json(df, title, notes))
        return

    if df is None or df.empty:
        console.print("[dim]No data[/dim]")
        return

    # Columns that benefit from wrapping (long text)
    wrap_cols = {'reasoning', 'thesis', 'rejection_reason'}

    # Stretched over a terminal; in a file, a pipe or an agent's hands that is padding.
    table = Table(title=title, show_lines=False, expand=console.is_terminal)
    for col in df.columns:
        # ('%': the portfolio's Return % holds "n/a" beside its numbers for a
        # contract with a multiplier, and stays a column of numbers on screen)
        justify = 'right' if df[col].dtype in ('float64', 'int64', 'float32', 'int32') or str(col) == '%' else 'left'
        if col in wrap_cols:
            table.add_column(str(col), justify=justify, no_wrap=False, ratio=2, min_width=20)
        else:
            table.add_column(str(col), justify=justify, no_wrap=True)

    # Columns that show signed, colored values
    _signed_cols = {'unrealizedPNL', 'realizedPNL', 'dailyPNL', 'change', 'pnl'}
    _pct_cols = {'%', 'change_pct'}

    for _, row in df.iterrows():
        cells = []
        for col in df.columns:
            val = row[col]
            if isinstance(val, float):
                if val != val:  # NaN
                    cells.append('[dim]-[/dim]')
                elif col in _signed_cols:
                    color = 'green' if val >= 0 else 'red'
                    sign = '+' if val > 0 else ''
                    cells.append(f'[{color}]{sign}{escape(_decimal_text(val))}[/{color}]')
                elif col in _pct_cols:
                    color = 'green' if val >= 0 else 'red'
                    sign = '+' if val > 0 else ''
                    cells.append(f'[{color}]{sign}{val:.2f}%[/{color}]')
                elif col == 'volume':
                    cells.append(f'{val:,.0f}')
                else:
                    cells.append(_decimal_text(val))
            elif col == 'volume' and isinstance(val, numbers.Integral):
                cells.append(f'{int(val):,}')
            else:
                cells.append('[dim]-[/dim]' if val is None or type(val).__name__ == 'NaTType' else _helper_cell(val))
        table.add_row(*cells)
    fits = _give_figures_their_width(table, console.width)
    lines = [] if fits else _rows_as_text(table, console.width)

    # Use pager for tall output (more rows than terminal height)
    import shutil
    term_height = shutil.get_terminal_size().lines
    if not fits:
        table = Group(*lines)
    if (len(df) if fits else len(lines)) > term_height - 6:
        with console.pager(pager=_LessPager(), styles=True):
            console.print(table)
    else:
        console.print(table)
    for note in notes or ():
        _print_words(note, 'yellow')


def print_dict(d, title=None):
    """Render a dict as a two-column rich table (or JSON if _json_mode)."""
    if _json_mode:
        print(_json_dumps({"data": d if d else {}, "title": title}))
        return

    if not d:
        console.print("[dim]No data[/dim]")
        return

    table = Table(title=title, show_header=False)
    table.add_column("Key", style="bold")
    table.add_column("Value")
    for k, v in d.items():
        table.add_row(_helper_cell(k), '[dim]-[/dim]' if isinstance(v, float) and v != v else _helper_cell(v))
    console.print(table)


def _print_portfolio_snapshot(snapshot: dict) -> None:
    """`portfolio-snapshot`: the document under --json; for people its figures, then the
    movers as a table (they were one cell holding the text of a Python list)."""
    import pandas as pd
    if _json_mode or not snapshot:
        print_dict(snapshot, title='Portfolio Snapshot')
        return
    figures = {k: v for k, v in snapshot.items() if k not in ('movers', 'warnings')}
    if figures.get('exposure_pct') is not None:
        figures['exposure_pct'] = f'{figures["exposure_pct"]:.2%}'
    print_dict(figures, title='Portfolio Snapshot')
    movers = pd.DataFrame(snapshot.get('movers') or [])
    if not movers.empty:
        movers['change_pct'] = pd.to_numeric(movers['change_pct'], errors='coerce') * 100      # a fraction in the document
        print_df(movers, title='Biggest moves today (in each position\'s own currency)')
    for warning in snapshot.get('warnings') or ():
        _print_words(f'Warning: {warning}', 'yellow')


def _print_portfolio_diff(diff: dict) -> None:
    """`portfolio-diff`: the document under --json; for people one table for each kind of change."""
    import pandas as pd
    if _json_mode or not diff:
        print_dict(diff, title='Portfolio Diff')
        return
    kinds = [kind for kind in ('changed', 'new', 'removed') if kind in diff]
    figures = {kind: len(diff[kind] or []) for kind in kinds}
    figures.update({k: v for k, v in diff.items() if k not in kinds})
    print_dict(figures, title='Portfolio Diff')
    if diff.get('new') and not diff.get('prev_timestamp'):
        console.print('[dim]No earlier snapshot to compare with: every position is new.[/dim]')
    for kind in kinds:
        if diff[kind]:
            print_df(pd.DataFrame(diff[kind]), title=kind.capitalize())


def _position_return_pct(df):
    """The Return % column of `portfolio` and `watch`: each position's own return.

    ``(mktPrice - avgCost) / avgCost * 100`` rounded to 2, with the sign turned
    for a row whose ``position`` is negative: a short sold at 100 and marked at
    90 has made 10%, and until 2026-12 it was shown as -10.00% beside an
    unrealized gain of +1,000 (the expression never looked at the side).

    Only a position that READS as a negative number turns the sign
    (``pd.to_numeric(..., errors='coerce')``). A missing, NaN or non-numeric
    position keeps the figure it always had; so does every row of a frame
    that has no ``position`` column, or one that cannot be read as numbers at
    all; and reading the position cannot raise. Only the sign is ever turned,
    never the size of the figure, and a short at its cost shows 0.00, never
    -0.00.

    The figure is given for rows whose cost and price are in one unit: stock
    and forex. For an option or a future IB's average cost includes the
    multiplier and the market price does not, so the expression read about
    -99% for every such position bought and about +99% for every one written
    (BUG-405). Such a row (``_return_not_shown``) has NO figure - NaN here,
    null in ``--json``, "n/a" on the screen - until the unit of IB's average
    cost for a derivative has been measured and the figure can be computed on
    one unit. A frame that carries neither ``secType`` nor ``multiplier`` is
    read as it always was.
    """
    import pandas as pd

    pct = ((df['mktPrice'] - df['avgCost']) / df['avgCost'] * 100).round(2)
    try:
        short = (pd.to_numeric(df['position'], errors='coerce') < 0).fillna(False).to_numpy(dtype=bool)
        pct = pct.where(~short, 0 - pct)        # 0 - x, not -x: a short at its cost shows 0.00
    except Exception:       # no position column, or one no number can be read from: no row is known to be short
        pass
    not_shown = _return_not_shown(df)
    if any(not_shown):
        pct = pct.where([not row for row in not_shown])
    return pct


def _cost_is_per_contract(multiplier, sec_type) -> bool:
    """Whether a holding's cost and price are in different units, from what its
    contract states.

    IB reports the average cost of a contract with a multiplier per CONTRACT
    and its market price per UNIT. A multiplier that is stated and is not the
    number one says so ('100', '50' - and also text that is no number, zero
    or a negative: a multiplier that cannot be read as one is not one, the
    rule of ``auto_executor._multiplier_other_than_one``). A contract that
    states none is one unit - a stock, a forex pair - unless it is an option
    or a future, whose size is then not known to be one (the rule of
    ``TradeExecutioner._multiplier``).
    """
    blank = multiplier is None or (isinstance(multiplier, float) and multiplier != multiplier)
    text = '' if blank else str(multiplier).strip()
    if not text:
        return str(sec_type or '').strip().upper() in ('OPT', 'FUT', 'FOP')
    try:
        return float(text) != 1.0
    except ValueError:
        return True


def _return_not_shown(df) -> list:
    """Per row of a portfolio frame: True when no Return % can be read off its
    cost and price (``_cost_is_per_contract``).

    Reads the columns ``multiplier`` and ``secType`` the SDK's frame carries.
    A frame with neither, or one whose columns cannot be read row by row,
    marks no row: reading them cannot raise - the column is display, and an
    exception here would cost the operator the whole `portfolio` and end
    `watch`.
    """
    rows = 0 if df is None else len(df)
    try:
        columns = []
        for name in ('multiplier', 'secType'):
            column = df[name] if name in df.columns else None
            cells = [None] * rows if column is None else list(column) if getattr(column, 'ndim', 0) == 1 else None
            if cells is None or len(cells) != rows:
                return [False] * rows
            columns.append(cells)
        return [_cost_is_per_contract(multiplier, kind) for multiplier, kind in zip(*columns)]
    except Exception:
        return [False] * rows


def _return_notes(df) -> list:
    """The line `portfolio` and `watch` print when a row has no Return %."""
    if df is None or df.empty or '%' not in df.columns:
        return []
    rows = sum(_return_not_shown(df))
    if not rows:
        return []
    return [f'Return % is n/a for {rows} row{"" if rows == 1 else "s"}: a contract with a multiplier (an option, a '
            f'future). IB reports its cost per contract and its price per unit, and the two give no return.']


def _mark_unconfirmed_rows(mmr, df) -> list:
    """`mmr portfolio`: mark the rows the positions read does not report (BUG-295).

    The portfolio summary is answered from trader_service's memory when IB's
    portfolio list is empty: shares sold while MMR was not listening, and
    another account's rows, were shown exactly like holdings. Asks the SDK
    which rows of ``df`` the server's positions read does not report
    (``MMR.unconfirmed_portfolio_rows``: the raw read, which leaves the
    prompt's row numbers alone) and writes the answer into ``df`` as the
    column ``unconfirmed`` - a key of every row in ``--json``.

    Returns the lines to print (``notes``): one when a row is marked, saying
    that ``mmr positions`` is what the server judges an order against; one
    when the positions could not be read, in which case NO row is marked and
    ``df`` gets no column. No row is ever left out, and nothing is sent.
    """
    if df is None or df.empty or 'account' not in df.columns or 'conId' not in df.columns:
        return []
    try:
        marks = mmr.unconfirmed_portfolio_rows(df)
        if not isinstance(marks, list) or len(marks) != len(df) or not all(type(mark) is bool for mark in marks):
            raise TypeError('the positions read gave no answer for each row')
    except Exception as ex:
        return [f'The positions could not be read ({type(ex).__name__}: {ex}), so no row is marked: any row '
                f'here can be one the broker does not confirm. `mmr positions` is what the server judges an '
                f'order against.']
    df['unconfirmed'] = marks
    marked = sum(marks)
    if not marked:
        return []
    return [f'{marked} row{"" if marked == 1 else "s"} marked "not confirmed": the positions read does not report '
            f'{"it" if marked == 1 else "them"} for the trading account (remembered from before - sold while MMR '
            f'was not listening, perhaps - or another account\'s). `mmr positions` is what the server judges an '
            f'order against.']


def _is_marked(value) -> bool:
    """Whether a cell of the column ``unconfirmed`` is a True: the mark, and
    nothing that merely reads as true (a missing cell is NaN, and NaN does)."""
    import numpy as np
    return isinstance(value, (bool, np.bool_)) and bool(value)


def _portfolio_table_frame(df):
    """The frame `mmr portfolio --table` draws: ``df`` with its marks as words.

    The column ``unconfirmed`` is drawn only when a row is marked ("not
    confirmed" on that row, nothing on the others), and the Return % of a
    row that has none (``_return_not_shown``) is drawn as "n/a": a table with
    nothing to mark is the table it always was. ``df`` itself - what
    ``--json`` prints - is not changed.
    """
    if df is None or df.empty:
        return df
    # The kind of holding and the multiplier are what "n/a" is decided from;
    # the table keeps the columns it had.
    shown = df.drop(columns=[name for name in ('unconfirmed', 'secType', 'multiplier') if name in df.columns])
    not_shown = _return_not_shown(df)
    if '%' in shown.columns and any(not_shown):
        shown['%'] = ['n/a' if no_figure else figure for no_figure, figure in zip(not_shown, shown['%'])]
    if 'unconfirmed' in df.columns:
        marks = [_is_marked(mark) for mark in df['unconfirmed']]
        if any(marks):
            shown['unconfirmed'] = ['not confirmed' if mark else '' for mark in marks]
    return shown


def _build_portfolio_cards(df, title='Portfolio', account_summary=None, notes=None):
    """Build a renderable Group of portfolio cards from a DataFrame.

    A row whose ``unconfirmed`` is True (`mmr portfolio`: the positions read
    does not report it) says so on its card; a row with no Return %
    (``_return_not_shown``) shows "n/a"; ``notes`` are printed under the
    cards, as text.

    The totals above the cards are stated per currency (2026-12, BUG-58): one
    line for each currency of the book, Daily P&L and Unrealized over that
    currency's positions only, and Positions as the market value of the long
    positions and, apart from it, of the short ones - a side with no position
    is not printed. `$` is printed for USD only; any other currency is named.
    Nothing is converted. A book that is all USD and all long prints the one
    line it always did. (A USD long, an AUD long and a USD short used to
    print `Positions: $ 0.00`: USD plus AUD, long plus short.)
    """
    from rich.console import Group
    import math
    from trader.data.currency_totals import UNKNOWN, BookRow, book_totals, currency_code

    if df is None or df.empty:
        return Text('No positions', style='dim')

    def _fmt(v, decimals=2):
        if isinstance(v, float) and (math.isnan(v) or v != v):
            return '-'
        return f'{v:,.{decimals}f}'

    panels = []
    book = []

    def _counted(v):
        return float(v) if isinstance(v, (int, float)) and v == v else 0.0

    # Sort by symbol for stable ordering
    if 'symbol' in df.columns:
        df = df.sort_values('symbol', key=lambda s: s.str.upper()).reset_index(drop=True)

    not_shown = _return_not_shown(df)       # after the sort: one answer per card, in the cards' order

    for index, (_, row) in enumerate(df.iterrows()):
        symbol = row.get('symbol', '?')
        position = row.get('position', 0)
        mkt_price = row.get('mktPrice', 0)
        avg_cost = row.get('avgCost', 0)
        mkt_value = row.get('marketValue', 0)
        unrealized = row.get('unrealizedPNL', 0)
        daily = row.get('dailyPNL', 0)
        pct = row.get('%', 0)
        con_id = row.get('conId', '')

        book.append(BookRow(currency_code(row.get('currency', '')), _counted(daily),
                            _counted(unrealized), _counted(mkt_value)))

        pnl_color = 'green' if unrealized >= 0 else 'red'
        daily_color = 'green' if daily >= 0 else 'red'
        pct_sign = '+' if pct > 0 else ''

        lines = Text()
        lines.append(f'  Qty: {_fmt(position, 0):>10}', style='bold')
        lines.append(f'  Price: {_fmt(mkt_price):>9}\n')
        lines.append(f'  Avg: {_fmt(avg_cost):>10}')
        lines.append(f'  Value: {_fmt(mkt_value):>9}\n')
        lines.append(f'  P&L: ')
        lines.append(f'{_fmt(unrealized):>10}', style=pnl_color)
        lines.append(f'  Daily: ')
        lines.append(f'{_fmt(daily):>9}', style=daily_color)
        lines.append(f'\n  Return: ')
        if not_shown[index]:
            lines.append('n/a', style='dim')    # cost per contract, price per unit: no return to read off them
        else:
            lines.append(f'{pct_sign}{_fmt(pct)}%', style=pnl_color)
        lines.append(f'    cId: {con_id}', style='dim')
        if _is_marked(row.get('unconfirmed')):
            lines.append('\n  not confirmed by the positions read', style='yellow')

        border_color = 'green' if unrealized >= 0 else 'red'
        panel = Panel(lines, title=f'[bold]{escape(str(symbol))}[/bold]', border_style=border_color, width=40)
        panels.append(panel)

    # Summary header (shown above cards so it's always visible)
    header = Text()

    if account_summary:
        cash = account_summary.get('cash', '')
        available = account_summary.get('available', '')
        net_liq = account_summary.get('net_liq', '')
        if cash or available or net_liq:
            header.append('  Cash:       ')
            header.append(f'{cash:>12}', style='bold')
            header.append(f'   Available:  ')
            header.append(f'{available:>12}')
            header.append(f'   Net Liq:   {net_liq:>12}')
            header.append('\n')

    # One line per currency; no amount of one currency is added to another's.
    totals = book_totals(book)
    # The one line the header always printed: a book that is all USD and all long.
    as_before = len(totals) == 1 and totals[0].currency == 'USD' and totals[0].short_value is None
    heading = max(len(line.currency) for line in totals)
    for number, line in enumerate(totals):
        if number:
            header.append('\n')
        daily_color = 'green' if line.daily >= 0 else 'red'
        daily_sign = '+' if line.daily > 0 else ''
        unr_color = 'green' if line.unrealized >= 0 else 'red'
        unr_sign = '+' if line.unrealized > 0 else ''
        # `$` for USD only; any other currency is named and carries no `$`
        # (a currency that is not known has no name but the line's own).
        unit = {'USD': '$', UNKNOWN: ''}.get(line.currency, f'{line.currency} ')
        header.append('  ' if as_before else f'  {line.currency:<{heading}}   ')
        header.append('Daily P&L:  ')
        header.append(f'{daily_sign}{_fmt(line.daily):>12}', style=f'bold {daily_color}')
        header.append(f'   Unrealized: ')
        header.append(f'{unr_sign}{_fmt(line.unrealized):>12}', style=unr_color)
        header.append('   Positions: ')
        if as_before and line.long_value is not None:
            header.append(f'{unit}{_fmt(line.long_value):>12}')
            continue
        # Long and short apart; a side with no position is not printed (never as 0.00).
        sides = [f'{unit}{_fmt(value):>12} {side}' for value, side in
                 ((line.long_value, 'long'), (line.short_value, 'short')) if value is not None]
        header.append('   '.join(sides) if sides else f'{"-":>13}')

    return Group(
        Text(f'\n{title}', style='bold'),
        header,
        Text(''),
        Columns(panels, padding=(0, 1)),
        Text(''),
        *[Text(str(note), style='yellow') for note in notes or ()],
    )


def print_portfolio_cards(df, title='Portfolio', notes=None):
    """Render portfolio as cards — one panel per position, readable in narrow terminals.

    ``notes``: see ``print_df`` (the key ``notes`` of the JSON document; lines
    under the cards on the screen)."""
    if _json_mode:
        print_df(df, title=title, notes=notes)
        return
    console.print(_build_portfolio_cards(df, title=title, notes=notes))


def print_list(items, title=None):
    """Render a list as a single-column rich table (or JSON if _json_mode)."""
    if _json_mode:
        print(_json_dumps({"data": [str(i) for i in items] if items else [], "title": title}))
        return

    if not items:
        console.print("[dim]No data[/dim]")
        return

    table = Table(title=title)
    table.add_column("Value")
    for item in items:
        table.add_row(_helper_cell(item))
    console.print(table)


def _status_pnl_display(pnl: dict) -> dict:
    """`mmr status` PnL rows (Rich markup), each amount with its currency.

    ``sdk.status()['pnl']`` sums per-position PnL that IB reports in each
    INSTRUMENT's currency. One currency: the sum, labelled. Several: the
    figure per currency — a single number adding USD to AUD is not shown.
    A block without the currency fields (an older SDK behind the container
    proxy) is rendered unlabelled rather than guessed at.
    """
    def _amount(val, currency=''):
        if val is None or val != val:  # NaN
            return '[dim]-[/dim]'
        color = 'green' if val >= 0 else 'red'
        sign = '+' if val >= 0 else '-'
        suffix = f' {escape(str(currency))}' if currency else ''
        return f'[{color}]{sign}${abs(val):,.2f}[/{color}]{suffix}'

    by_currency = pnl.get('by_currency') or {}
    rows = {}
    for label, key in (('DailyPnL', 'daily'), ('UnrealizedPnL', 'unrealized'),
                       ('RealizedPnL', 'realized'), ('TotalPnL', 'total')):
        if pnl.get('mixed_currencies') and by_currency:
            rows[label] = _Markup('  '.join(_amount((by_currency[ccy] or {}).get(key), ccy)
                                            for ccy in sorted(by_currency)))
        else:
            currency = pnl.get('currency')
            rows[label] = _Markup(_amount(pnl.get(key), currency if isinstance(currency, str) else ''))
    return rows


def print_json_result(data, title=None):
    """Print structured data as JSON (for handlers that build custom Rich tables)."""
    if _json_mode:
        print(_json_dumps({"data": data, "title": title}))
        return
    # Fallback: try print_dict or print_df
    if isinstance(data, dict):
        print_dict(data, title)
    elif isinstance(data, list):
        import pandas as pd
        if data and isinstance(data[0], dict):
            print_df(pd.DataFrame(data), title)
        else:
            print_list(data, title)
    else:
        console.print(str(data), markup=False)


def _print_words(message, style: str) -> None:
    """Print ``message`` in ``style`` as TEXT: nothing in it is console markup.

    Most of what a command reports is somebody else's words - the server's
    refusal, a broker message, an exception - and a console that reads them as
    markup drops a "[lower-case]" word as a style and raises MarkupError on a
    "[/...]" (a path in brackets), so the reason was cut or replaced by a
    traceback. Emoji expansion is disabled for literal broker text. Number highlighting remains, and the colour is laid over the highlighting, which is what
    the "[red]...[/red]" tags this replaces did. A red line is a failure the
    command reports and sets the process exit code, as one printed with the
    tags does (``_ExitAwareConsole``).
    """
    if style in ('red', 'bold red', 'red bold'):
        _set_exit_code(1)
    text = console.render_str(str(message), markup=False, emoji=False)
    text.stylize(style)
    console.print(text)


def _markup_could_not_print(message, style: str) -> bool:
    """Whether ``[style]message[/style]`` - how a status line was printed before
    its words were printed as text - raised MarkupError instead of printing."""
    from rich.errors import MarkupError
    from rich.markup import render
    try:
        render(f'[{style}]{message}[/{style}]')
    except MarkupError:
        return True
    return False


def print_status(message, success=True):
    """Print a status message (or JSON if _json_mode).

    ``message`` is text, not markup (see ``_print_words``): it is mostly the
    server's, the broker's or an exception's words.
    """
    if not success:
        _set_exit_code(1)
    if _json_mode:
        print(_json_dumps({"success": success, "message": message}))
        return
    _print_words(message, 'green' if success else 'red')


def _print_cancel_all_answer(result) -> None:
    """What `cancel-all` did, as trader_service answered it.

    A success lists the orders a cancel was made for - the working orders THIS
    trader placed - and, apart, the orders it left working because MMR did not
    place them (another API client's, a manual TWS or mobile order): MMR never
    cancels those, so a success does not say that nothing is left working
    (owner decision 12 of 2026-12-13). ``--json``: ``cancelled`` (order ids)
    and ``not_cancelled`` (one line per order left). A failure is the
    service's own words, as before.
    """
    if not result.is_success():
        print_status(f'Cancel-all failed: {result.error}', success=False)
        return
    cancelled = list(result.obj or [])
    not_cancelled = [str(line) for line in (getattr(result, 'warnings', None) or [])]
    done = (f'Cancel requested for {len(cancelled)} working order(s) placed by MMR: '
            + ', '.join(f'#{order_id}' for order_id in cancelled)) if cancelled else (
        'No working order placed by MMR: nothing was cancelled')
    left = (f'Left working, NOT placed by MMR and never cancelled by it ({len(not_cancelled)}): '
            + '; '.join(not_cancelled)) if not_cancelled else ''
    if _json_mode:
        print(_json_dumps({'success': True, 'message': f'{done}. {left}' if left else done,
                           'cancelled': cancelled, 'not_cancelled': not_cancelled}))
        return
    _print_words(done, 'green')
    if left:
        _print_words(left, 'yellow')


# ------------------------------------------------------------------
# Argparse parser
# ------------------------------------------------------------------

def _load_default_data_source() -> str:
    import os
    val = os.environ.get('MMR_DEFAULT_DATA_SOURCE')
    if val:
        return val
    # Outside the try: a default that cannot be worked out is an error, never
    # a silent fall-back on the built-in value below.
    from trader.container import config_file_default
    try:
        import yaml
        path = Path(os.environ.get('TRADER_CONFIG', config_file_default('trader.yaml'))).expanduser()
        if path.exists():
            with path.open() as f:
                cfg = yaml.safe_load(f) or {}
            val = cfg.get('default_data_source')
            if val:
                return val
    except Exception:
        pass
    return 'massive'


_DEFAULT_DATA_SOURCE = _load_default_data_source()


def _src_default(choices, fallback):
    return _DEFAULT_DATA_SOURCE if _DEFAULT_DATA_SOURCE in choices else fallback


def _effective_snapshot_source(args) -> str:
    """Snapshot source: explicit --source wins; an exchange/currency hint
    means IB (twelvedata picks its own listing — `snap BHP --exchange ASX`
    returned the NYSE ADR); otherwise the configured default."""
    src = getattr(args, 'source', None)
    if src:
        return src
    if getattr(args, 'exchange', '') or getattr(args, 'currency', ''):
        return 'ib'
    return _src_default(['ib', 'twelvedata'], 'ib')


def _load_equity_decimation() -> str:
    import os
    val = os.environ.get('MMR_EQUITY_DECIMATION')
    if val:
        return val
    from trader.container import config_file_default    # outside the try, as above
    try:
        import yaml
        path = Path(os.environ.get('TRADER_CONFIG', config_file_default('trader.yaml'))).expanduser()
        if path.exists():
            with path.open() as f:
                cfg = yaml.safe_load(f) or {}
            val = cfg.get('equity_decimation')
            if val is not None:
                return str(val)
    except Exception:
        pass
    return 'daily'


_EQUITY_DECIMATION = _load_equity_decimation()


def _decimate_equity_curve_json(ec) -> str:
    """Serialize a pandas equity-curve Series to JSON, decimated per
    MMR_EQUITY_DECIMATION / config.equity_decimation. Default 'daily' —
    1-min backtests drop from ~98k points (~9.9 MB) to ~252 points
    (~17 KB) with no statistical loss for PSR / Sharpe CI (the only
    stats that read this blob; both have n>=30 minima).

    Modes:
      'daily'            resample to last-value-per-day
      'none' / 'off'     no decimation (legacy bloat behaviour)
      <int N>            uniform sample down to N points
    """
    if ec is None or len(ec) == 0:
        return ''
    import pandas as pd
    mode = (_EQUITY_DECIMATION or '').strip().lower()
    if mode == 'daily':
        decimated = ec.resample('1D').last().dropna()
        if len(decimated) == 0 or decimated.index[-1] != ec.index[-1]:
            decimated = pd.concat([decimated, ec.iloc[[-1]]])
    elif mode in ('none', 'off', ''):
        decimated = ec
    else:
        try:
            n = int(mode)
        except ValueError:
            decimated = ec
        else:
            if n <= 0 or len(ec) <= n:
                decimated = ec
            else:
                step = max(1, len(ec) // n)
                decimated = ec.iloc[::step]
                if decimated.index[-1] != ec.index[-1]:
                    decimated = pd.concat([decimated, ec.iloc[[-1]]])
    return json.dumps([
        {'timestamp': str(ts), 'value': float(v)}
        for ts, v in decimated.items()
    ])


# What an amount is denominated in, said wherever one is asked for or shown
# (audit B5.13): a 5,000 "dollar" amount for an ASX name on a CAD account is
# 5,000 CAD of it, sized through the account's FX rate - not A$5,000 and not
# US$5,000.
AMOUNT_CURRENCY = 'account base currency'


def _days_arg(text: str) -> int:
    """A number of days back: `data download X --days -3` answered "already up to date"."""
    return _whole_number_from_one(text, 'a number of days')


def _count_arg(text: str) -> int:
    """How many rows to show: `proposals --limit -1` was an SQL error, `movers --num 0` showed them all."""
    return _whole_number_from_one(text, 'a number of rows')


def _whole_number_from_one(text: str, what: str) -> int:
    try:
        number = int(text)
    except ValueError:
        number = 0
    if number < 1:
        raise argparse.ArgumentTypeError(f'{text} is not {what} (1 or more)')
    return number


def _amount_arg(text: str) -> float:
    """An amount to convert: `nan` was converted to nan."""
    try:
        amount = float(text)
    except ValueError:
        amount = math.nan
    if not math.isfinite(amount):
        raise argparse.ArgumentTypeError(f'{text} is not an amount')
    return amount


def _bar_size_arg(text: str) -> str:
    """A bar size as it is typed: one the system knows, or the list of them."""
    from trader.objects import BarSize
    if text not in BarSize.bar_sizes():
        raise argparse.ArgumentTypeError(f'unknown bar size {text!r}: one of {", ".join(BarSize.bar_sizes())}')
    return text


def _ticker_arg(text: str) -> str:
    """A ticker as it is typed: `buy ""` was carried to IB before it failed."""
    if not text.strip():
        raise argparse.ArgumentTypeError('the ticker is empty')
    return text


_AMOUNT_HELP = ("Amount in the ACCOUNT's base currency (the one `mmr session` reports as base_currency), "
                "not the instrument's; converted at the account's FX rate. Auto-calculates quantity")


def _amount_text(amount) -> str:
    """An amount as shown to a person: never a bare '$', which reads as US dollars or as the
    instrument's currency and is neither."""
    return f'{amount:,.0f} (base ccy)'


def _add_commission_argument(parser: argparse.ArgumentParser) -> None:
    parser.add_argument('--commission', default=None, metavar='RATE[:MIN[:CAP%]]',
                        help='Charge per order in the currency of the instrument: RATE a share '
                             '(0.005:1:1%%) or a percentage of the trade value (0.08%%:6), at '
                             'least MIN, at most CAP. Default: the IBKR fixed price for the '
                             'currency each instrument trades in')


class _CommandParser(argparse.ArgumentParser):
    """argparse's parser, which remembers what it refused a command line for:
    ``--json`` owes a document for that too. Its sub-parsers are of this class."""
    refused_for = ''

    def error(self, message):
        near = self._nearest_choice(message)
        if near is not None:
            message = near
        _CommandParser.refused_for = f'{self.prog}: {message}'
        if near is not None:
            self.exit(2, f'{self.prog}: error: {message}\n')      # no usage: it is the list again
        super().error(message)

    def _nearest_choice(self, message: str) -> Optional[str]:
        """The refusal of a word that is none of MANY choices, without the list: what was
        probably meant, and where the list is. ``None`` for every other refusal - a short
        list is the best answer there is. A mistyped command printed all sixty-odd twice."""
        import difflib
        import re
        read = re.match(r"(argument .+?: invalid choice: '(.*)') \(choose from (.+)\)$", message, re.S)
        if read is None:
            return None
        choices = [choice.strip().strip("'") for choice in read.group(3).split(',')]
        if len(choices) <= 8:
            return None
        word = read.group(2).lower()
        meant = [word] if word in choices else difflib.get_close_matches(word, choices, n=3)
        listing = '`help`' if self.prog == 'mmr' else f'`{self.prog} --help`'
        return (f'{read.group(1)}' + (f' - did you mean {" or ".join(f"`{m}`" for m in meant)}?' if meant else ' -')
                + f' {listing} lists them')


def _number_between(low: float, high: float):
    """An option's type: a number from ``low`` to ``high``, or a usage error."""
    def read(text: str) -> float:
        value = float(text)
        if not low <= value <= high:                        # nan is outside too
            raise argparse.ArgumentTypeError(f'{text} is not between {low:g} and {high:g}')
        return value
    read.__name__ = 'number'
    return read


def build_parser() -> argparse.ArgumentParser:
    fmt = argparse.RawDescriptionHelpFormatter
    parser = _CommandParser(prog='mmr', description='MMR Trading CLI')
    parser.add_argument('--json', action='store_true', default=False,
                        help='Output JSON instead of Rich tables')
    parser.add_argument('--debug', '-d', action='store_true', default=False,
                        help='Show debug/info log output')
    sub = parser.add_subparsers(dest='command')

    # portfolio
    portfolio_p = sub.add_parser('portfolio', aliases=['p'], help='Portfolio with P&L',
                   epilog='Examples:\n'
                          '  portfolio\n'
                          '  portfolio --table\n'
                          '  p',
                   formatter_class=fmt)
    portfolio_p.add_argument('--table', action='store_true', help='Use table format instead of cards')

    # positions
    sub.add_parser('positions', aliases=['pos'], help='Raw positions',
                   epilog='Examples:\n'
                          '  positions\n'
                          '  pos',
                   formatter_class=fmt)

    # orders
    sub.add_parser('orders', help='Open orders',
                   epilog='Examples:\n'
                          '  orders',
                   formatter_class=fmt)

    # trades
    sub.add_parser('trades', help='Active trades',
                   epilog='Examples:\n'
                          '  trades',
                   formatter_class=fmt)

    # snapshot
    snap_p = sub.add_parser('snapshot', aliases=['snap'], help='Price snapshot',
                            epilog='Examples:\n'
                                   '  snapshot AAPL\n'
                                   '  snap AMD --delayed',
                            formatter_class=fmt)
    snap_p.add_argument('symbol', type=_ticker_arg, help='Symbol to snapshot')
    snap_p.add_argument('--delayed', action='store_true', default=False, help='Use delayed market data')
    snap_p.add_argument('--exchange', default='', help='Exchange hint (e.g. ASX, TSE, SEHK)')
    snap_p.add_argument('--currency', default='', help='Currency hint (e.g. AUD, JPY, HKD)')
    snap_p.add_argument('--source', choices=['ib', 'twelvedata'], default=None,
                        help=f'Data source (default: {_src_default(["ib", "twelvedata"], "ib")} from '
                             f'trader.yaml default_data_source; --exchange/--currency imply ib). '
                             f'twelvedata uses REST /quote — no bid/ask, but no trader_service or '
                             f'IB connection required.')

    # snapshot-batch
    snap_batch_p = sub.add_parser('snapshot-batch', help='Price snapshots of several symbols',
                                   epilog='Examples:\n'
                                          '  snapshot-batch AAPL MSFT AMD\n'
                                          '  snapshot-batch BHP CBA --exchange ASX --currency AUD',
                                   formatter_class=fmt)
    snap_batch_p.add_argument('symbols', nargs='+', help='Symbols to snapshot')
    snap_batch_p.add_argument('--exchange', default='', help='Exchange hint (e.g. ASX, TSE, SEHK)')
    snap_batch_p.add_argument('--currency', default='', help='Currency hint (e.g. AUD, JPY, HKD)')
    snap_batch_p.add_argument('--source', choices=['ib', 'twelvedata'], default=None,
                              help=f'Data source (default: {_src_default(["ib", "twelvedata"], "ib")} '
                                   f'from trader.yaml; --exchange/--currency imply ib). twelvedata '
                                   f'batches up to 120 symbols per /quote call.')
    snap_batch_p.add_argument('--delayed', action='store_true', default=False,
                              help='Use delayed market data (IB)')

    # depth
    depth_p = sub.add_parser('depth', help='Market depth (Level 2 order book)',
                              epilog='Examples:\n'
                                     '  depth AAPL\n'
                                     '  depth BHP --exchange ASX --rows 10\n'
                                     '  depth AAPL --no-chart\n'
                                     '  depth AAPL --no-open',
                              formatter_class=fmt)
    depth_p.add_argument('symbol', type=_ticker_arg, help='Symbol to query')
    depth_p.add_argument('--rows', type=_count_arg, default=5, help='Number of price levels (default: 5)')
    depth_p.add_argument('--exchange', default='', help='Exchange hint (e.g. ASX, TSE, SEHK)')
    depth_p.add_argument('--currency', default='', help='Currency hint (e.g. AUD, JPY, HKD)')
    depth_p.add_argument('--smart', action='store_true', default=False, help='Use SMART depth aggregation')
    depth_p.add_argument('--no-open', action='store_true', default=False, help='Do not open PNG in Preview')
    depth_p.add_argument('--no-chart', action='store_true', default=False, help='Skip chart rendering')

    # resolve
    res_p = sub.add_parser('resolve', help='Resolve symbol to contract details',
                           epilog='Examples:\n'
                                  '  resolve AMD\n'
                                  '  resolve 4391',
                           formatter_class=fmt)
    res_p.add_argument('symbol', type=_ticker_arg, help='Symbol or conId')
    res_p.add_argument('--sectype', default='STK', help='Security type (STK, CASH, OPT, FUT, etc.)')
    res_p.add_argument('--exchange', default='', help='Exchange hint (e.g. ASX, TSE, SEHK)')
    res_p.add_argument('--currency', default='', help='Currency hint (e.g. AUD, JPY, HKD)')

    # buy
    buy_p = sub.add_parser('buy', help='Place a buy order',
                           epilog='Examples:\n'
                                  '  buy AMD --market --quantity 10\n'
                                  '  buy AAPL --market --amount 5000\n'
                                  '  buy MSFT --limit 420.50 --quantity 25',
                           formatter_class=fmt)
    buy_p.add_argument('symbol', type=_ticker_arg, help='Symbol to buy')
    buy_p.add_argument('--market', action='store_true', default=False, help='Market order')
    buy_p.add_argument('--limit', type=float, default=None, help='Limit price')
    buy_p.add_argument('--quantity', type=float, default=None, help='Number of shares')
    buy_p.add_argument('--amount', type=float, default=None, help=_AMOUNT_HELP)
    buy_p.add_argument('--sectype', default='STK', help='Security type (STK, CASH, OPT, FUT, etc.)')
    buy_p.add_argument('--exchange', default='', help='Exchange hint (e.g. ASX, TSE, SEHK)')
    buy_p.add_argument('--currency', default='', help='Currency hint (e.g. AUD, JPY, HKD)')
    buy_p.add_argument('--overnight', action='store_true', default=False,
                       help='Let an OPENING limit order trade in the US overnight session (20:00-04:00 ET). '
                            'Refused there otherwise: it is live at once against a thin book')

    # sell
    sell_p = sub.add_parser('sell', help='Place a sell order',
                            epilog='Examples:\n'
                                   '  sell AMD --market --quantity 10\n'
                                   '  sell AAPL --limit 250.00 --quantity 50\n'
                                   '  sell MSFT --market --amount 5000',
                            formatter_class=fmt)
    sell_p.add_argument('symbol', type=_ticker_arg, help='Symbol to sell')
    sell_p.add_argument('--market', action='store_true', default=False, help='Market order')
    sell_p.add_argument('--limit', type=float, default=None, help='Limit price')
    sell_p.add_argument('--quantity', type=float, default=None, help='Number of shares')
    sell_p.add_argument('--amount', type=float, default=None, help=_AMOUNT_HELP)
    sell_p.add_argument('--sectype', default='STK', help='Security type (STK, CASH, OPT, FUT, etc.)')
    sell_p.add_argument('--exchange', default='', help='Exchange hint (e.g. ASX, TSE, SEHK)')
    sell_p.add_argument('--currency', default='', help='Currency hint (e.g. AUD, JPY, HKD)')
    sell_p.add_argument('--overnight', action='store_true', default=False,
                       help='Let an OPENING limit order trade in the US overnight session (20:00-04:00 ET). '
                            'Refused there otherwise: it is live at once against a thin book')

    # cancel
    cancel_p = sub.add_parser('cancel', help='Cancel an order',
                              epilog='Examples:\n'
                                     '  cancel 123',
                              formatter_class=fmt)
    cancel_p.add_argument('order_id', type=int, help='Order ID to cancel')

    # cancel-all
    sub.add_parser('cancel-all', help='Cancel all open orders',
                   epilog='Examples:\n'
                          '  cancel-all',
                   formatter_class=fmt)

    # to-market
    to_market_p = sub.add_parser('to-market', help='Convert an open order to market',
                                 description='Cancel a resting order and re-place what is left of it as a market order. '
                                             'Of its attached orders ONLY a stop-loss is kept (placed again with the '
                                             'market order, at its price): a take-profit or a trailing stop is cancelled '
                                             'with the order and is not carried over. The command says which working '
                                             'exits the replacement cancelled and, when only its closing part was placed, '
                                             'the order number of that part.',
                                 epilog='Examples:\n'
                                        '  to-market 36',
                                 formatter_class=fmt)
    to_market_p.add_argument('order_id', type=int, help='Order ID to convert')

    # close
    close_p = sub.add_parser('close', aliases=['c'], help='Close a position by symbol (or REPL row number)',
                             epilog='Examples:\n'
                                    '  close F --yes          # close the entire F position at market\n'
                                    '  close F --quantity 50 --yes  # partial close\n'
                                    '  close --conid 9599491 --yes  # by exact conId\n'
                                    '  c 2                    # REPL only: row 2 of the table just shown\n'
                                    'Row numbers are only accepted inside the interactive REPL, against\n'
                                    'the portfolio/positions table displayed in that session. One-shot\n'
                                    'invocations must name the symbol; non-interactive use needs --yes.',
                             formatter_class=fmt)
    close_p.add_argument('target', nargs='?', default=None,
                         help='Symbol to close (or a row number, REPL only)')
    close_p.add_argument('--conid', type=int, default=None, help='Exact conId of the position to close')
    close_p.add_argument('--quantity', type=float, default=None, help='Partial quantity (default: entire position)')
    close_p.add_argument('--yes', '-y', action='store_true', default=False,
                         help='Skip the confirmation prompt (required when not on a TTY / with --json)')

    protect_p = sub.add_parser(
        'protect', help='Place a protective order (stop / trailing stop / take-profit) for a position',
        epilog='Examples:\n'
               '  protect PLS --stop 4.75                     # SELL STP for the full PLS position\n'
               '  protect PLS --stop 4.75 --quantity 2000     # protect part of it\n'
               '  protect PLS --trail 8                        # 8% trailing stop\n'
               '  protect AAPL --take-profit 260               # take-profit LMT\n'
               '  protect XYZ --stop 10 --exchange ASX --currency AUD --action SELL',
        formatter_class=fmt)
    protect_p.add_argument('symbol', type=_ticker_arg, help='Symbol to protect (must be an existing position)')
    protect_p.add_argument('--stop', type=float, default=None, help='Stop (STP) trigger price')
    protect_p.add_argument('--trail', type=float, default=None, help='Trailing stop percent (TRAIL)')
    protect_p.add_argument('--take-profit', type=float, default=None, dest='take_profit',
                           help='Take-profit limit (LMT) price')
    protect_p.add_argument('--quantity', type=float, default=None,
                           help='Quantity to protect (default: full position size)')
    protect_p.add_argument('--action', default='SELL', choices=['SELL', 'BUY'],
                           help='SELL protects a long (default); BUY protects a short')
    protect_p.add_argument('--tif', default='GTC', help='Time in force (default GTC)')
    protect_p.add_argument('--force', action='store_true',
                           help='Place the order even though its trigger is on the wrong side of the '
                                'market (it will execute immediately) or the market price is unknown')
    protect_p.add_argument('--exchange', default='', help='Exchange hint for resolution (e.g. ASX)')
    protect_p.add_argument('--currency', default='', help='Currency hint for resolution (e.g. AUD)')

    # close-all-positions
    close_all_p = sub.add_parser('close-all-positions', help='Close all positions at market',
                                 epilog='Examples:\n'
                                        '  close-all-positions          # lists positions, asks y/N\n'
                                        '  close-all-positions --dry-run\n'
                                        '  close-all-positions --yes    # non-interactive',
                                 formatter_class=fmt)
    close_all_p.add_argument('--yes', '-y', action='store_true', default=False,
                             help='Skip the confirmation prompt (required when not on a TTY / with --json)')
    close_all_p.add_argument('--dry-run', action='store_true', default=False,
                             help='List what would be closed; place nothing')

    # resize-positions
    resize_p = sub.add_parser('resize-positions', aliases=['resize'], help='Trim all positions in proportion',
                              epilog='Examples:\n'
                                     '  resize-positions --max-bound 500000   # trim to $500k\n'
                                     '  resize --max-bound 500000 --dry-run   # preview only',
                              formatter_class=fmt)
    resize_p.add_argument('--max-bound', type=float, default=None, help='Maximum portfolio value (trim positions)')
    resize_p.add_argument('--min-bound', type=float, default=None, help='Minimum portfolio value: shows what would have to grow and sends nothing '
                                                                       '(a grow is an opening: use `propose`)')
    resize_p.add_argument('--dry-run', action='store_true', help='Show plan without executing')
    resize_p.add_argument('--yes', '-y', action='store_true',
                          help='Do not ask for confirmation (required with --json or when stdin is not a terminal)')

    # strategies
    strat_p = sub.add_parser('strategies', aliases=['strat'], help='List or manage strategies',
                             epilog='Examples:\n'
                                    '  strategies             # list all strategies\n'
                                    '  strat enable smi_crossover\n'
                                    '  strat disable smi_crossover\n'
                                    '  strat create my_strategy\n'
                                    '  strat deploy my_strategy --conids 4391\n'
                                    '  strat undeploy my_strategy\n'
                                    '  strat signals my_strategy\n'
                                    '  strat backtest my_strategy --days 365',
                             formatter_class=fmt)
    strat_sub = strat_p.add_subparsers(dest='strat_action')
    enable_p = strat_sub.add_parser('enable', help='Enable a strategy')
    enable_p.add_argument('name', help='Strategy name')
    disable_p = strat_sub.add_parser('disable', help='Disable a strategy')
    disable_p.add_argument('name', help='Strategy name')
    strat_sub.add_parser('reload', help='Reload strategies from YAML and re-subscribe')
    adopt_p = strat_sub.add_parser(
        'adopt',
        help='Attest that a holding attributed before ownership epochs belongs to a strategy '
             '(assigns the epoch and cost basis its closes and protective repair need)')
    adopt_p.add_argument('name', help='Strategy name')
    adopt_p.add_argument('conid', type=int, help='Instrument conId of the attributed holding')
    adopt_p.add_argument('--avg-cost', type=float, default=None,
                         help='Cost basis per unit; defaults to the broker average cost. Required for a '
                              'contract with a multiplier other than 1 (an option, a future): the broker '
                              'reports that cost per contract (price x multiplier)')
    adopt_p.add_argument('--attest', action='store_true',
                         help='Required: you have verified the broker position is this strategy\'s holding')
    intents_p = strat_sub.add_parser(
        'intents',
        help='List executor execution intents (the SQLite intent journal): what is blocking '
             'opens or exits per strategy/conId and why')
    intents_p.add_argument('--strategy', default=None, help='Filter by strategy name')
    intents_p.add_argument('--conid', type=int, default=None, help='Filter by instrument conId')
    intents_p.add_argument('--all', action='store_true',
                           help='Include terminal (RESOLVED/FILLED/REJECTED) intents')
    resolve_intent_p = strat_sub.add_parser(
        'resolve-intent',
        help='Operator resolution of an execution intent that has NO broker evidence '
             '(a never-submitted open, a lost reply). Refused if the broker shows a matching order. '
             'Never automatic.')
    resolve_intent_p.add_argument('intent_id', help='Intent id from `strategies intents`')
    resolve_intent_p.add_argument('--reason', required=True,
                                  help='Why this intent is known to have produced no broker order')
    resolve_intent_p.add_argument('--attest', action='store_true',
                                  help='Required: you have checked `mmr orders`/`mmr trades` and the intent has no live order')
    resolve_intent_p.add_argument('--stop-filled', dest='stop_filled', type=float, default=None, metavar='QTY',
                                  help='Only to release a protective stop the trader still lists from its '
                                       'journal although the broker has not reported it since the restart: '
                                       'the shares of that stop that FILLED while MMR was not listening '
                                       '(0 when it was cancelled unfilled; look the order up in TWS first). '
                                       'The fill is booked to the strategy\'s holding before the stop is released')

    # strategies available — scan the strategies directory for Strategy
    # subclasses. Shows what's on disk vs what's deployed.
    strat_avail_p = strat_sub.add_parser('available', aliases=['avail', 'list-files'],
                                          help='Scan strategies/ folder for Strategy subclasses')
    strat_avail_p.add_argument('--directory', default=None,
                                help='Override strategies directory (default: strategies_directory from config)')

    # strategies inspect — AST-based discovery of class attrs and dispatch mode.
    # Designed for LLMs planning a sweep: returns tunables, dispatch mode
    # (precompute vs on_prices-only, which is the O(N²) trap), and docstring
    # without executing the strategy file.
    strat_inspect_p = strat_sub.add_parser('inspect',
                                             help='Discover tunable params + dispatch mode for every strategy (AST scan, no exec)')
    strat_inspect_p.add_argument('--directory', default=None,
                                   help='Override strategies directory')
    strat_inspect_p.add_argument('--strategy', default=None,
                                   help='Inspect a single strategy file (absolute or relative)')

    # strategies gauntlet — the "no hash, no live" machine gate. Runs the
    # import-allowlist scan, lookahead check, nasty-market battery, and PSR
    # lookup against the EXACT source hash, and records the verdict. Deploy
    # and enable refuse without a PASS record for the current file's hash.
    strat_gauntlet_p = strat_sub.add_parser(
        'gauntlet',
        help='Run the pre-deploy gauntlet: imports, lookahead, nasty-market battery, PSR')
    strat_gauntlet_p.add_argument('module_path',
                                  help='Strategy module file (e.g. strategies/my_strategy.py)')
    strat_gauntlet_p.add_argument('--class', dest='class_name', required=True,
                                  help='Strategy class name')
    strat_gauntlet_p.add_argument(
        '--min-dsr', dest='min_dsr', type=float, default=None,
        help='Require a DEFLATED Sharpe at least this high. PSR is NOT a gate: '
             'measured across thirteen sweeps it scored >=0.96 on every one, '
             'including families with PBO of 70%% and 90%%. DSR re-benchmarks it '
             'against the best of N trials, where N is every evaluation this '
             'source has ever had. The Sharpe is that of the newest '
             '--live-semantics backtest of this source with these --params; '
             'with none it fails. 0.95 is the conventional bar.')
    strat_gauntlet_p.add_argument('--min-psr', dest='min_psr', type=float, default=None,
                                  help='Enforce PSR >= F on the newest --live-semantics backtest of '
                                       'this source with these --params; fails when there is none '
                                       '(default: record-only)')
    strat_gauntlet_p.add_argument('--name', default=None,
                                  help='Deployment name to record (default: class name)')
    strat_gauntlet_p.add_argument(
        '--bar-size', dest='bar_size', type=_bar_size_arg, default=None,
        help='Bar size the strategy runs on (e.g. "1 min", "1 day"). Selects the '
             'frames the lookahead check and the battery use: 1-minute sessions '
             'stamped with the strategy\'s SESSION_TZ / RTH_OPEN_MIN / RTH_CLOSE_MIN '
             '(default 09:30-16:00 America/New_York) for intraday sizes, daily bars '
             'for "1 day" and longer. Default: both.')
    # The deployment's ``params:`` from strategy_runtime.yaml. Without them the
    # gauntlet tests the CLASS defaults — for an ASX deployment of a class that
    # defaults to New York hours, the wrong session.
    strat_gauntlet_p.add_argument(
        '--param', action='append', default=[], metavar='KEY=VALUE',
        help='Run the gauntlet with a deployment parameter, exactly as `backtest '
             '--param` applies it. Repeatable. SESSION_TZ / RTH_OPEN_MIN / '
             'RTH_CLOSE_MIN also set the session the frames are stamped with: '
             '--param SESSION_TZ=Australia/Sydney --param RTH_OPEN_MIN=600 '
             '--param RTH_CLOSE_MIN=960. Recorded with the verdict.')
    strat_gauntlet_p.add_argument(
        '--params', default=None, metavar='JSON',
        help='JSON object of deployment parameters (the `params:` mapping of the '
             'strategy_runtime.yaml entry). Merged with --param; --param wins.')

    # strategies create
    strat_create_p = strat_sub.add_parser('create', help='Create a strategy template file')
    strat_create_p.add_argument('name', help='Strategy name (e.g. my_strategy)')
    strat_create_p.add_argument('--directory', default='strategies', help='Directory for strategy file')

    # strategies deploy
    strat_deploy_p = strat_sub.add_parser('deploy', help='Deploy strategy to config')
    strat_deploy_p.add_argument('name', help='Deployed strategy name (unique per config)')
    strat_deploy_p.add_argument('--conids', type=int, nargs='+', default=None, help='Contract IDs')
    strat_deploy_p.add_argument('--universe', default=None, help='Universe name')
    strat_deploy_p.add_argument('--bar-size', type=_bar_size_arg, default='1 min', help='Bar size (default: "1 min")')
    strat_deploy_p.add_argument('--days', type=_days_arg, default=90, help='Historical days prior (default: 90)')
    strat_deploy_p.add_argument('--paper-only', action='store_true', default=False,
                                  help='Gate: refuse to load this strategy on a live trader_service. '
                                       'Use for untested/first-deploy strategies.')
    strat_deploy_p.add_argument('--auto-execute', dest='auto_execute',
                                  action='store_true', default=False,
                                  help='Mark the strategy as auto-executing (can place orders). '
                                       'A PASS gauntlet record for the exact source hash is REQUIRED '
                                       'to deploy an auto_execute strategy; signal-only strategies '
                                       '(the default) deploy with an advisory instead.')
    strat_deploy_p.add_argument('--module', default=None,
                                  help='Strategy module path (default: strategies/<name>.py). Set this '
                                       'when deploying the same strategy class under multiple names — '
                                       'e.g. orb_gld and orb_googl both pointing at '
                                       'strategies/opening_range_breakout.py.')
    strat_deploy_p.add_argument('--class', dest='class_name', default=None,
                                  help='Strategy class name (default: CamelCase of --name). Required '
                                       'whenever --module is given and the class name differs from '
                                       'the deployment name.')
    strat_deploy_p.add_argument('--params', default=None, metavar='JSON',
                                  help='JSON object of param overrides applied at strategy load time, '
                                       'e.g. \'{"RANGE_MINUTES":45,"VOLUME_MULT":1.3}\'. Matches what '
                                       '`bt-sweep --grid` / `backtest --params` use. The strategy '
                                       'runtime reads the same params via StrategyContext.params and '
                                       'upper-case keys shadow class attrs.')

    # strategies undeploy
    strat_undeploy_p = strat_sub.add_parser('undeploy', help='Remove strategy from config')
    strat_undeploy_p.add_argument('name', help='Strategy name')

    # strategies signals
    strat_signals_p = strat_sub.add_parser('signals', help='View recent strategy signals')
    strat_signals_p.add_argument('name', help='Strategy name')
    strat_signals_p.add_argument('--limit', type=_count_arg, default=20, help='Number of signals (default: 20)')

    # strategies pnl — per-strategy realized/unrealized PnL from attributed fills
    strat_pnl_p = strat_sub.add_parser(
        'pnl', help='Per-strategy PnL from attributed fills (realized needs no service)')
    strat_pnl_p.add_argument('--all', action='store_true', default=False,
                             help='Include non-strategy fill tags (proposal/order/to_market)')

    # strategies fills — list attributed fill events (the annotation handles)
    strat_fills_p = strat_sub.add_parser(
        'fills', help='List ORDER_FILLED events with ids + ledger-exclusion state')
    strat_fills_p.add_argument('--strategy', default=None, help='Filter by strategy name')
    strat_fills_p.add_argument('--limit', type=_count_arg, default=50,
                               help='Number of fills (default: 50)')

    # strategies exclude-fill / include-fill — ledger annotations
    strat_excl_p = strat_sub.add_parser(
        'exclude-fill',
        help='Exclude fill(s) from the PnL ledger (e.g. trades executed under a '
             'since-fixed bug). Annotate BOTH sides of a round trip.')
    strat_excl_p.add_argument('ids', type=int, nargs='+', help='Fill event id(s)')
    strat_excl_p.add_argument('--reason', required=True,
                              help='Why this fill is excluded (audit trail)')
    strat_incl_p = strat_sub.add_parser(
        'include-fill', help='Undo exclude-fill: restore fill(s) to the PnL ledger')
    strat_incl_p.add_argument('ids', type=int, nargs='+', help='Fill event id(s)')

    # strategies backtest
    strat_bt_p = strat_sub.add_parser('backtest', help='Backtest a deployed strategy')
    strat_bt_p.add_argument('name', help='Strategy name')
    strat_bt_p.add_argument('--days', type=_days_arg, default=365, help='Days of history (default: 365)')
    strat_bt_p.add_argument('--capital', type=float, default=100000, help='Initial capital (default: 100000)')
    strat_bt_p.add_argument('--bar-size', type=_bar_size_arg, default=None, help='Override bar size from config')

    # listen
    listen_p = sub.add_parser('listen', help='Stream live ticks via ZMQ PubSub',
                              epilog='Examples:\n'
                                     '  listen AAPL\n'
                                     '  listen AMD --topic ticker',
                              formatter_class=fmt)
    listen_p.add_argument('symbol', type=_ticker_arg, help='Symbol to stream')
    listen_p.add_argument('--topic', default='ticker', help='ZMQ topic filter (default: ticker)')
    listen_p.add_argument('--exchange', default='', help='Exchange hint (e.g. ASX, TSE, SEHK)')
    listen_p.add_argument('--currency', default='', help='Currency hint (e.g. AUD, JPY, HKD)')

    # watch — portfolio cards (no args), or refreshing-table dashboard for
    # arbitrary tickers / a universe when symbols or --universe are supplied.
    # Tickers mode is backed by the Massive.com (Polygon) WebSocket consumer
    # used by `stream`, so it bypasses IB entirely (no market-data lock).
    watch_p = sub.add_parser('watch', aliases=['w'],
                             help='Live portfolio monitor, or refreshing dashboard for tickers (Ctrl+C to stop)',
                             epilog='Examples:\n'
                                    '  watch                                       # held positions only\n'
                                    '  watch MSFT AMZN META GOOG                   # refreshing table (Massive default)\n'
                                    '  watch --universe sp500                      # universe dashboard\n'
                                    '  watch BTCUSD ETHUSD --feed crypto           # crypto via Massive\n'
                                    '  watch EURUSD GBPUSD --feed forex --quotes   # forex bid/ask via Massive\n'
                                    '  watch AAPL MSFT --source twelvedata         # TD WebSocket feed',
                             formatter_class=fmt)
    watch_p.add_argument('symbols', nargs='*', help='Symbols to dashboard (omit for portfolio mode)')
    watch_p.add_argument('--universe', '-u', default=None,
                         help='Universe name to dashboard (alternative to positional symbols)')
    watch_p.add_argument('--source', choices=['massive', 'twelvedata'],
                         default=_src_default(['massive', 'twelvedata'], 'massive'),
                         help='Streaming data source for ticker dashboard mode (default: %(default)s). '
                              'massive = Polygon WebSocket, supports stocks/forex/crypto/indices/options/futures. '
                              'twelvedata = TD WebSocket, supports stocks + forex + crypto (uses BASE/QUOTE form). '
                              'TD WebSocket access requires a TD Pro plan or higher.')
    watch_p.add_argument('--feed', default=None,
                         choices=['stocks', 'forex', 'crypto', 'options', 'indices', 'futures'],
                         help='Massive market feed (default: from config)')
    watch_p.add_argument('--delayed', action='store_true', default=False,
                         help='Use delayed Massive feed (free Polygon tier)')
    watch_p.add_argument('--trades', action='store_true', default=False,
                         help='Subscribe to per-trade ticks instead of 1-min aggs')
    watch_p.add_argument('--quotes', action='store_true', default=False,
                         help='Subscribe to bid/ask quotes (forex/crypto)')

    # account
    sub.add_parser('account', help='Show IB account ID',
                   epilog='Examples:\n'
                          '  account',
                   formatter_class=fmt)

    # status
    sub.add_parser('status', help='Service health check',
                   epilog='Examples:\n'
                          '  status',
                   formatter_class=fmt)

    # verify — scripted post-restart verification (the Monday-checklist
    # assertions as one command; exits non-zero on FAIL in one-shot mode)
    verify_p = sub.add_parser(
        'verify',
        help='Post-restart stack verification (services, IB socket, roster, tick flow)',
        epilog='Examples:\n'
               '  verify                      # after ./run.sh start (./docker.sh -u, scripts/start_services.sh)\n'
               '  verify --expect-running 5   # assert exactly 5 RUNNING strategies\n'
               '  verify --exchanges NYSE,ASX # markets whose open hours require tick flow\n',
        formatter_class=fmt)
    verify_p.add_argument('--exchanges', default='NYSE,ASX',
                          help='Comma-separated markets that make tick flow mandatory while open '
                               '(default: NYSE,ASX — the exchanges the armed book trades)')
    verify_p.add_argument('--expect-running', type=int, default=None,
                          help='Exact number of RUNNING strategies expected (FAIL on mismatch)')

    # preflight — cron-driven pre-open one-shot: same checks as verify, one
    # greppable OK/FAIL line appended to preflight.log
    preflight_p = sub.add_parser(
        'preflight',
        help='Pre-open readiness one-shot (cron): verify checks -> one OK/FAIL line + preflight.log',
        epilog='Examples:\n'
               '  preflight                   # scheduled by pycron ~30 min before each open\n'
               '  preflight --expect-running 5\n',
        formatter_class=fmt)
    preflight_p.add_argument('--exchanges', default='NYSE,ASX',
                             help='Markets whose open hours make tick flow mandatory (default: NYSE,ASX)')
    preflight_p.add_argument('--expect-running', type=int, default=None,
                             help='Exact number of RUNNING strategies expected (FAIL on mismatch)')

    # diagnose — low-level diagnostics for bugs that are hard to see
    # from the normal commands (e.g. "positions=0 but margin used").
    diag_p = sub.add_parser('diagnose',
                              help='Low-level diagnostics (portfolio-feed, etc.)',
                              epilog='Examples:\n'
                                     '  diagnose portfolio      # dump raw IB portfolio per account\n',
                              formatter_class=fmt)
    diag_sub = diag_p.add_subparsers(dest='diag_action')
    diag_sub.add_parser('portfolio',
                          help='Dump raw ib.portfolio() + ib.positions() for every managed account. '
                               'Diagnoses the "MarginUsed non-zero but positions=0" bug.')

    # market-hours
    sub.add_parser('market-hours', aliases=['mh'], help='Show market open/close status',
                   epilog='Examples:\n'
                          '  market-hours\n'
                          '  mh',
                   formatter_class=fmt)

    # logs
    logs_p = sub.add_parser('logs', help='View service logs (errors/warnings by default)',
                            epilog='Examples:\n'
                                   '  logs                        # last 50 errors/warnings\n'
                                   '  logs --tail 100             # last 100 lines\n'
                                   '  logs --level DEBUG          # all log levels\n'
                                   '  logs --service trader       # trader service only\n'
                                   '  logs --today                # only today\'s logs',
                            formatter_class=fmt)
    logs_p.add_argument('--tail', '-n', type=_count_arg, default=50, help='Number of lines to show (default: 50)')
    logs_p.add_argument('--level', '-l', default='WARNING',
                        choices=['DEBUG', 'INFO', 'WARNING', 'ERROR', 'CRITICAL'],
                        help='Minimum log level (default: WARNING)')
    logs_p.add_argument('--service', '-s', default=None,
                        choices=['trader', 'strategy', 'data'],
                        help='Filter to a specific service')
    logs_p.add_argument('--today', action='store_true', default=False,
                        help='Only show logs from today')

    # risk
    risk_p = sub.add_parser('risk', help='View/adjust risk gate limits',
                            epilog='Examples:\n'
                                   '  risk                              # show current limits\n'
                                   '  risk --max-open-orders 20         # raise open order limit\n'
                                   '  risk --max-leverage 2.0           # allow 2x margin\n'
                                   '  risk --max-daily-loss 5000        # raise daily loss limit\n',
                            formatter_class=fmt)
    risk_p.add_argument('--max-open-orders', type=int, default=None, help='Max open orders')
    risk_p.add_argument('--max-daily-loss', type=float, default=None, help='Max daily loss ($)')
    risk_p.add_argument('--max-position-size-pct', type=float, default=None, help='Max position concentration (0.10 = 10%%)')
    risk_p.add_argument('--max-signals-per-hour', type=int, default=None, help='Max signals per hour')
    risk_p.add_argument('--max-leverage', type=float, default=None, help='Max leverage (1.0 = cash only)')
    risk_p.add_argument('--min-margin-cushion', type=float, default=None, help='Min margin cushion (0.10 = 10%%)')

    # filter
    filter_p = sub.add_parser('filter', help='View/manage trading filters (denylist, allowlist, exchanges)',
                              epilog='Examples:\n'
                                     '  filter                              # show current filters\n'
                                     '  filter deny NKLA RIDE               # add to denylist\n'
                                     '  filter allow AAPL MSFT NVDA         # set exclusive allowlist\n'
                                     '  filter remove NKLA                  # remove from deny+allowlist\n'
                                     '  filter set --min-price 5.0          # set price floor\n'
                                     '  filter set --deny-exchanges OTC     # block an exchange\n'
                                     '  filter set --deny-locations STK.CA  # block Canadian instruments\n'
                                     '  filter reset                        # clear all filters\n',
                              formatter_class=fmt)
    filter_sub = filter_p.add_subparsers(dest='filter_action')
    filter_sub.add_parser('show', help='Show current filters')
    filter_deny_p = filter_sub.add_parser('deny', help='Add symbols to denylist')
    filter_deny_p.add_argument('symbols', nargs='+', type=_ticker_arg, help='Symbols to deny')
    filter_allow_p = filter_sub.add_parser('allow', help='Add symbols to allowlist (exclusive)')
    filter_allow_p.add_argument('symbols', nargs='+', type=_ticker_arg, help='Symbols to allow')
    filter_remove_p = filter_sub.add_parser('remove', help='Remove symbols from denylist/allowlist')
    filter_remove_p.add_argument('symbols', nargs='+', help='Symbols to remove')
    filter_sub.add_parser('reset', help='Clear all filters')
    filter_set_p = filter_sub.add_parser('set', help='Set filter parameters')
    filter_set_p.add_argument('--min-price', type=float, default=None, help='Minimum price for discovery')
    filter_set_p.add_argument('--deny-exchanges', nargs='+', default=None, help='Denied exchanges')
    filter_set_p.add_argument('--exchanges', nargs='+', default=None, help='Allowed exchanges (exclusive)')
    filter_set_p.add_argument('--sec-types', nargs='+', default=None, help='Allowed sec types (exclusive)')
    filter_set_p.add_argument('--deny-sec-types', nargs='+', default=None, help='Denied sec types')
    filter_set_p.add_argument('--locations', nargs='+', default=None, help='Allowed IB locations (exclusive, e.g. STK.US.MAJOR)')
    filter_set_p.add_argument('--deny-locations', nargs='+', default=None, help='Denied IB locations (e.g. STK.CA)')

    # session (position sizing)
    session_p = sub.add_parser('session', help='Position sizing & session status',
                                epilog='Examples:\n'
                                       '  session                          # show config + portfolio + capacity\n'
                                       '  session set risk aggressive      # set risk level\n'
                                       '  session set base 3000            # set base position size\n'
                                       '  session set base_pct 0.03        # set base to 3% of net liq\n'
                                       '  session limits                   # show hard limits only\n'
                                       '  session reset                    # reset to config defaults',
                                formatter_class=fmt)
    session_sub = session_p.add_subparsers(dest='session_action')
    session_sub.add_parser('limits', help='Show hard limits')
    session_sub.add_parser('reset', help='Reset to config defaults')
    session_set_p = session_sub.add_parser('set', help='Set a session parameter')
    session_set_p.add_argument('key', choices=['risk', 'base', 'base_pct', 'daily_loss_limit'],
                                help='Parameter to set')
    session_set_p.add_argument('value', help='New value')

    # history
    bar_sizes = ('1 secs, 5 secs, 10 secs, 15 secs, 30 secs, '
                 '1 min, 2 mins, 3 mins, 5 mins, 10 mins, 15 mins, 20 mins, 30 mins, '
                 '1 hour, 2 hours, 3 hours, 4 hours, 8 hours, '
                 '1 day, 1 week, 1 month')
    hist_p = sub.add_parser('history', help='Download historical data',
                            epilog='Examples:\n'
                                   '  history list\n'
                                   '  history list --symbol AAPL\n'
                                   '  history list --bar_size "1 day"\n'
                                   '  history massive --symbol AAPL\n'
                                   '  history massive --universe nasdaq_top25 --prev_days 365\n'
                                   '  history massive --symbol AAPL --bar_size "1 hour" --prev_days 60\n'
                                   '  history ib --symbol AAPL --bar_size "1 min" --prev_days 5\n'
                                   '  history ib --universe portfolio --prev_days 10\n'
                                   '\n'
                                   f'Bar sizes: {bar_sizes}',
                            formatter_class=fmt)
    hist_sub = hist_p.add_subparsers(dest='hist_action')

    hist_list_p = hist_sub.add_parser('list', aliases=['ls'], help='List downloaded history in local store')
    hist_list_p.add_argument('--symbol', '-s', default=None, help='Filter by symbol or conId')
    hist_list_p.add_argument('--bar_size', '-b', type=_bar_size_arg, default=None, help='Filter by bar size (e.g. "1 day")')

    hist_massive_p = hist_sub.add_parser('massive', help='Download history from Massive.com')
    hist_massive_p.add_argument('--symbol', default=None, help='Single symbol to download')
    hist_massive_p.add_argument('--universe', default=None, help='Universe name to download')
    hist_massive_p.add_argument('--bar_size', type=_bar_size_arg, default='1 day', help='Bar size (default: "1 day")')
    hist_massive_p.add_argument('--prev_days', type=_days_arg, default=30, help='Days of history (default: 30)')
    hist_massive_p.add_argument('--force', action='store_true', help='Re-download the whole window even where bars exist (overwrites them) — repairs a bad stored bar, e.g. a partial session')

    hist_td_p = hist_sub.add_parser('twelvedata', aliases=['td'], help='Download history from TwelveData')
    hist_td_p.add_argument('--symbol', default=None, help='Single symbol to download')
    hist_td_p.add_argument('--universe', default=None, help='Universe name to download')
    hist_td_p.add_argument('--bar_size', type=_bar_size_arg, default='1 day', help='Bar size (default: "1 day")')
    hist_td_p.add_argument('--prev_days', type=_days_arg, default=30, help='Days of history (default: 30)')
    hist_td_p.add_argument('--force', action='store_true', help='Re-download the whole window even where bars exist (overwrites them) — repairs a bad stored bar, e.g. a partial session')

    hist_ib_p = hist_sub.add_parser('ib', help='Download history from Interactive Brokers')
    hist_ib_p.add_argument('--symbol', default=None, help='Single symbol to download')
    hist_ib_p.add_argument('--universe', default=None, help='Universe name to download')
    hist_ib_p.add_argument('--bar_size', type=_bar_size_arg, default='1 min', help='Bar size (default: "1 min")')
    hist_ib_p.add_argument('--prev_days', type=_days_arg, default=5, help='Days of history (default: 5)')
    hist_ib_p.add_argument('--force', action='store_true', help='Re-download the whole window even where bars exist (overwrites them) — repairs a bad stored bar, e.g. a partial session')
    hist_ib_p.add_argument('--ib_client_id', type=int, default=10, help='IB client ID (default: 10)')

    # financials
    fin_p = sub.add_parser('financials', aliases=['fin'], help='Financial statements from Massive.com',
                           epilog='Examples:\n'
                                  '  financials balance AAPL\n'
                                  '  financials income NVDA --timeframe annual --limit 8\n'
                                  '  financials cashflow MSFT\n'
                                  '  financials ratios AAPL\n'
                                  '  financials filing AAPL --section risk_factors\n'
                                  '  fin balance AAPL --limit 8 --timeframe annual',
                           formatter_class=fmt)
    fin_sub = fin_p.add_subparsers(dest='fin_action')

    fin_balance_p = fin_sub.add_parser('balance', help='Balance sheet')
    fin_balance_p.add_argument('symbol', type=_ticker_arg, help='Stock ticker (e.g. AAPL)')
    fin_balance_p.add_argument('--limit', type=_count_arg, default=4, help='Number of periods (default: 4)')
    fin_balance_p.add_argument('--timeframe', default='quarterly', choices=['quarterly', 'annual'],
                               help='Timeframe (default: quarterly)')
    fin_balance_p.add_argument('--source', choices=['massive', 'twelvedata'],
                               default=_src_default(['massive', 'twelvedata'], 'massive'),
                               help='Data source (default: %(default)s)')

    fin_income_p = fin_sub.add_parser('income', help='Income statement')
    fin_income_p.add_argument('symbol', type=_ticker_arg, help='Stock ticker (e.g. AAPL)')
    fin_income_p.add_argument('--limit', type=_count_arg, default=4, help='Number of periods (default: 4)')
    fin_income_p.add_argument('--timeframe', default='quarterly', choices=['quarterly', 'annual'],
                              help='Timeframe (default: quarterly)')
    fin_income_p.add_argument('--source', choices=['massive', 'twelvedata'],
                              default=_src_default(['massive', 'twelvedata'], 'massive'),
                              help='Data source (default: %(default)s)')

    fin_cashflow_p = fin_sub.add_parser('cashflow', help='Cash flow statement')
    fin_cashflow_p.add_argument('symbol', type=_ticker_arg, help='Stock ticker (e.g. AAPL)')
    fin_cashflow_p.add_argument('--limit', type=_count_arg, default=4, help='Number of periods (default: 4)')
    fin_cashflow_p.add_argument('--timeframe', default='quarterly', choices=['quarterly', 'annual'],
                                help='Timeframe (default: quarterly)')
    fin_cashflow_p.add_argument('--source', choices=['massive', 'twelvedata'],
                                default=_src_default(['massive', 'twelvedata'], 'massive'),
                                help='Data source (default: %(default)s)')

    fin_ratios_p = fin_sub.add_parser('ratios', help='Financial ratios (TTM)')
    fin_ratios_p.add_argument('symbol', type=_ticker_arg, help='Stock ticker (e.g. AAPL)')
    fin_ratios_p.add_argument('--source', choices=['massive', 'twelvedata'],
                              default=_src_default(['massive', 'twelvedata'], 'massive'),
                              help='Data source (default: %(default)s)')

    fin_filing_p = fin_sub.add_parser('filing', help='10-K filing sections (business, risk_factors)')
    fin_filing_p.add_argument('symbol', type=_ticker_arg, help='Stock ticker (e.g. AAPL)')
    fin_filing_p.add_argument('--section', default='business', choices=['business', 'risk_factors'],
                              help='Section (default: business)')
    fin_filing_p.add_argument('--limit', type=_count_arg, default=1, help='Number of filings (default: 1, most recent)')

    # news
    news_p = sub.add_parser('news', help='Market news from Polygon/Benzinga (headlines)',
                             epilog='Examples:\n'
                                    '  news                          # General market news\n'
                                    '  news AAPL                     # News for AAPL\n'
                                    '  news AAPL --limit 20          # More articles\n'
                                    '  news AAPL --source benzinga   # Use Benzinga source\n'
                                    '  news AAPL --detail            # Full article details + sentiment\n'
                                    '\n'
                                    '  See also: news-fetch / news-search / news-enrich (~/dev/scraper scraper service)',
                             formatter_class=fmt)
    news_p.add_argument('ticker', nargs='?', default=None, help='Ticker to filter (optional)')
    news_p.add_argument('--limit', type=_count_arg, default=10, help='Number of articles (default: 10)')
    news_p.add_argument('--source', default='polygon', choices=['polygon', 'benzinga'],
                         help='News source (default: polygon)')
    news_p.add_argument('--detail', action='store_true', default=False,
                         help='Show full article details with descriptions/sentiment')

    # ---- news-service (~/dev/scraper scraper) commands — top-level so they
    # don't conflict with `news`'s positional ticker arg. The scraper is
    # an OPTIONAL separate Docker stack at http://127.0.0.1:8089; commands
    # fail loudly with start instructions if it isn't running.
    news_fetch_p = sub.add_parser('news-fetch',
                                  help='Scrape one article URL via the local news service (~/dev/scraper at :8089)',
                                  epilog='Examples:\n'
                                         '  news-fetch https://www.reuters.com/markets/...\n'
                                         '  news-fetch https://www.ft.com/...       # paywall → archive.ph fallback\n'
                                         '  news-fetch URL --no-cache               # bypass local SQLite cache, fetch live\n',
                                  formatter_class=fmt)
    news_fetch_p.add_argument('url', help='Article URL to scrape')
    news_fetch_p.add_argument('--no-cache', dest='use_cache', action='store_false', default=True,
                              help="Don't replay a recent cached scrape — fetch live")
    news_fetch_p.add_argument('--no-archive', dest='allow_archive_fallback',
                              action='store_false', default=True,
                              help='Skip archive.ph fallback (faster but fails on paywalls)')

    news_search_p = sub.add_parser('news-search',
                                   help='Web search via the news service (DDG / Google / Google News)',
                                   epilog='Examples:\n'
                                          '  news-search "AMD earnings"\n'
                                          '  news-search "PLTR guidance" --engine google_news --limit 20\n',
                                   formatter_class=fmt)
    news_search_p.add_argument('query', nargs='+', help='Search query (quoted multi-word OK)')
    news_search_p.add_argument('--engine', default='google_news',
                               choices=['auto', 'ddg', 'google', 'google_news'],
                               help='Search engine (default: google_news for recency)')
    news_search_p.add_argument('--limit', type=_count_arg, default=10,
                               help='Max results (default: 10)')

    news_enrich_p = sub.add_parser('news-enrich',
                                   help='Search + scrape recent article bodies for a ticker (via ~/dev/scraper)',
                                   epilog='Examples:\n'
                                          '  news-enrich AAPL              # top 5 article bodies\n'
                                          '  news-enrich BHP --exchange ASX --limit 3\n',
                                   formatter_class=fmt)
    news_enrich_p.add_argument('ticker', help='Ticker symbol')
    news_enrich_p.add_argument('--limit', type=_count_arg, default=5,
                               help='Max articles to scrape (default: 5)')
    news_enrich_p.add_argument('--exchange', default=None,
                               help='Exchange hint for the search query (e.g. ASX, SEHK)')

    news_universe_p = sub.add_parser('news-universe',
                                     help='Pre-market news hunt across a universe — fetch recent articles for every symbol',
                                     epilog='Examples:\n'
                                            '  news-universe asx                           # all 53 ASX symbols, last 24h\n'
                                            '  news-universe asx --since-hours 12          # tighter window, pre-open\n'
                                            '  news-universe downloads --limit 3 --since-hours 24\n'
                                            '  news-universe asx --concurrency 8 --max-symbols 20  # faster, partial\n'
                                            '\n'
                                            'Output: one row per ticker that has news in the window. Sorted by article count.\n'
                                            'Tickers with no fresh news are omitted (use --show-empty to include).\n',
                                     formatter_class=fmt)
    news_universe_p.add_argument('universe', help='Universe name (mmr universe list)')
    news_universe_p.add_argument('--limit', type=_count_arg, default=2,
                                 help='Max articles per ticker (default: 2)')
    news_universe_p.add_argument('--since-hours', type=int, default=24,
                                 help='Only include articles published within last N hours (default: 24). '
                                      'Pass 0 to disable the time filter.')
    news_universe_p.add_argument('--max-symbols', type=int, default=0,
                                 help='Cap the number of symbols scanned (default: 0 = all). '
                                      'Use to limit IB pacing / time when iterating.')
    news_universe_p.add_argument('--concurrency', type=int, default=4,
                                 help='Parallel scrape requests (default: 4). Higher = faster but more news-service load.')
    news_universe_p.add_argument('--exchange', default=None,
                                 help='Exchange hint added to search query for all tickers (e.g. ASX, SEHK)')
    news_universe_p.add_argument('--show-empty', action='store_true', default=False,
                                 help='Include tickers with no fresh news (default: hide them)')
    news_universe_p.add_argument('--no-bodies', dest='include_bodies', action='store_false', default=True,
                                 help='Headlines only — skip the article scrape (much faster, ~10s vs ~3min for 53 syms)')

    # options
    opt_p = sub.add_parser('options', aliases=['opt'], help='Options data and trading',
                           epilog='Examples:\n'
                                  '  options expirations AAPL\n'
                                  '  options chain AAPL\n'
                                  '  options chain AAPL -e 3m --type call\n'
                                  '  options chain AAPL -e 2027-03-19 --strike-min 200 --strike-max 250\n'
                                  '  options snapshot O:AAPL270319C00250000\n'
                                  '  options implied AAPL                    # defaults to ~3 months\n'
                                  '  options implied AAPL -e 90d\n'
                                  '  options implied AAPL -e 6m\n'
                                  '  options buy AAPL -e 3m -s 250 -r C -q 5 --market\n'
                                  '  options sell AAPL -e 2027-03-19 -s 250 -r C -q 5 --limit 3.50',
                           formatter_class=fmt)
    opt_sub = opt_p.add_subparsers(dest='opt_action')

    opt_exp_p = opt_sub.add_parser('expirations', aliases=['exp'], help='List expiration dates')
    opt_exp_p.add_argument('symbol', type=_ticker_arg, help='Underlying symbol')

    opt_chain_p = opt_sub.add_parser('chain', help='Options chain snapshot')
    opt_chain_p.add_argument('symbol', type=_ticker_arg, help='Underlying symbol')
    opt_chain_p.add_argument('-e', '--expiration', default=None,
                             help='Expiration: YYYY-MM-DD, or relative like "90d", "3m" (default: nearest)')
    opt_chain_p.add_argument('--type', dest='contract_type', default=None, choices=['call', 'put'],
                             help='Filter by call or put')
    opt_chain_p.add_argument('--strike-min', type=float, default=None, help='Minimum strike price')
    opt_chain_p.add_argument('--strike-max', type=float, default=None, help='Maximum strike price')

    opt_snap_p = opt_sub.add_parser('snapshot', aliases=['snap'], help='Single option contract detail')
    opt_snap_p.add_argument('ticker', help='Option ticker (e.g. O:AAPL270319C00250000)')

    opt_impl_p = opt_sub.add_parser('implied', help='Implied probability distribution')
    opt_impl_p.add_argument('symbol', type=_ticker_arg, help='Underlying symbol')
    opt_impl_p.add_argument('-e', '--expiration', default=None,
                             help='Expiration: YYYY-MM-DD, or relative like "90d", "3m" (default: ~3 months)')
    opt_impl_p.add_argument('--risk-free-rate', type=float, default=0.05, help='Risk-free rate (default: 0.05)')

    opt_buy_p = opt_sub.add_parser('buy', help='Buy option contracts')
    opt_buy_p.add_argument('symbol', type=_ticker_arg, help='Underlying symbol')
    opt_buy_p.add_argument('-e', '--expiration', required=True,
                            help='Expiration: YYYY-MM-DD, or relative like "90d", "3m"')
    opt_buy_p.add_argument('-s', '--strike', type=float, required=True, help='Strike price')
    opt_buy_p.add_argument('-r', '--right', required=True, choices=['C', 'P'], help='C for call, P for put')
    opt_buy_p.add_argument('-q', '--quantity', type=float, required=True, help='Number of contracts')
    opt_buy_p.add_argument('--market', action='store_true', default=False, help='Market order')
    opt_buy_p.add_argument('--limit', type=float, default=None, help='Limit price per contract')

    opt_sell_p = opt_sub.add_parser('sell', help='Sell option contracts')
    opt_sell_p.add_argument('symbol', type=_ticker_arg, help='Underlying symbol')
    opt_sell_p.add_argument('-e', '--expiration', required=True,
                            help='Expiration: YYYY-MM-DD, or relative like "90d", "3m"')
    opt_sell_p.add_argument('-s', '--strike', type=float, required=True, help='Strike price')
    opt_sell_p.add_argument('-r', '--right', required=True, choices=['C', 'P'], help='C for call, P for put')
    opt_sell_p.add_argument('-q', '--quantity', type=float, required=True, help='Number of contracts')
    opt_sell_p.add_argument('--market', action='store_true', default=False, help='Market order')
    opt_sell_p.add_argument('--limit', type=float, default=None, help='Limit price per contract')

    # forex
    fx_p = sub.add_parser('forex', aliases=['fx'], help='Forex data (IB or Massive.com)',
                           epilog='Examples:\n'
                                  '  forex snapshot EURUSD              # via IB (default)\n'
                                  '  forex snapshot EURUSD --source massive\n'
                                  '  forex quote EUR USD                # via IB (default)\n'
                                  '  forex quote EUR USD --source massive\n'
                                  '  forex snapshot-all                 # Massive only\n'
                                  '  forex movers                       # Massive only\n'
                                  '  forex movers --losers\n'
                                  '  forex convert EUR USD 1000',
                           formatter_class=fmt)
    fx_sub = fx_p.add_subparsers(dest='fx_action')

    fx_snap_p = fx_sub.add_parser('snapshot', aliases=['snap'], help='Forex pair snapshot')
    fx_snap_p.add_argument('pair', help='Currency pair (e.g. EURUSD)')
    fx_snap_p.add_argument('--source', choices=['ib', 'massive', 'twelvedata'],
                           default=_src_default(['ib', 'massive', 'twelvedata'], 'ib'),
                            help='Data source (default: %(default)s)')

    fx_sub.add_parser('snapshot-all', help='All forex pair snapshots (Massive only)')

    fx_movers_p = fx_sub.add_parser('movers', help='Top forex movers (Massive only)')
    fx_movers_p.add_argument('--losers', action='store_true', default=False, help='Show losers instead of gainers')

    fx_quote_p = fx_sub.add_parser('quote', help='Last forex quote')
    fx_quote_p.add_argument('from_currency', help='From currency (e.g. EUR)')
    fx_quote_p.add_argument('to_currency', help='To currency (e.g. USD)')
    fx_quote_p.add_argument('--source', choices=['ib', 'massive', 'twelvedata'],
                            default=_src_default(['ib', 'massive', 'twelvedata'], 'ib'),
                             help='Data source (default: %(default)s)')

    fx_convert_p = fx_sub.add_parser('convert', help='Currency conversion (Massive only)')
    fx_convert_p.add_argument('from_currency', help='From currency (e.g. EUR)')
    fx_convert_p.add_argument('to_currency', help='To currency (e.g. USD)')
    fx_convert_p.add_argument('amount', type=_amount_arg, help='Amount to convert')
    fx_convert_p.add_argument('--source', choices=['massive', 'twelvedata'],
                              default=_src_default(['massive', 'twelvedata'], 'massive'),
                              help='Data source (default: %(default)s). twelvedata uses TD\'s '
                                   '/currency_conversion endpoint.')

    # movers
    movers_p = sub.add_parser('movers', help='Top market movers (Massive.com or TwelveData)')
    movers_p.add_argument('--market', '-m', default='stocks',
                           choices=['stocks', 'crypto'],      # neither vendor has any other (404, 2026-12-22)
                           help='Market type (default: stocks)')
    movers_p.add_argument('--losers', action='store_true', default=False,
                           help='Show losers instead of gainers')
    movers_p.add_argument('--detail', action='store_true', default=False,
                           help='Enrich with company name, ratios, and news (card view; Massive only)')
    movers_p.add_argument('--num', '-n', type=_count_arg, default=20,
                           help='Number of results (default: 20)')
    movers_p.add_argument('--source', choices=['massive', 'twelvedata'],
                          default=_src_default(['massive', 'twelvedata'], 'massive'),
                           help='Data source (default: %(default)s)')

    # scan
    scan_p = sub.add_parser('scan', help='IB market scanner',
                             epilog='Examples:\n'
                                    '  scan                            # Top gainers (default)\n'
                                    '  scan losers                     # Top losers\n'
                                    '  scan active                     # Most active by volume\n'
                                    '  scan hot-volume                 # Hot by volume change\n'
                                    '  scan --scan-code HOT_BY_OPT_VOLUME\n'
                                    '  scan gainers --above-price 10 --num 30\n'
                                    '  scan --instrument ETF.EQ.US --location ETF.EQ.US.MAJOR',
                             formatter_class=fmt)
    scan_p.add_argument('preset', nargs='?', default=None,
                         help='Preset: gainers, losers, active, hot-volume, hot-price')
    scan_p.add_argument('--scan-code', default=None,
                         help='Raw IB scan code (overrides preset)')
    scan_p.add_argument('--instrument', default='STK',
                         help='Instrument type (default: STK)')
    scan_p.add_argument('--location', default='STK.US.MAJOR',
                         help='Location code (default: STK.US.MAJOR)')
    scan_p.add_argument('--num', '-n', type=_count_arg, default=20,
                         help='Number of results (default: 20)')
    scan_p.add_argument('--above-price', type=float, default=0.0,
                         help='Min price filter')
    scan_p.add_argument('--above-volume', type=int, default=0,
                         help='Min volume filter')
    scan_p.add_argument('--market-cap-above', type=float, default=0.0,
                         help='Min market cap filter')
    scan_p.add_argument('--include-all', dest='include_all', action='store_true', default=False,
                         help='Keep rights, warrants and units (IB stockType RIGHT/WARRANT/'
                              'UNIT, e.g. "NMZ RT"); excluded by default')
    scan_p.add_argument('--list-locations', action='store_true', default=False,
                         help='Diagnostic: list every scanner location code this '
                              'account is authorised for, then exit. Use when '
                              'error 162 says your location is not configured.')

    # ideas
    ideas_p = sub.add_parser('ideas', aliases=['scan-ideas'], help='Scan for trading ideas',
                              epilog='Examples:\n'
                                     '  ideas                             # Momentum scan (default, US/Massive)\n'
                                     '  ideas gap-up                      # Gap-up scan\n'
                                     '  ideas momentum --tickers AAPL MSFT AMD NVDA\n'
                                     '  ideas mean-reversion --universe sp500\n'
                                     '  ideas gap-up --min-price 10\n'
                                     '  ideas volatile --num 25\n'
                                     '  ideas --presets                   # List all presets\n'
                                     '  ideas momentum --detail           # With fundamentals + news\n'
                                     '  ideas momentum --location STK.AU.ASX  # ASX (IB-backed)\n'
                                     '  ideas gap-up --location STK.CA        # Canada (IB-backed)',
                              formatter_class=fmt)
    ideas_p.add_argument('preset', nargs='?', default='momentum',
                          help='Preset: momentum, gap-up, gap-down, mean-reversion, breakout, volatile')
    ideas_p.add_argument('--tickers', '-t', nargs='+', default=None,
                          help='Explicit ticker list to scan')
    ideas_p.add_argument('--universe', '-u', default=None,
                          help='Universe name to scan')
    ideas_p.add_argument('--num', '-n', type=_count_arg, default=15,
                          help='Top N results (default: 15)')
    ideas_p.add_argument('--min-price', type=float, default=None,
                          help='Override min price filter')
    ideas_p.add_argument('--max-price', type=float, default=None,
                          help='Override max price filter')
    ideas_p.add_argument('--min-volume', type=int, default=None,
                          help='Override min volume filter')
    ideas_p.add_argument('--min-change', type=float, default=None,
                          help='Override min change%% filter')
    ideas_p.add_argument('--max-change', type=float, default=None,
                          help='Override max change%% filter')
    ideas_p.add_argument('--presets', action='store_true', default=False,
                          help='List all available presets and exit')
    ideas_p.add_argument('--detail', action='store_true', default=False,
                          help='Enrich with fundamentals + news (shortcut for --fundamentals --news)')
    ideas_p.add_argument('--fundamentals', '-f', action='store_true', default=False,
                          help='Enrich results with financial ratios (PE, D/E, ROE, etc.)')
    ideas_p.add_argument('--news', action='store_true', default=False,
                          help='Enrich results with latest news headline and sentiment')
    ideas_p.add_argument('--news-bodies', dest='news_bodies', action='store_true', default=False,
                          help='Fetch full article bodies via the local news service '
                               '(~/dev/scraper at :8089) for the top N results — answers '
                               '"WHY is it moving?". Set --news-bodies-limit to control N.')
    ideas_p.add_argument('--news-bodies-limit', dest='news_bodies_limit', type=int, default=3,
                          help='How many top-ranked symbols to enrich with article bodies (default: 3)')
    ideas_p.add_argument('--location', '-l', default=None,
                          help='IB market location (e.g. STK.AU.ASX, STK.CA, STK.HK.SEHK)')
    ideas_p.add_argument('--source', choices=['massive', 'twelvedata'],
                         default=_src_default(['massive', 'twelvedata'], 'massive'),
                          help='Data source for US equities (default: %(default)s). '
                               'Ignored when --location is set (IB path).')
    _etp_grp = ideas_p.add_mutually_exclusive_group()
    _etp_grp.add_argument('--include-etp', dest='etp_mode', action='store_const',
                          const='none', default='leveraged',
                          help='Keep leveraged/inverse ETPs (UVXY, SQQQ, ...), which are '
                               'excluded by default. ETP-ness comes from the data '
                               "source's instrument metadata (TwelveData ETF list, Massive "
                               'type, IB stockType) plus a curated safety-net list')
    _etp_grp.add_argument('--exclude-all-etp', dest='etp_mode', action='store_const',
                          const='all',
                          help='Exclude EVERY ETF/ETN/ETP, not just leveraged/inverse ones')

    # propose
    propose_p = sub.add_parser('propose', help='Create a trade proposal',
                                epilog='Examples:\n'
                                       '  propose AMD BUY --market --quantity 100 --bracket 180 150\n'
                                       '  propose AMD BUY --limit 165 --amount 5000 --trailing-stop-pct 2.0 --tif GTC\n'
                                       '  propose AAPL SELL --market --quantity 50 --stop-loss 140\n'
                                       '  propose AMD BUY --market --quantity 10 --reasoning "Breakout above resistance"\n'
                                       '  propose F BUY --expiration 2027-01-15 --strike 12.5 --right C --quantity 2 --limit 0.35\n'
                                       '                                # ONE option contract: 2 contracts, a limit per unit',
                                formatter_class=fmt)
    propose_p.add_argument('symbol', type=_ticker_arg, help='Symbol to trade')
    propose_p.add_argument('action', choices=['BUY', 'SELL'], help='BUY or SELL')
    propose_p.add_argument('--quantity', '-q', type=float, default=None, help='Number of shares')
    propose_p.add_argument('--amount', '-a', type=float, default=None, help=_AMOUNT_HELP)
    propose_p.add_argument('--market', action='store_true', default=False, help='Market order (default)')
    propose_p.add_argument('--limit', type=float, default=None, help='Limit price')
    propose_p.add_argument('--bracket', nargs=2, type=float, metavar=('TP', 'SL'),
                            default=None, help='Bracket order: take-profit and stop-loss prices')
    propose_p.add_argument('--trailing-stop-pct', type=float, default=None,
                            help='Trailing stop by percent (e.g. 2.0 = 2%%)')
    propose_p.add_argument('--trailing-stop-amt', type=float, default=None,
                            help='Trailing stop by fixed dollar amount')
    propose_p.add_argument('--stop-loss', type=float, default=None, help='Stop-loss price only')
    propose_p.add_argument('--tif', default='DAY', choices=['DAY', 'GTC', 'GTD', 'IOC', 'OPG'],
                            help='Time in force (default: DAY)')
    propose_p.add_argument('--no-outside-rth', action='store_true', default=False,
                            help='Disable extended hours (default: outside RTH enabled)')
    propose_p.add_argument('--overnight', action='store_true', default=False,
                            help='Let an OPENING limit order trade in the US overnight session (20:00-04:00 ET). '
                                 'Approved there without this it is refused: it would be live at once against '
                                 'a thin book. --no-outside-rth rests it until the regular session instead')
    propose_p.add_argument('--reasoning', default='', help='Why this trade')
    propose_p.add_argument('--confidence', type=_number_between(0, 1), default=0.0, help='Confidence 0-1')
    propose_p.add_argument('--thesis', default='', help='Short thesis label')
    propose_p.add_argument('--source', default='manual', help='Source label (manual, llm, scanner)')
    propose_p.add_argument('--enrich-news', dest='enrich_news', action='store_true', default=False,
                           help='Fetch top news articles for the symbol via the news service '
                                '(~/dev/scraper at :8089) and append a "News context" section to '
                                '--reasoning. Useful when an LLM will review the proposal — '
                                'gives them the why behind the move. Requires news service running.')
    propose_p.add_argument('--enrich-news-limit', type=int, default=3,
                           help='Number of articles to attach when --enrich-news is set (default: 3)')
    propose_p.add_argument('--sectype', default='STK', help='Security type (STK, CASH, OPT, etc.)')
    propose_p.add_argument('--exchange', default='', help='Exchange hint (e.g. ASX, TSE, SEHK)')
    propose_p.add_argument('--currency', default='', help='Currency hint (e.g. AUD, JPY, HKD)')
    propose_p.add_argument('--group', default='', help='Position group name (e.g. mining, tech)')
    propose_p.add_argument('--expiration', '-e', default=None,
                           help='OPTION: the expiration, YYYY-MM-DD (with --strike and --right this proposes ONE '
                                'option contract of the symbol; --quantity is then a number of contracts)')
    propose_p.add_argument('--strike', '-s', type=float, default=None, help='OPTION: the strike price')
    propose_p.add_argument('--right', '-r', default=None, help='OPTION: C (call) or P (put)')
    propose_p.add_argument('--trading-class', dest='trading_class', default='',
                           help='OPTION: the trading class, when one expiration, strike and right name more than '
                                'one contract (an adjusted series beside the standard one)')

    # proposals
    proposals_p = sub.add_parser('proposals', help='List or view trade proposals',
                                  epilog='Examples:\n'
                                         '  proposals                    # List pending proposals\n'
                                         '  proposals --all              # All statuses\n'
                                         '  proposals --status EXECUTED  # Filter by status\n'
                                         '  proposals show 3             # Full detail for proposal #3\n'
                                         '  proposals expire --dry-run   # What would expire (TTL: proposal_ttl_hours)\n'
                                         '  proposals expire --older-than 1  # Expire PENDING older than 1h',
                                  formatter_class=fmt)
    proposals_sub = proposals_p.add_subparsers(dest='proposals_action')
    proposals_show_p = proposals_sub.add_parser('show', help='Show full proposal detail')
    proposals_show_p.add_argument('proposal_id', type=int, help='Proposal ID')
    proposals_expire_p = proposals_sub.add_parser(
        'expire', help='Expire stale PENDING proposals (older than proposal_ttl_hours, default 24h)')
    proposals_expire_p.add_argument('--older-than', type=float, default=None, metavar='HOURS',
                                    help='Override the TTL for this sweep (hours)')
    proposals_expire_p.add_argument('--dry-run', action='store_true', default=False,
                                    help='List what would expire without changing anything')
    proposals_p.add_argument('--status', default=None, type=str.upper,
                             choices=['PENDING', 'APPROVED', 'EXECUTED', 'REJECTED', 'EXPIRED', 'FAILED'],
                             help='Filter by status')
    proposals_p.add_argument('--all', action='store_true', default=False, help='Show all statuses')
    proposals_p.add_argument('--limit', type=_count_arg, default=50, help='Max results (default: 50)')

    # approve
    approve_p = sub.add_parser('approve', help='Approve and execute a trade proposal',
                                epilog='Examples:\n'
                                       '  approve 3                    # Execute proposal #3\n'
                                       '  approve --all                # Execute all pending proposals',
                                formatter_class=fmt)
    approve_p.add_argument('proposal_id', type=int, nargs='?', default=None, help='Proposal ID to approve')
    approve_p.add_argument('--all', action='store_true', default=False, help='Approve all pending proposals')
    approve_p.add_argument('--approver-key', default=None,
                           help='Out-of-band approver key for the server-side notional tier '
                                '(only needed when the order notional exceeds the operator '
                                'threshold; falls back to MMR_APPROVER_KEY env). Never store '
                                'this on a surface a proposer can read.')

    # reject
    reject_p = sub.add_parser('reject', help='Reject a trade proposal',
                               epilog='Examples:\n'
                                      '  reject 3\n'
                                      '  reject 3 --reason "Changed thesis"\n'
                                      '  reject --all                 # Reject all pending proposals',
                               formatter_class=fmt)
    reject_p.add_argument('proposal_id', type=int, nargs='?', default=None, help='Proposal ID to reject')
    reject_p.add_argument('--all', action='store_true', default=False, help='Reject all pending proposals')
    reject_p.add_argument('--reason', default='', help='Rejection reason')

    # group (position groups)
    group_p = sub.add_parser('group', help='Manage position groups',
                              epilog='Examples:\n'
                                     '  group list                              # groups with member counts + allocation\n'
                                     '  group create mining --budget 20         # 20% max allocation\n'
                                     '  group delete mining\n'
                                     '  group show mining                       # members + allocation\n'
                                     '  group add mining BHP RIO FMG\n'
                                     '  group remove mining BHP\n'
                                     '  group set mining --budget 25',
                              formatter_class=fmt)
    group_sub = group_p.add_subparsers(dest='group_action')
    group_sub.add_parser('list', help='List all groups with member counts')
    group_create_p = group_sub.add_parser('create', help='Create a new group')
    group_create_p.add_argument('name', help='Group name')
    group_create_p.add_argument('--budget', type=_number_between(0, 100), default=0.0, help='Max allocation %% (e.g. 20 = 20%%)')
    group_create_p.add_argument('--description', default='', help='Group description')
    group_delete_p = group_sub.add_parser('delete', help='Delete a group')
    group_delete_p.add_argument('name', help='Group name')
    group_show_p = group_sub.add_parser('show', help='Show group details')
    group_show_p.add_argument('name', help='Group name')
    group_add_p = group_sub.add_parser('add', help='Add symbols to a group')
    group_add_p.add_argument('name', help='Group name')
    group_add_p.add_argument('symbols', nargs='+', help='Symbols to add')
    group_remove_p = group_sub.add_parser('remove', help='Remove a symbol from a group')
    group_remove_p.add_argument('name', help='Group name')
    group_remove_p.add_argument('symbol', help='Symbol to remove')
    group_set_p = group_sub.add_parser('set', help='Update group settings')
    group_set_p.add_argument('name', help='Group name')
    group_set_p.add_argument('--budget', type=_number_between(0, 100), default=None, help='Max allocation %% (e.g. 25 = 25%%)')
    group_set_p.add_argument('--description', default=None, help='Group description')

    # portfolio-risk
    prisk_p = sub.add_parser('portfolio-risk', aliases=['prisk'], help='Portfolio risk analysis',
                              epilog='Examples:\n'
                                     '  portfolio-risk                  # full risk report\n'
                                     '  --json portfolio-risk           # JSON for LLM consumption',
                              formatter_class=fmt)

    sub.add_parser('reconcile', help='Reconcile proposals + positions against live IB (report-only)',
                   epilog='Examples:\n'
                          '  reconcile           # divergence report vs broker truth\n'
                          '  reconcile --json    # JSON for LLM consumption',
                   formatter_class=fmt)

    # reservations — the server-side capacity ledger behind "DEFERRED: ...
    # reserved by unconfirmed earlier sends". A reservation with no broker
    # evidence holds its shares until an operator settles it; this is that tool.
    res_p = sub.add_parser('reservations',
                           help='Server-side physical order reservations (capacity held by working or '
                                'unconfirmed sends); `settle` releases one with no broker evidence',
                           epilog='Examples:\n'
                                  '  reservations                       # blocking + working reservations\n'
                                  '  reservations list --all            # include settled\n'
                                  '  reservations settle INTENT 1 4711 --reason "no order at IB after 09/14 restart" --attest',
                           formatter_class=fmt)
    res_sub = res_p.add_subparsers(dest='res_action')
    res_list_p = res_sub.add_parser('list', help='List reservations (default)')
    res_list_p.add_argument('--all', action='store_true', help='Include settled reservations')
    res_list_p.add_argument('--account', default=None, help='Account filter (default: the pinned account)')
    res_settle_p = res_sub.add_parser('settle',
                                      help='Operator settlement of a reservation with no matching broker observation')
    res_settle_p.add_argument('intent_id', help='Intent id (from `reservations`)')
    res_settle_p.add_argument('client_id', type=int, help='IB client id of the reservation')
    res_settle_p.add_argument('order_id', type=int, help='Reserved broker order id')
    res_settle_p.add_argument('--reason', required=True,
                              help='Why you know this send produced no executable order at IB')
    res_settle_p.add_argument('--attest', action='store_true',
                              help='Required: you checked `mmr orders`/`mmr trades` and IB has no such order')

    # restore-ack — the deliberate human act that clears a restore marker.
    ack_p = sub.add_parser('restore-ack',
                           help='Acknowledge a restore-time BROKER_RECONCILIATION_REQUIRED marker after '
                                'reviewing broker truth (re-enables opening); --status to inspect only',
                           epilog='Examples:\n'
                                  '  restore-ack --status\n'
                                  '  restore-ack --reason "positions/orders reconciled against IB 2026-09-14" --attest',
                           formatter_class=fmt)
    ack_p.add_argument('--status', action='store_true', help='Show the marker state without changing it')
    ack_p.add_argument('--reason', default=None, help='What was reconciled and how (recorded in the audit event)')
    ack_p.add_argument('--attest', action='store_true',
                       help='Required with --reason: you have reconciled positions, orders and executions against IB')

    # portfolio-snapshot (compact JSON for LLM loop)
    sub.add_parser('portfolio-snapshot', aliases=['psnap'], help='Compact portfolio snapshot (JSON)')

    # portfolio-diff (delta since last snapshot)
    sub.add_parser('portfolio-diff', aliases=['pdiff'], help='Portfolio changes since last snapshot (JSON)')

    # stream
    stream_p = sub.add_parser('stream', help='Stream live ticks from Massive.com',
                              epilog='Examples:\n'
                                     '  stream AAPL MSFT AMD\n'
                                     '  stream AAPL --trades\n'
                                     '  stream NVDA --delayed\n'
                                     '  stream --universe sp500\n'
                                     '  stream EURUSD GBPUSD --feed forex\n'
                                     '  stream EURUSD --feed forex --quotes',
                              formatter_class=fmt)
    stream_p.add_argument('symbols', nargs='*', help='Symbols to stream')
    stream_p.add_argument('--universe', '-u', default=None, help='Universe name to stream')
    stream_p.add_argument('--trades', action='store_true', default=False, help='Stream trades instead of aggs')
    stream_p.add_argument('--delayed', action='store_true', default=False, help='Use delayed feed')
    stream_p.add_argument('--feed', default=None,
                           choices=['stocks', 'forex', 'crypto', 'options', 'indices', 'futures'],
                           help='Market feed (default: from config)')
    stream_p.add_argument('--quotes', action='store_true', default=False, help='Stream bid/ask quotes (forex)')

    # universe
    uni_p = sub.add_parser('universe', aliases=['u'], help='Manage universes',
                           epilog='Examples:\n'
                                  '  universe list\n'
                                  '  universe show nasdaq_top25\n'
                                  '  universe create my_watchlist\n'
                                  '  universe add my_watchlist AAPL MSFT AMD NVDA\n'
                                  '  universe remove my_watchlist MSFT\n'
                                  '  universe import my_watchlist symbols.csv\n'
                                  '  universe delete my_watchlist',
                           formatter_class=fmt)
    uni_sub = uni_p.add_subparsers(dest='uni_action')
    uni_sub.add_parser('list', help='List all universes with symbol counts')
    uni_show_p = uni_sub.add_parser('show', help='Show symbols in a universe')
    uni_show_p.add_argument('name', help='Universe name')
    uni_create_p = uni_sub.add_parser('create', help='Create an empty universe')
    uni_create_p.add_argument('name', help='Universe name')
    uni_delete_p = uni_sub.add_parser('delete', help='Delete a universe')
    uni_delete_p.add_argument('name', help='Universe name')
    uni_add_p = uni_sub.add_parser('add', help='Resolve via IB and add symbols',
                                     epilog='Examples:\n'
                                            '  universe add tech AAPL MSFT AMD --currency USD\n'
                                            '  universe add asx_watch BHP RIO STO WDS --exchange ASX --currency AUD\n'
                                            '  universe add hk_watch 700 5 --exchange SEHK --currency HKD')
    uni_add_p.add_argument('name', help='Universe name')
    uni_add_p.add_argument('symbols', nargs='+', help='Symbols to add')
    uni_add_p.add_argument('--exchange', default='',
                             help='Exchange hint for non-US listings (e.g. ASX, SEHK, TSE)')
    uni_add_p.add_argument('--currency', default='',
                             help='Currency hint (e.g. AUD, HKD, JPY)')
    uni_add_p.add_argument('--sectype', default='STK',
                             help='Security type (default: STK)')
    uni_remove_p = uni_sub.add_parser('remove', help='Remove a symbol from a universe')
    uni_remove_p.add_argument('name', help='Universe name')
    uni_remove_p.add_argument('symbol', help='Symbol to remove')
    uni_remove_p.add_argument('--conid', type=int, default=None,
                              help='The listing to remove, by conId: needed when the symbol has '
                                   'two listings in that universe')
    uni_import_p = uni_sub.add_parser('import', help='Bulk import from CSV file')
    uni_import_p.add_argument('name', help='Universe name')
    uni_import_p.add_argument('csv_file', help='Path to CSV file')

    # backtest
    bt_p = sub.add_parser('backtest', aliases=['bt'], help='Backtest a strategy (local, no service needed)',
                          epilog='Examples:\n'
                                 '  backtest -s strategies/my_strategy.py --class MyStrategy --conids 4391\n'
                                 '  bt -s strategies/smi.py --class SMI --conids 4391 265598 --days 180\n'
                                 '  bt -s strategies/smi.py --class SMI --universe portfolio',
                          formatter_class=fmt)
    bt_p.add_argument('-s', '--strategy', required=True, help='Path to strategy .py file')
    bt_p.add_argument('--class', dest='class_name', required=True, help='Strategy class name')
    bt_p.add_argument('--conids', type=int, nargs='+', default=None, help='Contract IDs to backtest')
    bt_p.add_argument('--universe', default=None, help='Universe name (resolve conids from universe)')
    bt_p.add_argument('--days', type=_days_arg, default=365, help='Days of history (default: 365)')
    bt_p.add_argument('--capital', type=float, default=100000, help='Initial capital (default: 100000)')
    bt_p.add_argument('--bar-size', type=_bar_size_arg, default='1 min', help='Bar size (default: "1 min")')
    bt_p.add_argument('--slippage-model', default='fixed',
                      choices=['zero', 'fixed', 'sqrt', 'volatility'],
                      help='Slippage model (default: fixed)')
    bt_p.add_argument('--slippage-bps', type=float, default=1.0,
                      help='BPS for fixed model (default: 1.0)')
    _add_commission_argument(bt_p)
    # Saved by default so `backtests show` can compute statistical-
    # confidence tests (PSR, t-stat, bootstrap CIs, distribution stats,
    # losing-streak MC). Opt out with --no-save-trades for disk-tight runs.
    bt_p.add_argument('--no-save-trades', dest='save_trades',
                      action='store_false', default=True,
                      help='Skip persisting trade list + equity curve '
                           '(smaller DB; disables statistical-confidence '
                           'tests in `backtests show`)')
    bt_p.add_argument('--note', default='',
                      help='Free-text note attached to the saved run (for later query/compare)')
    bt_p.add_argument('--no-save', action='store_true', default=False,
                      help='Do not persist this run to the backtest history store')
    # --param KEY=VALUE overrides a strategy class attribute before the run.
    # Use --params '{"K":V,...}' for JSON input (easier for sweeps).
    bt_p.add_argument('--param', action='append', default=[], metavar='KEY=VALUE',
                      help='Override a strategy parameter (class attribute). '
                           'Repeatable: --param EMA_PERIOD=15 --param BAND_MULT=1.5')
    bt_p.add_argument('--params', default=None, metavar='JSON',
                      help='JSON object of param overrides '
                           '(e.g. \'{"EMA_PERIOD":15,"BAND_MULT":1.5}\'). '
                           'Merged with --param entries; --param wins on conflict.')
    bt_p.add_argument('--summary-only', action='store_true', default=False,
                      help='JSON output: skip the trades and equity-curve arrays '
                           '(keeps summary + run_id). Trades are still persisted '
                           'to the DB for `backtests show` unless --no-save-trades.')
    bt_p.add_argument('--sweep-id', type=int, default=None,
                      help='Internal: parent sweep id when invoked by '
                           '`mmr sweep run`. Persisted on the backtest row so '
                           '`backtests list --sweep <id>` can reconstruct the '
                           'leaderboard.')
    bt_p.add_argument('--live-semantics', action='store_true', default=False,
                      help='Execute with AutoExecutor semantics: no pyramiding '
                           '(BUY while holding is refused), fixed per-trade '
                           'notional (non-compounding), 300s re-open cooldown. '
                           'Default (legacy) mode pyramids and compounds — '
                           'validate deployment candidates with this flag.')
    bt_p.add_argument('--execution-mode', default=None,
                      choices=['accumulate', 'live', 'pyramid_fixed'],
                      help='Explicit execution semantics (overrides '
                           '--live-semantics). pyramid_fixed = stacking '
                           'allowed but every lot is the fixed notional — '
                           'isolates pyramiding from compounding.')
    bt_p.add_argument('--trade-notional', type=float, default=None,
                      help='Per-trade $ in live/pyramid_fixed modes '
                           '(default: 2%% of --capital)')
    bt_p.add_argument('--pyramid-max-adds', type=int, default=None,
                      help='pyramid_fixed mode: cap adds after the initial '
                           'entry (default unbounded). Mirrors the live '
                           'executor pyramid_max_adds.')

    # sweep — declarative, cron-able nightly sweep from a YAML manifest.
    # Unlike bt-sweep (single strategy, one-shot CLI) this handles many
    # strategies + symbol/param grids, persists a parent `sweeps` row,
    # runs with real subprocess concurrency, and drops a morning digest.
    swp_p = sub.add_parser('sweep', help='Run / list / show declarative sweeps (cron-ready)',
                            epilog='Examples:\n'
                                   '  sweep run nightly.yaml          # execute a manifest\n'
                                   '  sweep run nightly.yaml --dry-run  # expand + estimate, no execute\n'
                                   '  sweep list                      # history of past sweeps\n'
                                   '  sweep show 7                    # leaderboard of sweep #7\n',
                            formatter_class=fmt)
    swp_sub = swp_p.add_subparsers(dest='sweep_action')

    swp_run_p = swp_sub.add_parser('run', help='Execute a sweep manifest')
    swp_run_p.add_argument('manifest', help='Path to sweep manifest YAML')
    swp_run_p.add_argument('--dry-run', action='store_true', default=False,
                            help='Expand grid + estimate wall time, do not execute')
    swp_run_p.add_argument('--concurrency', type=int, default=None,
                            help='Override concurrency across all sweeps in the manifest. '
                                 'Default: each sweep uses its own or auto-tune to cpu_count-1.')
    swp_run_p.add_argument('--skip-freshness', action='store_true', default=False,
                            help='Bypass the stale-data guard (default refuses if any '
                                 'conid lacks a bar from the last 3 trading days)')

    swp_list_p = swp_sub.add_parser('list', help='List past sweeps')
    swp_list_p.add_argument('--limit', type=int, default=25,
                              help='Max rows (default 25; use 0 or -1 for no cap)')

    swp_show_p = swp_sub.add_parser('show', help='Show sweep detail + leaderboard')
    swp_show_p.add_argument('sweep_id', type=int)
    swp_show_p.add_argument('--top', type=_count_arg, default=10)

    swp_overfit_p = swp_sub.add_parser(
        'overfit',
        help='Was this sweep\'s winner real, or the best of N coin flips? '
             '(PBO via CSCV + deflated Sharpe)')
    swp_overfit_p.add_argument('sweep_id', type=int)
    swp_overfit_p.add_argument(
        '--splits', type=int, default=16,
        help='CSCV blocks S, must be even (default 16 -> 12,870 symmetric splits)')
    swp_overfit_p.add_argument(
        '--per-conid', action='store_true',
        help='Score each instrument separately instead of pooling. Pooling is '
             'the default because choosing WHICH symbol to arm was itself a '
             'selection made on these results, so the symbol axis is part of '
             'the search and excluding it understates the trial count.')

    # sweep watch — live-refresh view for a running sweep. Polls the DB
    # every --interval seconds, re-rendering progress + leaderboard via
    # Rich Live. Exits cleanly when the sweep reaches a terminal state
    # or the user hits Ctrl-C.
    swp_watch_p = swp_sub.add_parser('watch',
                                        help='Live-refresh view of a running sweep '
                                             '(poll until terminal state or Ctrl-C)')
    swp_watch_p.add_argument('sweep_id', type=int)
    swp_watch_p.add_argument('--interval', type=float, default=5.0,
                              help='Refresh interval in seconds (default: 5.0)')
    swp_watch_p.add_argument('--top', type=_count_arg, default=10,
                              help='Leaderboard rows to show (default: 10)')

    # bt-sweep — cartesian-product parameter sweep. One process, N backtests.
    wf_p = sub.add_parser(
        'walk-forward',
        help='Choose parameters on the past, report on the future. Answers '
             '"how good is the REFIT RULE", which is deployable, rather than '
             '"how good is the best cell", which is not.',
        epilog='Examples:\n'
               '  walk-forward -s strategies/opening_range_breakout.py \\\n'
               '      --class OpeningRangeBreakout --conids 756733 --days 250 \\\n'
               "      --grid '{\"RANGE_MINUTES\":[15,30,45],\"VOLUME_MULT\":[1.2,1.5,2.0]}'\n"
               '  walk-forward ... --train-days 90 --test-days 30 --anchored',
        formatter_class=fmt)
    wf_p.add_argument('-s', '--strategy', required=True)
    wf_p.add_argument('--class', dest='class_name', required=True)
    wf_p.add_argument('--conids', type=int, nargs='+', required=True)
    wf_p.add_argument('--grid', required=True, metavar='JSON',
                      help='JSON object mapping param name -> list of values')
    wf_p.add_argument('--days', type=_days_arg, default=365)
    wf_p.add_argument('--train-days', type=int, default=90,
                      help='Length of each fitting window (default 90)')
    wf_p.add_argument('--test-days', type=int, default=30,
                      help='Length of each out-of-sample window, and the step '
                           'between folds (default 30)')
    wf_p.add_argument('--anchored', action='store_true',
                      help='Expand the training window from a fixed start '
                           'instead of rolling it. More data per fit, at the '
                           'cost of averaging over regimes that have ended.')
    wf_p.add_argument('--metric', default='sharpe',
                      choices=['sharpe', 'profit_factor', 'total_return',
                               'sortino', 'expectancy_bps'],
                      help='What the fit optimises (default sharpe)')
    wf_p.add_argument('--capital', type=float, default=100000)
    wf_p.add_argument('--bar-size', type=_bar_size_arg, default='1 min')
    wf_p.add_argument('--panel', action='store_true',
                      help='Cross-sectional book: the strategy sees every '
                           'instrument at once and returns target weights. '
                           'Selection still happens on the train window only.')
    wf_p.add_argument('--no-trade-band', type=float, default=0.0,
                      help='Panel only: minimum change, as a fraction of the '
                           'target, that justifies rebalancing a held name')
    wf_p.add_argument('--borrow-bps', type=float, default=0.0,
                      help='Panel only: annualised short borrow cost')
    wf_p.add_argument('--live-semantics', action='store_true',
                      help='AutoExecutor semantics — validate the way you deploy')
    wf_p.add_argument('--trade-notional', type=float, default=None)
    wf_p.add_argument('--slippage-bps', type=float, default=1.0)
    _add_commission_argument(wf_p)

    sw_p = sub.add_parser('bt-sweep',
                           help='Single-strategy parameter sweep (sequential, in-process). For cron-ready multi-strategy runs use `mmr sweep run`.',
                           epilog='Examples:\n'
                                  '  bt-sweep -s strategies/keltner_breakout.py --class KeltnerBreakout\\\n'
                                  '      --conids 756733 --days 180\\\n'
                                  "      --grid '{\"EMA_PERIOD\":[10,20,30],\"BAND_MULT\":[1.5,2.0,2.5]}'\n"
                                  '  bt-sweep -s strategies/vwap_reversion.py --class VwapReversion\\\n'
                                  "      --conids 756733 --days 90 --grid '{\"ENTRY_STD\":[1.0,1.5,2.0]}'",
                           formatter_class=fmt)
    sw_p.add_argument('-s', '--strategy', required=True, help='Path to strategy .py file')
    sw_p.add_argument('--class', dest='class_name', required=True, help='Strategy class name')
    sw_p.add_argument('--conids', type=int, nargs='+', default=None, help='Contract IDs')
    sw_p.add_argument('--universe', default=None, help='Universe name (alternative to --conids)')
    sw_p.add_argument('--days', type=_days_arg, default=365, help='Days of history (default: 365)')
    sw_p.add_argument('--capital', type=float, default=100000, help='Initial capital')
    sw_p.add_argument('--bar-size', type=_bar_size_arg, default='1 min', help='Bar size (default: "1 min")')
    sw_p.add_argument('--grid', required=True, metavar='JSON',
                       help='JSON object mapping param name → list of values. '
                            'Cartesian product is swept.')
    sw_p.add_argument('--top', type=_count_arg, default=10,
                       help='Show only the top-N results in the leaderboard (default: 10)')
    sw_p.add_argument('--note', default='', help='Note stamped on every sweep run')
    sw_p.add_argument('--slippage-bps', type=float, default=1.0)
    _add_commission_argument(sw_p)
    sw_p.add_argument('--live-semantics', action='store_true', default=False,
                      help='Run every combo under AutoExecutor semantics '
                           '(no pyramiding, fixed notional, cooldown)')
    sw_p.add_argument('--no-save-trades', dest='save_trades',
                       action='store_false', default=True,
                       help='Skip persisting per-run trade + equity detail')

    # backtests (plural) — history of past runs
    bts_p = sub.add_parser('backtests', aliases=['bts'],
                            help='List / show / delete past backtest runs',
                            epilog='Examples:\n'
                                   '  backtests                           # ranked by composite quality score (active only)\n'
                                   '  backtests --all                     # include archived\n'
                                   '  backtests --archived                # only archived runs\n'
                                   '  backtests --sort-by time            # most recent first\n'
                                   '  backtests --sort-by sharpe          # best sharpe first\n'
                                   '  backtests --sort-by return --asc    # worst return first\n'
                                   '  backtests --strategy RSIStrategy\n'
                                   '  backtests show 42                   # full detail for run 42\n'
                                   '  backtests compare 40 41 42          # side-by-side table\n'
                                   '  backtests archive 40 41 42          # hide from default list\n'
                                   '  backtests unarchive 40              # restore a hidden run\n'
                                   '  backtests delete 42                 # permanently remove\n'
                                   '  backtests help                      # metric reference',
                            formatter_class=fmt)
    bts_sub = bts_p.add_subparsers(dest='bts_action')
    _sort_choices = sorted(_BTS_SORT_ALIASES.keys())

    def _add_list_args(p):
        p.add_argument('--strategy', default=None, help='Filter by strategy class name')
        p.add_argument('--symbol', default=None,
                       help='Filter to runs whose symbol list contains this ticker '
                            '(case-insensitive substring match against conIds via universe)')
        p.add_argument('--sweep', type=int, default=None, dest='sweep_id',
                       help='Filter to runs from a specific sweep (see `mmr sweep list`)')
        p.add_argument('--limit', type=int, default=25,
                       help='Max rows (default 25; use 0 or -1 for no cap)')
        p.add_argument('--sort-by', default='score', choices=_sort_choices,
                       help='Sort column (default: score — a composite quality '
                            'ranking; use "time" for most-recent-first)')
        p.add_argument('--asc', action='store_true', default=False,
                       help='Ascending order (default: descending — best first)')
        p.add_argument('--card', action='store_true', default=False,
                       help='Card view — one panel per run with colored metrics')
        # Archived runs are soft-deleted and hidden by default. --all lifts
        # the filter; --archived flips it to archived-only (for review /
        # bulk-unarchive workflows).
        arch_grp = p.add_mutually_exclusive_group()
        arch_grp.add_argument('--all', dest='include_archived',
                               action='store_true', default=False,
                               help='Include archived runs (hidden by default)')
        arch_grp.add_argument('--archived', dest='archived_only',
                               action='store_true', default=False,
                               help='Show only archived runs')

    _add_list_args(bts_p)  # top-level `backtests` shortcut
    bts_list_p = bts_sub.add_parser('list', help='List past runs (default)')
    _add_list_args(bts_list_p)
    bts_show_p = bts_sub.add_parser('show', help='Show full detail for a run')
    bts_show_p.add_argument('run_id', type=int)
    # The raw trades + equity-curve arrays are multi-megabyte on a 1-min
    # 1-year run — they're already on disk in the DB, there's no reason
    # to ship them back on every `show`. Off by default; opt in with
    # --include-raw when you actually need the full series.
    bts_show_p.add_argument('--include-raw', action='store_true', default=False,
                             help='Include trades_json + equity_curve_json in --json output '
                                  '(multi-MB on 1-min × 365d runs; off by default)')

    # backtests confidence — batch read of just the stat-confidence block for N runs.
    # Designed for LLMs post-sweep: one call returns the small decision-
    # quality payload for every run without the trade/equity blobs.
    bts_conf_p = bts_sub.add_parser('confidence',
                                      help='Show statistical-confidence block for one or more runs (compact)')
    bts_conf_p.add_argument('run_ids', type=int, nargs='+',
                             help='One or more run ids')
    bts_cmp_p = bts_sub.add_parser('compare', help='Compare two or more runs side-by-side')
    bts_cmp_p.add_argument('run_ids', type=int, nargs='+')
    bts_arc_p = bts_sub.add_parser('archive',
                                     help='Archive runs — hides from default list, keeps the data')
    bts_arc_p.add_argument('run_ids', type=int, nargs='+')
    bts_unarc_p = bts_sub.add_parser('unarchive',
                                       help='Restore archived runs to the default list')
    bts_unarc_p.add_argument('run_ids', type=int, nargs='+')
    bts_del_p = bts_sub.add_parser('delete', help='Delete a saved run')
    bts_del_p.add_argument('run_id', type=int)
    bts_sub.add_parser('help', aliases=['metrics'],
                        help='Explain every metric in the backtest report')

    # data
    data_p = sub.add_parser('data', help='Local data exploration (no service needed)',
                            epilog='Examples:\n'
                                   '  data summary\n'
                                   '  data query AAPL --bar-size "1 day" --days 30\n'
                                   '  data download AAPL MSFT --bar-size "1 day" --days 365\n'
                                   '  data download AAPL --source twelvedata --days 30',
                            formatter_class=fmt)
    data_sub = data_p.add_subparsers(dest='data_action')

    data_sub.add_parser('summary', help='Show summary of all local historical data')

    data_query_p = data_sub.add_parser('query', help='Query local OHLCV data')
    data_query_p.add_argument(
        'symbol', type=_ticker_arg,
        help='Ticker, TICKER.EXCHANGE, or a conId. A digits-only argument is read as a conId by '
             'this command (every other command reads it as a ticker); the answer names the '
             'instrument the bars belong to')
    data_query_p.add_argument('--bar-size', type=_bar_size_arg, default='1 day', help='Bar size (default: "1 day")')
    data_query_p.add_argument('--days', type=_days_arg, default=30, help='Days of history (default: 30)')
    data_query_p.add_argument('--tail', type=_count_arg, default=None, help='Show only last N rows')
    data_query_p.add_argument('--include-placeholders', action='store_true', default=False,
                              help='Keep all-NULL placeholder rows (weekends / empty sessions)')

    data_dl_p = data_sub.add_parser(
        'download',
        help='Download data from Massive.com or TwelveData to local DuckDB'
    )
    data_dl_p.add_argument('symbols', nargs='+', help='Symbols to download')
    data_dl_p.add_argument('--bar-size', type=_bar_size_arg, default='1 day', help='Bar size (default: "1 day")')
    data_dl_p.add_argument('--days', type=_days_arg, default=365, help='Days of history (default: 365)')
    data_dl_p.add_argument(
        '--source',
        choices=['massive', 'twelvedata', 'ib'],
        default=_src_default(['massive', 'twelvedata', 'ib'], 'massive'),
        help='Data source (default: %(default)s). Use `ib` for international '
             'exchanges (ASX, SEHK, TSE, EU) where massive/twelvedata do '
             'not have coverage — requires trader_service / IB Gateway.',
    )
    data_dl_p.add_argument(
        '--force', '-f',
        action='store_true',
        help=('Bypass the freshness guard and fetch the full requested window. '
              'Useful when toggling TwelveData extended-hours coverage (prepost) — '
              'without --force, stored regular-session bars make the full day look covered.'),
    )

    data_sub.add_parser(
        'migrate-symbols',
        help='Rewrite string-keyed tick_data rows to conId-keyed '
             '(requires trader_service)',
    )

    _quar = data_sub.add_parser(
        'quarantine-bad-bars',
        help='MOVE structurally impossible bars out of tick_data into '
             'tick_data_quarantine (evidence kept, consumers protected)',
    )
    _quar.add_argument('--dry-run', action='store_true',
                       help='report what would move, change nothing')

    _audit = data_sub.add_parser(
        'audit',
        help='Quality-check stored OHLCV against a recorded baseline; '
             'non-zero exit on NEW violations (cron-able)',
    )
    _audit.add_argument('--bar-size', type=_bar_size_arg, default=None,
                        help='only this bar size (default: every size present)')
    _audit.add_argument('--limit-symbols', type=int, default=0,
                        help='cap symbols per bar size (0 = all); the 1-min '
                             'series is large, so a cron run may sample')
    _audit.add_argument('--update-baseline', action='store_true',
                        help='record the current counts as the accepted floor '
                             '(a human-reviewed act)')

    _mtz = data_sub.add_parser(
        'migrate-timezone',
        help='Re-key IB daily bars stored at UTC-midnight to exchange-tz midnight '
             '(one-time; aligns them with Massive/TwelveData daily bars)',
    )
    _mtz.add_argument('--dry-run', action='store_true',
                      help='Report what would change without writing')

    _dd = data_sub.add_parser(
        'dedup-daily',
        help='Remove duplicate daily bars for the same session (keeps the most '
             'complete / canonically-keyed one)',
    )
    _dd.add_argument('--dry-run', action='store_true',
                     help='Report what would be removed without deleting')

    _bk = data_sub.add_parser(
        'backup',
        help='Clean, consistent snapshot of the DuckDB files to the host-mounted '
             'backups/ dir (safe on a live DB; keeps the newest N)',
    )
    _bk.add_argument('--keep', type=int, default=7,
                     help='Number of auto-snapshots to retain (default 7)')
    _bk.add_argument('--name', default=None,
                     help='Milestone name — a named backup that is never auto-pruned '
                          '(e.g. before_upgrade). Omit for a rotating timestamped snapshot.')

    _cp = data_sub.add_parser(
        'compact',
        help='Report how much of each DuckDB file is dead space; --apply rebuilds '
             'the files compact (verified, old file kept). Run it while no market '
             'is in session: writers wait while a file is rebuilt.',
    )
    _cp.add_argument('--apply', action='store_true',
                     help='Rebuild and swap in the compact files (default: report only)')
    _cp.add_argument('--discard-old', action='store_true',
                     help='Delete each replaced file once its rebuild has verified '
                          '(default: keep it beside the new one as *.pre_compact_<stamp>)')
    _cp.add_argument('--db', action='append', default=None, metavar='NAME',
                     help='Only this database file name (repeatable); default: every '
                          '*.duckdb in the data directory')

    data_refresh_p = data_sub.add_parser(
        'refresh',
        help='Run declarative refresh jobs from ~/.config/mmr/data_refresh.yaml. '
             'Designed to be cron-driven (see pycron.yaml data_refresh_* entries) '
             'but also runnable ad-hoc.',
        epilog='Examples:\n'
               '  data refresh us_top20_daily         # one job\n'
               '  data refresh us_top20_daily asx_daily  # multiple\n'
               '  data refresh --all                  # everything in the YAML\n',
        formatter_class=fmt,
    )
    data_refresh_p.add_argument('jobs', nargs='*', help='Job names from data_refresh.yaml')
    data_refresh_p.add_argument('--all', dest='refresh_all', action='store_true',
                                help='Run every job in the YAML')

    data_sub.add_parser(
        'status',
        help='Show freshness of universes referenced by data_refresh.yaml — '
             'per (universe, bar_size): last bar date, row count, staleness',
    )

    # help
    help_p = sub.add_parser('help', aliases=['h', '?'], help='Show help, or the help of one command (help propose)')
    help_p.add_argument('topic', nargs='*', help='A command, and its action (help strategies deploy)')

    # exit (REPL only)
    sub.add_parser('exit', aliases=['quit', 'q'], help='Exit REPL')

    _name_the_actions(parser)
    return parser


def _name_the_actions(parser: argparse.ArgumentParser, name: str = 'COMMAND') -> None:
    """A usage line says ``COMMAND`` or ``ACTION`` where argparse writes every choice out;
    the help lists them one to a line below it. Examples written on lines of their own
    are shown on them (argparse ran them together unless each parser said otherwise)."""
    if '\n' in (parser.epilog or ''):
        parser.formatter_class = argparse.RawDescriptionHelpFormatter
    for action in parser._actions:
        if isinstance(action, argparse._SubParsersAction):
            if action.metavar is None and len(action.choices) > 8:
                action.metavar = name
            for child in {id(p): p for p in action.choices.values()}.values():
                _name_the_actions(child, 'ACTION')


# ------------------------------------------------------------------
# MMR_ROLE capability gate (Phase 2 — defense-in-depth / legibility)
# ------------------------------------------------------------------
#
# The prompt-injection threat model is a single agent context that both
# PROPOSES trades and runs `approve`, with news/ideas text flowing in as an
# injection channel aimed at the approve capability. The real severing is the
# server-side notional tier + fresh-context input discipline; this role gate
# is a cheap, legible extra layer: MMR_ROLE=proposer makes `approve` (and
# every exposure-opening command) simply absent from the command surface.
# Default 'operator' is unrestricted, so existing workflows are unchanged.
#
# The gate is an ALLOW-LIST (owner decision 13, 2026-12-13): every command and
# sub-action of ``build_parser()`` has one row in ``_ROLE_TABLE`` naming its
# capability, each restricted role is granted a set of capabilities, and a
# command or sub-action with no row is refused to a restricted role. It was a
# deny-list: whatever it did not name - deploy / undeploy, filter and session
# writes, fill annotation, to-market, `risk` with a limit, and any command
# added to the parser later - was allowed to every role (BUG-49).

_ROLE_CAPABILITIES = {
    'operator': 'unrestricted (default)',
    'proposer': 'reads/scans, local research, propose, reject / expire, and risk-REDUCERS '
                '(cancel/close/protect) only — no opens (buy/sell), no approve, no resize, '
                'no to-market, no strategy control or deployment, no limit / filter / session '
                'change, no fill annotation, no reconciliation act',
    'approver': 'approve, reject / expire, reads/scans, local research, and risk-REDUCERS '
                '(cancel/close/protect) only — no opens (buy/sell), no propose, no resize, '
                'no to-market, no strategy control or deployment, no limit / filter / session '
                'change, no fill annotation, no reconciliation act',
}

# What a command IS. One per row of the table below.
_CAP_READ = 'READ'            # shows something
_CAP_LOCAL = 'LOCAL'          # writes to research stores: no order, no policy, no live roster
_CAP_PROPOSE = 'PROPOSE'      # writes a PENDING proposal
_CAP_APPROVE = 'APPROVE'      # turns a proposal into an order
_CAP_RETIRE = 'RETIRE'        # ends a proposal without an order
_CAP_REDUCE = 'REDUCE'        # cancels working orders or reduces a held position
_CAP_OPERATOR = 'OPERATOR'    # everything else: only the operator has it

# What each restricted role is granted. 'operator' (and an unset role) is not
# here: it is allowed everything with no table lookup. A role that is not a
# key is unknown and is refused everything.
_ROLE_GRANTS: Dict[str, frozenset] = {
    'proposer': frozenset({_CAP_READ, _CAP_LOCAL, _CAP_PROPOSE, _CAP_RETIRE, _CAP_REDUCE}),
    'approver': frozenset({_CAP_READ, _CAP_LOCAL, _CAP_APPROVE, _CAP_RETIRE, _CAP_REDUCE}),
}


def _role_rows(capability: str, *rows) -> Dict[Tuple[str, Optional[str]], str]:
    """``'cmd'`` is the command with no sub-action; ``('cmd', 'a', 'b')`` is the
    sub-actions a and b of cmd (``None`` among them: the bare command)."""
    out: Dict[Tuple[str, Optional[str]], str] = {}
    for row in rows:
        if isinstance(row, str):
            out[(row, None)] = capability
        else:
            for sub in row[1:]:
                out[(row[0], sub)] = capability
    return out


# (command, sub-action) -> capability. Commands and sub-actions under the FIRST
# name the parser registers for them (an alias is resolved through the parser
# itself, see ``_role_surface``); sub-action None is the command typed with no
# sub-action. tests/test_cli_role_surface.py holds this table to the parser
# both ways: a parser command with no row, or a row with no parser command,
# fails the suite. `risk` and `restore-ack` are a read or an act by their
# ARGUMENTS (``_ROLE_BY_ARGUMENT``); their rows here are what they are when
# the arguments do not make them a read.
_ROLE_TABLE: Dict[Tuple[str, Optional[str]], str] = {
    **_role_rows(
        _CAP_READ,
        'portfolio', 'positions', 'orders', 'trades', 'snapshot', 'snapshot-batch', 'depth',
        'resolve', 'listen', 'watch', 'account', 'status', 'verify', 'preflight',
        ('diagnose', None, 'portfolio'), 'market-hours', 'logs',
        ('filter', None, 'show'),
        ('session', None, 'limits'),
        ('history', None, 'list'),
        ('financials', None, 'balance', 'income', 'cashflow', 'ratios', 'filing'),
        'news', 'news-search', 'movers', 'scan', 'ideas',
        ('proposals', None, 'show'),
        'portfolio-risk', 'reconcile',
        ('reservations', None, 'list'),
        'portfolio-snapshot', 'portfolio-diff', 'stream',
        ('universe', None, 'list', 'show'),
        ('sweep', None, 'list', 'show', 'overfit', 'watch'),
        ('backtests', None, 'list', 'show', 'confidence', 'compare', 'help'),
        ('data', None, 'summary', 'query', 'status', 'audit'),
        ('strategies', None, 'intents', 'available', 'inspect', 'signals', 'pnl', 'fills'),
        ('group', None, 'list', 'show'),
        ('options', None, 'expirations', 'chain', 'snapshot', 'implied'),
        ('forex', None, 'snapshot', 'snapshot-all', 'movers', 'quote', 'convert'),
        # The REPL's own two. main() and _dispatch answer them without asking
        # the gate; the rows are here because every parser command has one.
        'help', 'exit',
    ),
    **_role_rows(
        _CAP_LOCAL,
        'backtest', 'bt-sweep', 'walk-forward',
        ('sweep', 'run'),
        ('backtests', 'archive', 'unarchive', 'delete'),
        ('data', 'download', 'refresh', 'backup', 'compact', 'migrate-symbols', 'migrate-timezone',
         'quarantine-bad-bars', 'dedup-daily'),
        ('history', 'massive', 'twelvedata', 'ib'),
        'news-fetch', 'news-enrich', 'news-universe',
        ('strategies', 'create', 'backtest', 'gauntlet'),
        ('universe', 'create', 'delete', 'add', 'remove', 'import'),
        ('group', 'create', 'delete', 'add', 'remove', 'set'),
    ),
    **_role_rows(_CAP_PROPOSE, 'propose'),
    **_role_rows(_CAP_APPROVE, 'approve'),
    **_role_rows(_CAP_RETIRE, 'reject', ('proposals', 'expire')),
    **_role_rows(_CAP_REDUCE, 'cancel', 'cancel-all', 'close', 'close-all-positions', 'protect'),
    **_role_rows(
        _CAP_OPERATOR,
        'buy', 'sell',
        ('options', 'buy', 'sell'),
        'resize-positions', 'to-market',
        ('strategies', 'enable', 'disable', 'reload', 'adopt', 'resolve-intent', 'deploy', 'undeploy',
         'exclude-fill', 'include-fill'),
        ('filter', 'deny', 'allow', 'remove', 'reset', 'set'),
        ('session', 'reset', 'set'),
        ('reservations', 'settle'),
        'risk', 'restore-ack',              # unless their arguments make them a read
    ),
}

_ROLE_OPERATOR_ONLY = ('operator-only (an order that can open exposure, a resize, to-market, strategy '
                       'control or deployment, a risk-limit / filter / session change, fill annotation '
                       'or a reconciliation act) and is not permitted')
_ROLE_NO_ROW = ('the role allow-list has no row for it, and a command or sub-action the gate does '
                'not know is not permitted')

# Answered by main() and _dispatch before the gate is asked: they do nothing.
_ROLE_UNGATED_COMMANDS = frozenset({'help', 'h', '?', 'exit', 'quit', 'q', None})


def role_verdict(role: str, capability: Optional[str]) -> Optional[str]:
    """Why ``role`` is refused a command of ``capability``, or None (allowed).

    Pure. ``role`` is the normalised name (stripped, lower-case); ``capability``
    is the command's row in ``_ROLE_TABLE``, None when it has none. 'operator'
    is allowed everything, a row or not. A role with no grants is unknown and
    is refused everything. A restricted role is allowed exactly the
    capabilities it is granted - so a command with no row is refused.
    """
    if role == 'operator':
        return None
    grants = _ROLE_GRANTS.get(role)
    if grants is None:
        return f'not a recognized role ({", ".join(sorted(_ROLE_CAPABILITIES))})'
    if capability is None:
        return _ROLE_NO_ROW
    if capability in grants:
        return None
    if capability == _CAP_OPERATOR:
        return _ROLE_OPERATOR_ONLY
    # The whole point of the two roles: approve is absent from the proposer's
    # surface, and - the symmetric half, found live 2026-07-27 when an
    # approver's propose created a real PENDING proposal - propose from the
    # approver's. One context must not both originate a trade and wave it
    # through.
    return f'the {capability.lower()} capability is absent from the {role} role'


class _RoleCommand(NamedTuple):
    canonical: str                       # the first name the parser registers for the command
    dest: Optional[str]                  # the namespace attribute its sub-action lands in
    actions: Dict[str, str]              # sub-action as typed (aliases included) -> its first name
    flags: Tuple[Tuple[str, Any], ...]   # (dest, default) of every option the command declares


_ROLE_SURFACE: Optional[Dict[str, _RoleCommand]] = None


def _role_surface() -> Dict[str, _RoleCommand]:
    """Every command name and alias the parser accepts -> how to read its row.

    Read from ``build_parser()`` itself (once per process), so an alias is
    resolved by the parser's own sub-parser map and the sub-action is read
    from the destination that command declares - never from a second list
    that could drift from the parser."""
    global _ROLE_SURFACE
    if _ROLE_SURFACE is None:
        def _nested(parser):
            return next((a for a in parser._actions if isinstance(a, argparse._SubParsersAction)), None)

        def _first_names(action) -> Dict[str, str]:
            first: Dict[int, str] = {}
            return {name: first.setdefault(id(sub), name) for name, sub in action.choices.items()}

        top = _nested(build_parser())
        surface: Dict[str, _RoleCommand] = {}
        if top is not None:
            names = _first_names(top)
            for name, parser in top.choices.items():
                nested = _nested(parser)
                flags = tuple((a.dest, a.default) for a in parser._actions
                              if a.option_strings and not isinstance(a, argparse._HelpAction))
                surface[name] = _RoleCommand(names[name], nested.dest if nested is not None else None,
                                             _first_names(nested) if nested is not None else {}, flags)
        _ROLE_SURFACE = surface
    return _ROLE_SURFACE


def _role_risk_is_read(args: argparse.Namespace, command: _RoleCommand) -> bool:
    """`risk` with none of its limit flags shows the limits; with any it sets them.

    Every option the `risk` parser declares is a limit, so a limit added to
    the parser is an operator act without a line here."""
    return all(getattr(args, dest, default) is default for dest, default in command.flags)


def _role_restore_ack_is_read(args: argparse.Namespace, command: _RoleCommand) -> bool:
    """`restore-ack --status` with no `--reason` reads the marker; anything else
    acknowledges it - an act that releases a fail-closed block which exists
    because broker truth was uncertain."""
    return bool(getattr(args, 'status', False)) and not getattr(args, 'reason', None)


# Commands that are a read or an act depending on their ARGUMENTS: when the
# predicate holds the command is a READ, otherwise it is its row in the table.
_ROLE_BY_ARGUMENT = {
    'risk': _role_risk_is_read,
    'restore-ack': _role_restore_ack_is_read,
}


def _capability_of(cmd: Optional[str], args: argparse.Namespace) -> Optional[str]:
    """The capability of ``cmd`` as parsed into ``args``, or None when the
    allow-list has no row for it (an unknown command, an unknown sub-action)."""
    command = _role_surface().get(cmd) if isinstance(cmd, str) else None
    if command is None:
        return None
    action = getattr(args, command.dest, None) if command.dest else None
    if action is not None:
        action = command.actions.get(action) if isinstance(action, str) else None
        if action is None:
            return None                  # a sub-action the parser does not have
    capability = _ROLE_TABLE.get((command.canonical, action))
    if capability is None:
        return None
    is_read = _ROLE_BY_ARGUMENT.get(command.canonical)
    if is_read is not None and action is None and is_read(args, command):
        return _CAP_READ
    return capability


def _role_allows(cmd: Optional[str], args: argparse.Namespace) -> Optional[str]:
    """Return a refusal reason string if the active MMR_ROLE forbids ``cmd``,
    else None (allowed). Reads only ``MMR_ROLE``, ``args`` and the parser.

    'operator' (default / unset) allows everything, with no table lookup.
    'proposer' may read, research locally, propose, retire a proposal and
    REDUCE risk (cancel / close / protect); 'approver' the same with approve
    in place of propose. Everything else - and any command or sub-action
    without a row in ``_ROLE_TABLE`` - is refused to both. An unrecognized
    role fails closed (deny) rather than silently granting operator.
    """
    role = (os.environ.get('MMR_ROLE') or 'operator').strip().lower()
    if role == 'operator':
        return None

    if role not in _ROLE_GRANTS:
        return (f'MMR_ROLE={role!r} is not a recognized role '
                f'({", ".join(sorted(_ROLE_CAPABILITIES))}); refusing {cmd!r} (fail-closed)')

    reason = role_verdict(role, _capability_of(cmd, args))
    if reason is None:
        return None
    return f'MMR_ROLE={role}: {reason} — command {cmd!r} refused'


def _print_role_refusal(refusal: str, json_mode: bool) -> None:
    """The role gate's refusal as the CLI prints it - one JSON document, or
    two lines - which, through either branch, also makes the exit status 1."""
    if json_mode:
        print(_json_dumps({
            'error': True,
            'message': refusal,
            'role': (os.environ.get('MMR_ROLE') or 'operator'),
        }))
    else:
        console.print(
            f'[bold red]Refused by role policy[/bold red]\n[dim]{escape(str(refusal))}[/dim]')


# ------------------------------------------------------------------
# Command dispatch
# ------------------------------------------------------------------

_config_findings_said = False


def _say_config_findings_once(mmr) -> None:
    """One line on stderr, once per process, when the trader.yaml THIS process loaded states
    something nothing understands (owner decision 15). The command carries on: the CLI refuses
    nothing for it. A trader_service started on that file refuses every opening, and says so
    itself (`mmr status`, `mmr verify`)."""
    global _config_findings_said
    if _config_findings_said:
        return
    findings = getattr(getattr(mmr, '_container', None), 'findings', None)
    if not isinstance(findings, tuple) or not findings:
        return
    _config_findings_said = True
    try:
        sentences = '; '.join(str(finding.sentence) for finding in findings)
        print(f'warning: trader.yaml is not understood ({len(findings)} finding(s)): {sentences}. '
              'A trader_service started on this file sends no opening order until it is restarted '
              'on a corrected one.', file=sys.stderr)
    except Exception:       # noqa: BLE001 - a warning never stops a command
        pass


def _placed_by(order_ref: str) -> str:
    """`proposal|mmr:proposal:39` -> `proposal 39`, `orb_gld|mmr:auto-1f...` -> `orb_gld`.

    The reference is two lines of a table for each order, most of it a hash.
    """
    owner, marked, intent = str(order_ref or '').partition('|mmr:')
    if not marked:
        return owner or '-'
    kind, _, number = intent.partition(':')
    if number.isdigit():
        kind = f'{kind} {number}'
    if owner and kind.startswith(owner):
        return kind
    return ' '.join(part for part in (owner, kind if number and kind != 'simple' else '') if part) or '-'


def _trades_on_the_screen(df):
    """One line an order: what was asked, what became of it, who placed it.
    The limit is shown for an order that has one and the trigger for a stop, which
    the table did not show at all; `--json` keeps every field."""
    import pandas as pd

    def asked(row) -> str:
        kind = str(row['orderType'] or '')
        figures = (('limit', row.get('lmtPrice'), 'LMT' in kind.upper()),
                   ('trail' if kind.upper().startswith('TRAIL') else 'stop', row.get('auxPrice'),
                    kind.upper().startswith(('STP', 'TRAIL'))))
        percent = row.get('trailingPercent')
        trails = kind.upper().startswith('TRAIL') and percent is not None and percent == percent and percent > 0
        return ' '.join([str(row['action']), figure_in_full(row['totalQuantity']), kind,
                         *(f'{word} {figure_in_full(value)}' for word, value, shown in figures
                           if shown and value is not None and value == value and value > 0 and not (trails and word == 'trail')),
                         *([f'{figure_in_full(percent)}%'] if trails else [])])

    def became(row) -> str:
        filled = row['filled']
        if not filled:
            return str(row['status'])
        average = row.get('avgFillPrice')
        return (f"{row['status']} {figure_in_full(filled)}"
                + (f' at {figure_in_full(average)}' if average is not None and average == average and average > 0 else ''))

    return pd.DataFrame([{'orderId': row['orderId'], 'symbol': row['symbol'], 'order': asked(row),
                          'status': became(row), 'placed by': _placed_by(row['orderRef'])} for _, row in df.iterrows()])


def dispatch(mmr: MMR, args: argparse.Namespace) -> bool:
    """Execute a parsed command.  Returns True to continue the REPL, False to exit.

    The --json stderr routing of ``console`` is scoped to this one command:
    a REPL session or an in-process caller (tests) must not inherit it.
    """
    prev_file, prev_stderr = console._file, console.stderr
    # --json contract: stdout carries ONLY the JSON payload. Human-oriented
    # console output (progress, hints, "Using expiration: ...") goes to stderr
    # so `mmr --json ... | jq` never sees a stray line (2026-11-05: options
    # implied prefixed its JSON with a Rich status line). Routed via Rich's
    # dynamic `stderr` flag, not by pinning `console.file`: a pinned stream
    # outlives a pytest capture / redirected stdout ("I/O operation on closed
    # file").
    console._file = None
    console.stderr = bool(getattr(args, 'json', False))
    # Every symbol typed here is text, so `4391` cannot say whether it means
    # the ticker or the conId: have the SDK refuse the ambiguous case.
    if mmr is not None:
        mmr.numeric_symbol_guard = True
        mmr.chain_lookup_guard = True
        # ... and the status `mmr orders` SHOWS for an order is the command
        # line's rule, the one its order replies use (the SDK lists ib_async's
        # own word for a programmatic caller).
        mmr.listed_order_status = _listed_order_status
    _say_config_findings_once(mmr)
    try:
        return _dispatch(mmr, args)
    finally:
        console._file, console.stderr = prev_file, prev_stderr


def _dispatch(mmr: MMR, args: argparse.Namespace) -> bool:
    global _json_mode
    _json_mode = getattr(args, 'json', False)
    cmd = args.command

    if cmd in ('exit', 'quit', 'q'):
        return False

    if cmd in ('help', 'h', '?') or cmd is None:
        topic = list(getattr(args, 'topic', None) or [])
        try:
            build_parser().parse_args([*topic, '--help'])
        except SystemExit as shown:         # argparse exits after a help (0), and on a topic it does not know
            if shown.code:
                _set_exit_code(1)
        return True

    # MMR_ROLE capability gate (defense-in-depth). This insertion covers the
    # REPL and every in-process caller of dispatch(); non-interactive main()
    # asks the same gate once more, earlier - before a DB-backed command can
    # be handed to the container. On denial we emit a role-named refusal and
    # return True WITHOUT invoking any handler, so the denied capability is
    # never exercised.
    _role_refusal = _role_allows(cmd, args)
    if _role_refusal:
        _print_role_refusal(_role_refusal, _json_mode)
        return True

    # Commands that require a live IB upstream connection
    _ib_commands = {
        'portfolio', 'p', 'positions', 'pos', 'orders', 'trades', 'account',
        'buy', 'sell', 'cancel', 'cancel-all', 'close', 'protect',
        'snapshot', 'snap', 'snapshot-batch', 'depth', 'resolve',
        'listen', 'watch', 'scan',
        'approve',
        'resize-positions',
        'portfolio-risk', 'prisk',
        'portfolio-snapshot', 'psnap',
        'portfolio-diff', 'pdiff',
        'reconcile',
    }

    # Snapshot commands routed via a non-IB source (--source twelvedata) don't
    # need the IB upstream — they hit a REST endpoint directly. Same for watch
    # in dashboard mode, which the gate around `is_local` handles separately.
    _bypass_ib_check = False
    if cmd in ('snapshot', 'snap', 'snapshot-batch') and _effective_snapshot_source(args) != 'ib':
        _bypass_ib_check = True

    if cmd in _ib_commands and not _bypass_ib_check:
        upstream_err = mmr.check_ib_upstream()
        if upstream_err:
            if _json_mode:
                print(_json_dumps({
                    'error': True,
                    'message': f'IB Gateway is not connected to IBKR servers: {upstream_err}',
                    'hint': 'Check IB Gateway via VNC (vnc://localhost:5901) or restart it with: docker compose restart ib-gateway',
                }))
            else:
                console.print(
                    f'[bold red]IB Gateway is not connected to IBKR servers[/bold red]\n'
                    f'[dim]{escape(str(upstream_err))}[/dim]\n\n'
                    f'Check IB Gateway via VNC: [cyan]vnc://localhost:5901[/cyan]\n'
                    f'Restart IB Gateway:       [cyan]docker compose restart ib-gateway[/cyan]'
                )
            return True

    try:
        if cmd in ('portfolio', 'p'):
            df = mmr.portfolio()
            notes = []
            if not df.empty:
                if 'position' in df.columns:
                    df = df[df['position'] != 0].reset_index(drop=True)
                if 'avgCost' in df.columns and 'mktPrice' in df.columns:
                    df['%'] = _position_return_pct(df)
                df.insert(0, '#', range(1, len(df) + 1))
                # Which of these rows the broker does not confirm: a report
                # beside the rows, never a filter (every row stays listed).
                notes = _mark_unconfirmed_rows(mmr, df) + _return_notes(df)
            if getattr(args, 'table', False):
                print_df(df if _json_mode else _portfolio_table_frame(df), title='Portfolio', notes=notes)
            else:
                print_portfolio_cards(df, title='Portfolio', notes=notes)

        elif cmd in ('positions', 'pos'):
            df = mmr.positions()
            if not df.empty:
                df.insert(0, '#', range(1, len(df) + 1))
            print_df(df, title='Positions')

        elif cmd == 'orders':
            df = mmr.orders()
            if _json_mode:
                print_df(df, title='Orders')
            elif df.empty:
                console.print('[dim]No open orders[/dim]')
            else:
                import math

                def _safe_int(v, default=0):
                    try:
                        return int(v) if v is not None and not (isinstance(v, float) and math.isnan(v)) else default
                    except (ValueError, TypeError):
                        return default

                def _safe_float(v):
                    try:
                        if v is not None and not (isinstance(v, float) and math.isnan(v)):
                            return float(v)
                    except (ValueError, TypeError):
                        pass
                    return None

                for _, row in df.iterrows():
                    oid = _safe_int(row.get('orderId'))
                    sym = row.get('symbol', '?')
                    name = row.get('name', '')
                    action = row.get('action', '?')
                    otype = row.get('orderType', '?')
                    qty = _safe_float(row.get('quantity')) or 0
                    status = row.get('status', '?')

                    unit = escape(_price_unit(row.get('currency')))

                    # Build price string based on order type
                    price_parts = []
                    lmt = _safe_float(row.get('lmtPrice'))
                    aux = _safe_float(row.get('auxPrice'))
                    # A MARKET order can carry a price all the same: IB reports
                    # one for a market order it works as a marketable limit (an
                    # ASX order read `MKT (limit $57.76)`, 2026-12-21). It is
                    # IB's figure, not a limit the order was given.
                    is_market = str(otype).upper() == 'MKT'
                    # A trailing stop is neither a limit nor a market order:
                    # it is said by its trail (a percent, or an amount, which
                    # IB keeps in auxPrice) and by the stop IB holds it at
                    # now. It was listed as "TRAIL (MARKET)", or with a
                    # "limit" that is a price IB reports and nobody set.
                    is_trail = str(otype).upper().startswith('TRAIL')
                    if is_trail:
                        trail_pct = _safe_float(row.get('trailingPercent'))
                        stop_now = _safe_float(row.get('trailStopPrice'))
                        if trail_pct:
                            price_parts.append(f'trail {figure_in_full(trail_pct)}%')
                        elif aux:
                            price_parts.append(f'trail {unit}{_price_in_full(aux)}')
                        if stop_now:
                            price_parts.append(f'stop now {unit}{_price_in_full(stop_now)}')
                        if not price_parts:
                            price_parts.append('trailing stop')
                    else:
                        if lmt:
                            price_parts.append(f'IB reports limit {unit}{_price_in_full(lmt)}' if is_market
                                               else f'limit {unit}{_price_in_full(lmt)}')
                        if aux:
                            price_parts.append(f'stop {unit}{_price_in_full(aux)}')
                    price_str = ', '.join(price_parts) if price_parts else 'MARKET'
                    if is_market and price_parts:
                        price_str = 'MARKET; ' + price_str

                    # Order value and account %
                    order_val = _safe_float(row.get('orderValue'))
                    acct_pct = _safe_float(row.get('acctPct'))
                    value_str = ''
                    if order_val:
                        value_str = f'  [dim]{unit}{order_val:,.{2 if abs(order_val) < 1000 else 0}f}'
                        if acct_pct:
                            value_str += f' ({acct_pct:.1f}% of account)'
                        value_str += '[/dim]'

                    # Market context — show bid/ask and distance from order price
                    bid = _safe_float(row.get('bid'))
                    ask = _safe_float(row.get('ask'))
                    last = _safe_float(row.get('last'))
                    market_str = ''
                    if bid or ask:
                        parts = []
                        if bid:
                            parts.append(f'bid {unit}{bid:.2f}')
                        if ask:
                            parts.append(f'ask {unit}{ask:.2f}')
                        market_str = f'  [dim]mkt: {" / ".join(parts)}[/dim]'

                        # Show why a limit order isn't filling (a market
                        # order has no price of its own to compare)
                        order_price = lmt or aux
                        if order_price and status in ('Submitted', 'PreSubmitted') and not is_market and not is_trail:
                            if action == 'BUY' and ask:
                                gap = ask - order_price
                                if gap > 0:
                                    market_str += f'  [yellow]{unit}{gap:.2f} below ask[/yellow]'
                                else:
                                    market_str += f'  [green]at/above ask[/green]'
                            elif action == 'SELL' and bid:
                                if otype == 'STP':
                                    gap = bid - order_price
                                    if gap > 0:
                                        market_str += f'  [dim]stop {unit}{gap:.2f} below bid[/dim]'
                                elif lmt:
                                    gap = order_price - bid
                                    if gap > 0:
                                        market_str += f'  [yellow]{unit}{gap:.2f} above bid[/yellow]'
                                    else:
                                        market_str += f'  [green]at/below bid[/green]'

                    # Why a quote is absent or one-sided: the venue is shut, or
                    # a side was our own resting order (not the market).
                    notes = row.get('quote_notes')
                    if isinstance(notes, (list, tuple)) and notes:
                        market_str += f'  [dim]({escape("; ".join(str(n) for n in notes))})[/dim]'

                    # What IB is saying about the order now, beyond its
                    # status: why a row still reads 'ValidationError' (held
                    # while shares are located, a refused attribute), or until
                    # when an order accepted outside trading hours is held.
                    status_str = ''
                    status_notes = row.get('status_notes')
                    if isinstance(status_notes, (list, tuple)) and status_notes:
                        status_str = f'  [yellow]IB: {escape("; ".join(str(n) for n in status_notes))}[/yellow]'

                    # Color the action
                    action_color = 'green' if action == 'BUY' else 'red'

                    # Status color
                    if status in ('Submitted', 'PreSubmitted'):
                        status_style = 'yellow'
                    elif status == 'Filled':
                        status_style = 'green'
                    elif status in ('Cancelled', 'Inactive'):
                        status_style = 'red'
                    else:
                        status_style = 'dim'

                    # Parent/child relationship
                    parent_str = ''
                    parent_id = _safe_int(row.get('parentId'))
                    if parent_id:
                        parent_str = f'  [dim]parent order #{escape(str(parent_id))}[/dim]'

                    # Fill info
                    fill_str = ''
                    filled = _safe_float(row.get('filled')) or 0
                    if filled > 0:
                        avg = _safe_float(row.get('avgFillPrice'))
                        fill_str = f'  [dim]filled {_size_in_full(filled)}/{_size_in_full(qty)}' + (f' @ {unit}{avg:.2f}' if avg else '') + '[/dim]'

                    # Company name line
                    name_str = f'  [dim]{escape(str(name))}[/dim]' if name else ''

                    # An option is listed as its contract, in contracts: the
                    # symbol alone is the underlying's.
                    contract_words = row.get('contract')
                    is_option = isinstance(contract_words, str) and bool(contract_words.strip())
                    shown = contract_words if is_option else sym
                    unit_str = ' ct' if is_option else ''
                    identity = ''
                    if row.get('clientId') is not None:
                        identity = (f"  [dim]client {escape(str(row['clientId']))} "
                                    f"perm {escape(str(row.get('permId') or '—'))}[/dim]")

                    console.print(
                        f'  [bold]#{escape(str(oid))}[/bold] [{action_color}]{escape(str(action))}[/{action_color}] '
                        f'[bold]{escape(str(shown))}[/bold] x{_size_in_full(qty)}{unit_str} {escape(str(otype))} ({price_str}) '
                        f'[{status_style}]{escape(str(status))}[/{status_style}] '
                        f'[dim]{escape(str(row.get("tif", "")))}[/dim]'
                        f'{value_str}{market_str}{parent_str}{fill_str}{name_str}{status_str}{identity}'
                    )

        elif cmd == 'trades':
            df = mmr.trades(with_prices=True)
            print_df(df if _json_mode or df.empty else _trades_on_the_screen(df), title='Trades')

        elif cmd in ('snapshot', 'snap'):
            source = _effective_snapshot_source(args)
            result = mmr.snapshot(args.symbol, delayed=args.delayed,
                                  exchange=args.exchange, currency=args.currency,
                                  source=source)
            title = f'Snapshot: {args.symbol}' + (f' ({source})' if source != 'ib' else '')
            print_dict(result, title=title)
            if not _json_mode and result.get('price_magnifier'):
                _print_words(f'note: {_price_unit_note(mmr, args.symbol)}', 'yellow')

        elif cmd == 'snapshot-batch':
            source = _effective_snapshot_source(args)
            results = mmr.snapshot_batch(args.symbols, exchange=args.exchange,
                                          currency=args.currency, source=source,
                                          delayed=getattr(args, 'delayed', False))
            title = 'Snapshots' + (f' ({source})' if source != 'ib' else '')
            if _json_mode:
                print(_json_dumps({"data": results, "title": title}))
            else:
                import pandas as pd
                shown = ['symbol', 'last', 'change_pct', 'bid', 'ask', 'open', 'high', 'low', 'previous_close',
                         'volume', 'exchange', 'currency']
                frame = pd.DataFrame(results)
                print_df(frame[[c for c in shown if c in frame.columns]], title=title)

        elif cmd == 'depth':
            _handle_depth(mmr, args)

        elif cmd == 'resolve':
            defs = _distinct_listings(mmr.resolve(args.symbol, sec_type=args.sectype,
                                                  exchange=args.exchange, currency=args.currency))
            if not defs:
                # No match at all — empty local DB, empty IB discovery.
                if _json_mode:
                    print(_json_dumps({'success': False, 'data': [],
                                      'message': f'Could not resolve: {args.symbol}'}))
                else:
                    _set_exit_code(1)  # as under --json
                    console.print(f'[yellow]Could not resolve: {escape(str(args.symbol))}[/yellow]')
                    if not args.exchange and not args.currency:
                        console.print(
                            '[dim]IB has no listing for this symbol across any exchange. '
                            'If you know the specific listing, try '
                            f'`mmr resolve {escape(str(args.symbol))} --exchange X --currency Y`.[/dim]'
                        )
            elif len(defs) == 1:
                # Unambiguous — emit as single row so downstream JSON consumers
                # can index [0] and get the answer without branching.
                import pandas as pd
                d = defs[0]
                rows = [{
                    'conId': d.conId,
                    'symbol': d.symbol,
                    'secType': d.secType,
                    'exchange': d.exchange,
                    'primaryExchange': d.primaryExchange,
                    'currency': d.currency,
                    'longName': d.longName,
                }]
                print_df(pd.DataFrame(rows), title=f'Resolve: {args.symbol}')
            else:
                # Multiple listings (dual-listed ticker, ADR + primary, etc.).
                # Surface *all* of them and tell the user how to pick.
                import pandas as pd
                rows = [{
                    'conId': d.conId,
                    'symbol': d.symbol,
                    'secType': d.secType,
                    'exchange': d.exchange,
                    'primaryExchange': d.primaryExchange,
                    'currency': d.currency,
                    'longName': d.longName,
                } for d in defs]
                print_df(pd.DataFrame(rows),
                         title=f'Resolve: {args.symbol} — {len(defs)} listings (ambiguous)')
                if not _json_mode and not args.exchange:
                    # Suggest the obvious disambiguators — most common cases are
                    # picking the primary exchange or adding the currency.
                    hints = sorted({(d.primaryExchange or d.exchange, d.currency) for d in defs})
                    hint_lines = ', '.join(f'--exchange {e} --currency {c}' for e, c in hints if e and c)
                    console.print(
                        f'[dim]{escape(str(args.symbol))} is listed on multiple exchanges. '
                        f'Pick one: {escape(str(hint_lines))}[/dim]'
                    )

        elif cmd == 'buy':
            result = mmr.buy(
                args.symbol,
                amount=args.amount,
                quantity=args.quantity,
                limit_price=args.limit,
                market=args.market,
                sec_type=args.sectype,
                exchange=args.exchange,
                currency=args.currency,
                allow_overnight=bool(getattr(args, 'overnight', False)),
            )
            _print_direct_order(mmr, result, 'BUY', args.symbol)

        elif cmd == 'sell':
            result = mmr.sell(
                args.symbol,
                amount=args.amount,
                quantity=args.quantity,
                limit_price=args.limit,
                market=args.market,
                sec_type=args.sectype,
                exchange=args.exchange,
                currency=args.currency,
                allow_overnight=bool(getattr(args, 'overnight', False)),
            )
            _print_direct_order(mmr, result, 'SELL', args.symbol)

        elif cmd == 'cancel':
            result = mmr.cancel(args.order_id)
            if result.is_success():
                # The service answers success for every order of ours a cancel
                # request was written for - one that had already filled
                # included. What happened is in the Trade it returns.
                _print_cancel_answer(cancel_answer(args.order_id, result.obj))
            else:
                print_status(f'Cancel failed: {result.error}', success=False)

        elif cmd == 'cancel-all':
            _print_cancel_all_answer(mmr.cancel_all())

        elif cmd == 'to-market':
            _print_to_market_result(args.order_id, mmr.to_market(args.order_id))

        elif cmd in ('close', 'c'):
            _handle_close(mmr, args)

        elif cmd == 'protect':
            _handle_protect(mmr, args)

        elif cmd == 'close-all-positions':
            _handle_close_all(mmr, args)

        elif cmd in ('resize-positions', 'resize'):
            _handle_resize_positions(mmr, args)

        elif cmd in ('strategies', 'strat'):
            _handle_strategies(mmr, args)

        elif cmd == 'listen':
            _handle_listen(mmr, args)

        elif cmd in ('watch', 'w'):
            _handle_watch(mmr, args)

        elif cmd == 'account':
            acct_id = mmr.account()
            cash = None
            try:
                cash = mmr.account_cash()
            except Exception as ex:
                cash_error = f'{type(ex).__name__}: {ex}'
            else:
                cash_error = None
            if _json_mode:
                print_dict({'account': acct_id, 'cash': cash, 'cash_error': cash_error}, title='Account')
            else:
                console.print(f'Account: [bold]{escape(str(acct_id))}[/bold]')
                currencies = (cash or {}).get('currencies') or {}
                if currencies:
                    base_cur = cash.get('base_currency') or ''
                    tbl = Table(title='Cash by currency', show_edge=True)
                    tbl.add_column('Currency', style='cyan')
                    tbl.add_column('Cash', justify='right')
                    tbl.add_column('FX→base', justify='right')
                    tbl.add_column(f'≈ {base_cur}'.rstrip(), justify='right')
                    for cur, row in currencies.items():
                        fx = row.get('exchange_rate')
                        bv = row.get('base_value')
                        tbl.add_row(
                            _cell(cur),
                            f"{row['cash']:,.2f}",
                            f"{fx:.4f}" if fx is not None else '[dim]-[/dim]',
                            f"{bv:,.2f}" if bv is not None else '[dim]-[/dim]',
                        )
                    total = cash.get('total_base_value')
                    if total is not None:
                        tbl.add_section()
                        tbl.add_row('[bold]Total[/bold]', '', '', f"[bold]{total:,.2f}[/bold]")
                    console.print(tbl)
                    if cash.get('consolidated'):
                        console.print('[dim]Account holds only its base currency; showing consolidated cash '
                                      '(IB reported no per-currency ledger rows).[/dim]')
                elif cash_error:
                    console.print(f'[yellow]Per-currency cash unavailable: {escape(str(cash_error))}[/yellow]')
                else:
                    console.print('[dim]No per-currency cash rows reported for this account.[/dim]')

        elif cmd == 'verify':
            return _handle_verify(args)

        elif cmd == 'preflight':
            return _handle_preflight(args)

        elif cmd == 'status':
            # No logging switch here any more: main() keeps every command's
            # screen clean (BUG-447). The one that stood here switched logging
            # off for the call and then fully ON - not back to what it was.
            result = mmr.status()
            # The execution journal's health, as trader_service states it (its
            # raw status, in one bounded request; `mmr verify` reads the same
            # block). Not healthy = every opening is refused, and `error` is
            # why. A service that states none, or cannot be asked: no line.
            _journal_block = None
            # The configuration in force, as the same raw status states it
            # (configuration_in_force): nothing for a service that states none.
            _configuration: dict = {}
            if isinstance(result, dict) and result.get('connected'):
                try:
                    _raw_status = mmr.link_status()
                    _journal_block = _raw_status.get('execution_journal') if isinstance(_raw_status, dict) else None
                    _configuration = configuration_in_force(_raw_status)
                    # Self-checks of the order path that failed while an order
                    # was being placed: nothing for a service that states none.
                    result.update(failed_self_checks_in(_raw_status))
                    # The login of the service's IB session does not manage its
                    # account: nothing for a service that does not state so.
                    result.update(login_account_stated(_raw_status))
                    if daily_loss_line(_raw_status) is not None:
                        result['daily_loss_refuses_openings'] = _raw_status['daily_loss_refuses_openings']
                except Exception:       # noqa: BLE001 - one more thing status could not read
                    _journal_block = None
                    _configuration = {}
                if isinstance(_journal_block, dict):
                    result['execution_journal'] = _journal_block
                else:
                    _journal_block = None
                result.update(_configuration)
            if _json_mode:
                # JSON path: emit raw structured values verbatim. Agents
                # / scripts can do math on result['pnl']['daily'] without
                # parsing currency strings or stripping Rich markup.
                print_dict(result, title='Status')
            else:
                # Human path: format raw values into a Rich-friendly view.
                # Keeps presentation concerns out of sdk.status().
                display: dict = {}
                for k in ('connected', 'account', 'ib_upstream_connected', 'ib_answering'):
                    if k in result:
                        display[k] = result[k]
                for key, entry in (result.get('account_values') or {}).items():
                    display[key] = f"${entry['value']:,.2f} {entry['currency']}"
                if 'leverage' in result and result['leverage'] is not None:
                    display['Leverage'] = f"{result['leverage']:.2f}x"
                if result.get('margin_used'):
                    mu = result['margin_used']
                    display['MarginUsed'] = f"${mu['init_margin']:,.2f} / ${mu['net_liq']:,.2f}"
                if 'cushion' in result and result['cushion'] is not None:
                    display['Cushion'] = f"{result['cushion']:.4f}"
                display['positions'] = result.get('positions', '?')
                if result.get('pnl'):
                    display.update(_status_pnl_display(result['pnl']))
                for k in ('open_orders', 'streaming', 'pending_proposals'):
                    if k in result:
                        display[k] = result[k]
                if 'unsettled_reservations' in result:
                    held = result['unsettled_reservations']
                    display['unsettled_reservations'] = (
                        'not counted yet (`mmr reservations` lists the rows)' if held is None else held)
                if _journal_block is not None:
                    display['execution_journal'] = ('healthy' if _journal_block.get('healthy') is True
                                                    else 'NOT healthy (see below)')
                print_dict(display, title='Status')
                for line in execution_journal_status_lines(_journal_block):
                    console.print(line)
                for line in configuration_status_lines(_configuration):
                    console.print(line)
                for line in failed_self_check_lines(result.get('failed_self_checks')):
                    console.print(line)
                _daily_loss = daily_loss_line(result)
                if _daily_loss is not None:
                    console.print(f'\n[bold yellow]Daily loss:[/bold yellow] {escape(_daily_loss)}.')
                _login_row = login_account_row(result)
                if _login_row is not None:
                    console.print(f'\n[bold red]IB account:[/bold red] {escape(_login_row[1])}')

            if not _json_mode and result.get('ib_answering') is False:
                console.print(
                    f'\n[bold red]IB has not answered a live request for '
                    f'{result.get("ib_silent_s") or 0:.0f}s[/bold red] '
                    f'[dim]({escape(str(result.get("ib_answering_error") or "no reply"))})[/dim]\n'
                    f'The socket still reports connected: the link to the gateway may be dead. '
                    f'Run [cyan]mmr verify[/cyan].'
                )
            if not _json_mode and result.get('ib_farms_down'):
                console.print(
                    f'\n[bold yellow]IB data farms reported broken:[/bold yellow] '
                    f'{escape(str(", ".join(str(name) for name in result["ib_farms_down"])))}\n'
                    f'[dim]One farm is routine. Every farm at once means the gateway has probably lost '
                    f'IBKR - IB\'s own 1100 can follow a minute later, or only when the network returns.[/dim]'
                )
            if not _json_mode and not result.get('ib_upstream_connected', True):
                console.print(
                    f'\n[bold red]IB Gateway is not connected to IBKR servers[/bold red]\n'
                    f'[dim]{escape(str(result.get("ib_upstream_error", "")))}[/dim]\n'
                    f'Check VNC: [cyan]vnc://localhost:5901[/cyan]  |  '
                    f'Restart: [cyan]docker compose restart ib-gateway[/cyan]'
                )
            if not _json_mode and result.get('connected'):
                for line in gateway_recovery_status_lines(result.get('gateway_recovery')):
                    console.print(line)
            if not _json_mode and result.get('account_values_warning'):
                console.print(
                    f'\n[bold yellow]Account values not available[/bold yellow]\n'
                    f'[dim]{escape(str(result.get("account_values_warning", "")))}[/dim]'
                )

        elif cmd == 'diagnose':
            _handle_diagnose(mmr, args)

        elif cmd in ('market-hours', 'mh'):
            rows = mmr.market_hours()
            if _json_mode:
                print_json_result(rows, title='Market Hours')
            else:
                table = Table(title='Market Hours')
                table.add_column('Exchange', no_wrap=True)
                table.add_column('Region', no_wrap=True)
                table.add_column('Status', no_wrap=True)
                table.add_column('Session', no_wrap=True)
                table.add_column('Next Event', no_wrap=True)
                table.add_column('Time (UTC)', no_wrap=True)
                table.add_column('Relative', no_wrap=True)
                for r in rows:
                    status_str = (f'[green]{escape(str(r["status"]))}[/green]'
                                  if r['status'] == 'OPEN'
                                  else f'[red]{escape(str(r["status"]))}[/red]')
                    table.add_row(
                        _cell(r['exchange']), _cell(r['region']), status_str, _market_session_label(r.get('session', '')),
                        _cell(r['next_event']), _cell(r['next_event_time']), _cell(r['relative']),
                    )
                console.print(table)
                if any(r.get('session') == 'overnight' for r in rows):
                    console.print('[dim]Status is the regular session. Overnight (21:00-03:55 New York): '
                                  'limit orders only; market orders and stops wait for 09:30.[/dim]')

        elif cmd == 'logs':
            _handle_logs(args)

        elif cmd == 'risk':
            _handle_risk(mmr, args)

        elif cmd == 'filter':
            _handle_filter(mmr, args)

        elif cmd == 'session':
            _handle_session(mmr, args)

        elif cmd == 'history':
            _handle_history(mmr, args)

        elif cmd in ('financials', 'fin'):
            _handle_financials(mmr, args)

        elif cmd == 'news':
            _handle_news(mmr, args)

        elif cmd == 'news-fetch':
            _handle_news_fetch(args)

        elif cmd == 'news-search':
            _handle_news_search(args)

        elif cmd == 'news-enrich':
            _handle_news_enrich(args)

        elif cmd == 'news-universe':
            _handle_news_universe(args)

        elif cmd in ('options', 'opt'):
            _handle_options(mmr, args)

        elif cmd in ('forex', 'fx'):
            _handle_forex(mmr, args)

        elif cmd == 'movers':
            _handle_movers(mmr, args)

        elif cmd == 'scan':
            _handle_scan(mmr, args)

        elif cmd in ('ideas', 'scan-ideas'):
            _handle_ideas(mmr, args)

        elif cmd == 'propose':
            _handle_propose(mmr, args)

        elif cmd == 'proposals':
            _handle_proposals(mmr, args)

        elif cmd == 'approve':
            _handle_approve(mmr, args)

        elif cmd == 'reject':
            _handle_reject(mmr, args)

        elif cmd == 'group':
            _handle_group(mmr, args)

        elif cmd in ('portfolio-risk', 'prisk'):
            _handle_portfolio_risk(mmr, args)

        elif cmd == 'reconcile':
            _handle_reconcile(mmr, args)

        elif cmd == 'reservations':
            _handle_reservations(mmr, args)

        elif cmd == 'restore-ack':
            _handle_restore_ack(mmr, args)

        elif cmd in ('portfolio-snapshot', 'psnap'):
            _print_portfolio_snapshot(mmr.portfolio_snapshot())

        elif cmd in ('portfolio-diff', 'pdiff'):
            _print_portfolio_diff(mmr.portfolio_diff())

        elif cmd == 'stream':
            _handle_stream(args)

        elif cmd in ('universe', 'u'):
            _handle_universe(mmr, args)

        elif cmd in ('backtest', 'bt'):
            _handle_backtest(args)

        elif cmd == 'bt-sweep':
            _handle_backtest_sweep(args)

        elif cmd == 'walk-forward':
            _handle_walk_forward(args)

        elif cmd == 'sweep':
            _handle_sweep(args)

        elif cmd in ('backtests', 'bts'):
            _handle_backtests(args)

        elif cmd == 'data':
            _handle_data(args)

        else:
            console.print(f'[yellow]Unknown command: {escape(str(cmd))}[/yellow]')

    except ConnectionError as e:
        print_status(f'Connection error: {e}', success=False)
    except ValueError as e:
        print_status(f'Error: {e}', success=False)
        if 'is more than one listing' in str(e) and not _json_mode:
            console.print('[dim]Name the listing (--currency USD is enough for most US stocks), or make a bare ticker '
                          'mean it from now on: `universe add NAME TICKER --currency USD`[/dim]')
    except Exception as e:
        msg = str(e)
        # IB error 10197: another session (TWS, another API client) holds
        # the market-data subscription. Surface a useful hint instead of
        # the raw reqId/errorCode blob.
        if 'errorCode: 10197' in msg or 'competing live session' in msg:
            print_status(
                'Market data is locked by another IB session (TWS or another API '
                'client is logged into the same account). Close the other session, '
                'or pass --delayed to use 15-min delayed data.',
                success=False,
            )
        elif type(e).__name__ == 'BadResponse' and 'NOT_AUTHORIZED' in msg:
            # (the word stays: skills/mmr-skill reads it to tell the plan)
            print_status('Massive.com: your plan does not include this data (NOT_AUTHORIZED). '
                         'Plans: https://massive.com/pricing', success=False)
        else:
            print_status(_twelvedata_words(e) or _ib_words(e) or f'{type(e).__name__}: {e}', success=False)

    return True


def _ib_words(error: BaseException) -> Optional[str]:
    from trader.listeners.ib_informational import refusal_in_words
    return refusal_in_words(error)


def _twelvedata_words(error: BaseException) -> Optional[str]:
    """What a TwelveData refusal means, in a sentence; None for any other error.

    Its client raises the reply's JSON as the error's text for some failures
    and the bare message for others."""
    if not type(error).__module__.startswith('twelvedata'):
        return None
    code, message = None, str(error)
    try:
        reply = json.loads(message)
        code, message = reply['code'], str(reply['message'])
    except (ValueError, KeyError, TypeError):
        pass
    if 'symbol' in message and ('missing or invalid' in message or 'not found' in message):
        return 'TwelveData does not know this symbol (for a currency pair: EURUSD, or EUR USD)'
    if code == 429 or 'api credits' in message.lower():
        return f'TwelveData: over the requests-per-minute limit; wait a minute and ask again. Its answer: {message}'
    return f'TwelveData: {message}' + (f' (code {code})' if code else '')


def _order_status(trade) -> tuple:
    """``(status, IB messages)`` to show for an order: ib_async's transient
    'ValidationError' marker is not shown for an order IB accepted with
    nothing but notices about it - the everyday 2109, or "held until the venue
    opens" (ib_informational.order_status_and_warnings)."""
    from trader.listeners.ib_informational import order_status_and_warnings
    return order_status_and_warnings(trade)


def _listed_order_status(trade) -> tuple:
    """``(status, notes or None)`` for a row of `mmr orders`.

    The status is the one a reply shows for the order (``_order_status``):
    the listing printed ib_async's word raw, so a working order that had drawn
    the everyday 2109, or IB's "held until the venue opens" notice, was listed
    'ValidationError' until IB's next status. The notes are what IB is saying
    about the order NOW beyond the informational (ib_informational.
    standing_order_notices): why a row keeps the marker - "Order held while
    securities are located" was listed as a bare 'ValidationError' (found
    2026-12-21) - or until when an order accepted outside trading hours is
    held. Which notices keep the marker is not decided here."""
    from trader.listeners.ib_informational import standing_order_notices
    status, _messages = _order_status(trade)
    return status, (standing_order_notices(trade) or None)


HELD_BY_IB = 'IB is holding this order until the venue opens'


# What a plain working status would hide about an order IB accepted and then
# held or changed: said in words beside the status (the owner left the choice
# to the recommendation, 2026-12-21). By IB's code, whatever the text.
HELD_FOR_A_LOCATE = ('IB is holding this order while it looks for shares to borrow: '
                     'it is not at the exchange yet')
SIZE_REDUCED_BY_IB = ('IB reduced the size of this order: `mmr orders` shows the quantity that is working')
_NOTICE_SENTENCES = ((404, HELD_FOR_A_LOCATE), (481, SIZE_REDUCED_BY_IB))


def held_order_notes(trade, status, notes) -> list:
    """The sentences a reply adds for an order IB accepted and is HOLDING, or
    made smaller, and that the reply does not say already; ``[]`` otherwise.

    * ``HELD_BY_IB`` - IB said it is holding the order until the venue opens
      (399). An order IB accepted outside trading hours is shown with the
      broker's status ('PreSubmitted'), no longer with ib_async's
      'ValidationError' marker (BUG-441). That plainer word must not hide
      that a held stop is not working yet: `protect` and a limit `buy` /
      `sell` carry no note about it, so they gain this sentence, taken from
      IB's notice. `close` and a market `buy` / `sell` already carry the
      SDK's note (market_session.market_order_hold: "... is held until ..."),
      and that one stands alone.
    * ``HELD_FOR_A_LOCATE`` (404) and ``SIZE_REDUCED_BY_IB`` (481) - since
      2026-12-21 these two also show the broker's status instead of the
      marker (ib_informational.order_status_and_warnings), and for the same
      reason say in words what that status does not: the order is not at the
      exchange yet; the order is smaller than it was asked for.

    An order whose status says it has ended is not said to be held or
    reduced. A report only: nothing here raises."""
    try:
        from trader.listeners.ib_informational import order_drew_the_hold_notice
        if str(status or '') in MMR._ENDED_ORDER_STATUSES:
            return []
        said = [str(note) for note in (notes or [])]
        out = []
        if order_drew_the_hold_notice(trade) and not any('held until' in note for note in said):
            out.append(HELD_BY_IB)
        codes = set()
        for entry in list(getattr(trade, 'log', None) or []):
            try:
                codes.add(int(getattr(entry, 'errorCode', 0) or 0))
            except (TypeError, ValueError, OverflowError):
                continue
        out += [sentence for code, sentence in _NOTICE_SENTENCES if code in codes and sentence not in said]
        return out
    except Exception:
        return []


def _quantity_or_none(value) -> Optional[float]:
    """A broker-reported quantity as a float, or None when it cannot be
    believed (not a number, NaN, an infinity, negative). None for "nothing
    reported yet" is 0.0, as ib_async 2 held it."""
    import math
    from trader.common.ib_compat import reported
    try:
        number = reported(value)
    except (TypeError, ValueError, ArithmeticError):
        return None
    return number if math.isfinite(number) and number >= 0 else None


def cancel_answer(order_id, trade) -> dict:
    """What `mmr cancel N` says for a cancel the service reports as made.

    ``trade`` is the Trade the service returned: the order as the broker
    session holds it after the request was written. The service answers
    success for ANY order of ours it wrote a request for, and until 2026-12-14
    the command printed "Cancelled order N" for all of them - also for an
    order that had filled before the cancel was typed, whose position the
    operator then believed they did not have (BUG-235). The service's answer
    is left as it is (`mmr to-market` requires it, and a locally finished
    status is not always the broker's last word); the command reads the status:

    * FILLED, wholly or in part before it ended: a FAILURE - what the
      operator wanted does not hold - that says how much filled;
    * ended with nothing filled (Cancelled, ApiCancelled, Inactive): said in
      those words, a success;
    * ended, and what it filled cannot be read: a failure that says so (an
      unreadable figure is never "nothing filled");
    * anything else - the order is working, or the reply carries no order:
      the cancel is REQUESTED, and `mmr orders` shows when the broker
      confirms it.

    One case the reply cannot tell apart: ib_async marks a STAGED order
    (PendingSubmit, not yet transmitted - a bracket's entry for the instant
    before its last leg goes out) Cancelled inside the very cancel call, so it
    reads "had already ended (Cancelled)" here, like one cancelled earlier.

    Returns ``{'success', 'message', 'order_id', 'status', 'filled'}`` -
    ``status`` / ``filled`` None when the reply does not carry them.
    """
    order_status = getattr(trade, 'orderStatus', None)
    status = str(getattr(order_status, 'status', '') or '')
    filled = _quantity_or_none(getattr(order_status, 'filled', None)) if order_status is not None else None
    total = _quantity_or_none(getattr(getattr(trade, 'order', None), 'totalQuantity', None)) if trade else None
    if status == 'Filled' and not filled and total:
        filled = total              # IB can report Filled with no figures: the order filled all the same
    answer = {'success': True, 'message': '', 'order_id': order_id, 'status': status or None, 'filled': filled}

    def amount(quantity) -> str:
        return f'{quantity:g}'

    # The SDK's one list of the statuses that mean an order has ended (the
    # one `to-market` reads); Filled is taken first.
    ended = status in MMR._ENDED_ORDER_STATUSES
    if status == 'Filled':
        how_much = f' {amount(filled)}' if filled else ''
        answer.update(success=False, message=(
            f'Order {order_id} had already FILLED{how_much} - nothing was cancelled; check `mmr portfolio`'))
    elif ended and filled is None:
        answer.update(success=False, message=(
            f'Order {order_id} had already ended ({status}) and what it filled could not be read - '
            f'nothing was cancelled; check `mmr portfolio`'))
    elif ended and filled:
        of_total = f' of {amount(total)}' if total else ''
        answer.update(success=False, message=(
            f'Order {order_id} had already FILLED {amount(filled)}{of_total} before it ended ({status}) - '
            f'nothing was cancelled; check `mmr portfolio`'))
    elif ended:
        answer['message'] = f'Order {order_id} had already ended ({status}) with nothing filled: nothing was cancelled'
    else:
        part = ''
        if filled:
            part = f' ({amount(filled)}{f" of {amount(total)}" if total else ""} had already filled)'
        answer['message'] = (f'Cancel requested for order {order_id}{part}; '
                             f'`mmr orders` shows when the broker confirms')
    return answer


def _print_cancel_answer(answer: dict) -> None:
    if not _json_mode:
        print_status(answer['message'], success=answer['success'])
        return
    if not answer['success']:
        _set_exit_code(1)
    print(_json_dumps(answer))


def _cut_report(result) -> tuple:
    """``(lines, quantity asked, quantity sent)`` for a reply whose exit went
    out SMALLER than it was asked for, because other working orders (or an
    earlier send IB has not confirmed) already hold part of the position;
    ``([], None, None)`` for every other reply (BUG-206).

    The server says it in the reply's ``cut`` - a field of its own, not
    ``warnings``: those are the exits a placement CANCELLED and are printed
    as "replaced". Each line names the size sent, the size asked and the
    orders that hold the rest. The two quantities are the sums over the
    reply's records (a reply has one, as a rule). A report only: a field
    that cannot be read names nothing, and nothing here raises."""
    lines: list = []
    try:
        cuts = getattr(result, 'cut', None)
        records = [cut for cut in cuts if isinstance(cut, dict)] if isinstance(cuts, (list, tuple)) else []
        if not records:
            return [], None, None
        lines = [str(cut['line']) for cut in records if cut.get('line')]
        asked = sum(float(cut['quantity']) for cut in records)
        sent = sum(float(cut['quantity_sent']) for cut in records)
        return lines, asked, sent
    except Exception:
        # The sentence is kept when the figures beside it cannot be read.
        return lines, None, None


def _order_size_placed(trade) -> Optional[float]:
    """The size on the order of a reply's Trade - what was placed - or None
    when the reply carries no order or its size is not a finite positive
    number. A report only: nothing here raises."""
    import math
    try:
        size = float(getattr(getattr(trade, 'order', None), 'totalQuantity', None))
    except (TypeError, ValueError, OverflowError):
        return None
    return size if math.isfinite(size) and 0 < size < 1e300 else None


def left_without_an_exit(replaced, sent) -> float:
    """How many of the shares whose working exit an order cancelled are still
    held and have none now: the largest exit it cancelled less its own size.

    Selling 20 of 120 held behind a trailing stop on all of them cancels that
    stop - a reduction may not exceed the position - and the reply named the
    stop and not the 100 it had left bare. 0 when the
    order is as large as what it cancelled, or its size is not known."""
    import re
    try:
        size = float(sent)
        cancelled = [float(found.group(1)) for line in (replaced or [])
                     if (found := re.match(r'cancelled working .+? (?:BUY|SELL) (\S+) ', str(line)))]
    except (TypeError, ValueError):
        return 0.0
    left = max(cancelled, default=0.0) - size
    return left if math.isfinite(left) and size > 0 and left > 0 else 0.0


def _bare_shares_note(symbol: str, left: float) -> str:
    return (f'{figure_in_full(left)} {symbol} that had a working exit have none now: '
            f'`mmr protect {symbol} --stop PRICE` (or --trail PERCENT) places one')


# Said where a trade of a currency pair is proposed and where one was sent: the
# refusals it can lead to come later, on orders that have nothing to do with it.
CURRENCY_DAY_NOTE = ("IB counts a currency trade in the account's daily loss, for about its whole amount: past max_daily_loss "
                     'every new position is refused for the rest of the day, selling the currency back included '
                     '(exits still go out; `mmr status` says so while it lasts)')


def _price_unit_note(mmr, typed: str) -> Optional[str]:
    """What an instrument quoted in hundredths of its currency does to a size and
    a value. For the listing the command resolved ``typed`` to; None for every other."""
    from trader.sdk import price_magnifier
    listing = getattr(mmr, 'last_resolved', None)
    magnifier = price_magnifier(listing)
    if magnifier == 1 or str(getattr(listing, 'symbol', '')).upper() != str(typed).upper():
        return None
    symbol, currency = getattr(listing, 'symbol', ''), getattr(listing, 'currency', '')
    return (f'IB quotes and trades {symbol} in 1/{magnifier:g} of a {currency}, and MMR reads the figure as {currency}: '
            f'an --amount buys {magnifier:g} times too few, and the risk gate values an order {magnifier:g} times too high. '
            f'State a --quantity, and limits and stops in the unit of the quote')


def _no_rate_note(mmr, error) -> Optional[str]:
    """`no price available` was said of a share with a live quote: what was missing
    is the exchange rate, which IB states only for a currency the account holds."""
    if 'no price available to value the position' not in str(error or ''):
        return None
    currency = str(getattr(getattr(mmr, 'last_resolved', None), 'currency', '') or '')
    try:
        if not currency or currency in mmr._fx_rates():
            return None
    except Exception as ex:
        logging.debug('the exchange rates could not be read for the note: %s', ex)
        return None
    return (f'the account holds no {currency}, and IB states an exchange rate only for a currency that is held: '
            f'buy a little of it first, e.g. `mmr buy {currency} --sectype CASH --market --quantity 30`')


def _print_direct_order(mmr, result, action: str, symbol: str):
    """The answer to `buy` / `sell`, and on the screen what its price unit or a
    missing exchange rate has to do with it."""
    _print_trade_result(result, action, symbol)
    if _json_mode:
        return
    for note in (_price_unit_note(mmr, symbol), None if result.is_success() else _no_rate_note(mmr, result.error)):
        if note:
            _print_words(f'  note: {note}', 'yellow')


def _print_trade_result(result, action: str, symbol: str):
    status, ib_messages = _order_status(result.obj) if result.is_success() and result.obj else ('', [])
    # Working exits this order CANCELLED to stay within the position: a sell
    # limit placed beside a protective stop replaces the stop. `close` and
    # `protect` always said so; `buy` / `sell` dropped it on the floor.
    # A PARTIAL result (a position-crossing order whose opening half was
    # refused) is a failure whose reduction half WAS placed: it carries the
    # exits that reduction displaced and the reduction's own order ids too.
    replaced = list(getattr(result, 'warnings', None) or [])
    # e.g. a market order sent outside the regular session: IB holds it.
    notes = list(getattr(result, 'notes', None) or [])
    # A LIMIT order IB accepted and is holding for the open has no such note:
    # it is said in IB's words, beside the broker's status (BUG-441).
    if result.is_success() and result.obj:
        notes += held_order_notes(result.obj, status, notes)
        # On the screen only: the document is the server's answer. A stock's
        # only: `protect` takes a ticker.
        left_bare = left_without_an_exit(replaced, _order_size_placed(result.obj))
        if left_bare and not _json_mode and getattr(getattr(result.obj, 'contract', None), 'secType', '') == 'STK':
            notes.append(_bare_shares_note(symbol, left_bare))
        if not _json_mode and getattr(getattr(result.obj, 'contract', None), 'secType', '') == 'CASH':
            notes.append(CURRENCY_DAY_NOTE)
    outcome = result.obj if (not result.is_success() and isinstance(result.obj, dict)
                             and 'reduction' in result.obj) else None
    reduction_ids = list((outcome or {}).get('reduction', {}).get('order_ids', []) or [])
    # An exit that went out SMALLER than asked, behind other working orders
    # (BUG-206): said under a label of its own - "replaced" is the word for
    # an exit this order cancelled - and only for a reply that placed it.
    cut_lines, cut_asked, cut_sent = (_cut_report(result) if result.is_success() or outcome is not None
                                      else ([], None, None))

    def with_cut(data: dict) -> dict:
        if cut_lines:
            data['cut'] = cut_lines
        if cut_sent is not None:
            data['quantity'] = cut_asked
            data['quantity_sent'] = cut_sent
        return data

    if _json_mode:
        if result.is_success():
            data = {
                'success': True,
                'action': action,
                'symbol': symbol,
                'orderId': getattr(result.obj, 'orderId', getattr(getattr(result.obj, 'order', None), 'orderId', '')) if result.obj else '',
                'status': status or '',
                'replaced': replaced,
                'ib_messages': ib_messages,
            }
            # The size of the order that was placed: an order typed as an
            # AMOUNT (`sell WDS --market --amount 500`) answered with an order
            # id and no size, and how many shares had gone out was to be read
            # in `mmr orders` (found 2026-12-21). A cut reply states its two
            # sizes itself (with_cut, below).
            placed = _order_size_placed(result.obj)
            if placed is not None:
                data['quantity'] = placed
            if notes:
                data['notes'] = notes
            with_cut(data)
        else:
            data = {
                'success': False,
                'action': action,
                'symbol': symbol,
                'error': str(result.error) if result.error else '',
            }
            if outcome is not None:
                data['reduction_order_ids'] = reduction_ids
                data['replaced'] = replaced
                # The reduction half WAS placed: what the reply notes about
                # it (which reading a request that contradicts itself got -
                # the owner's decision 6 of 2026-12-13) is said for a PARTIAL
                # reply as for a success.
                if notes:
                    data['notes'] = notes
                with_cut(data)
        print(_json_dumps(data))
        return

    if result.is_success():
        console.print(f'[green]{escape(str(action))} {escape(str(symbol))}: success[/green]')
        if result.obj:
            shown = {
                'orderId': getattr(result.obj, 'orderId', getattr(getattr(result.obj, 'order', None), 'orderId', '')),
                'status': status or '',
            }
            placed = _order_size_placed(result.obj) if cut_sent is None else None
            if placed is not None:
                shown['quantity'] = _size_in_full(placed)
            print_dict(shown)
        # The lines below carry the server's words (and an exception's): they
        # are printed as text. Read as markup, a "[/...]" in them ended the
        # command in a traceback after the order had been sent, and a
        # "[lower-case]" word was cut from the reason.
        for line in replaced:
            _print_words(f'  replaced: {line}', 'yellow')
        for line in cut_lines:
            _print_words(f'  cut: {line}', 'yellow')
        for line in notes:
            _print_words(f'  note: {line}', 'yellow')
    else:
        console.print(f'[red]{escape(str(action))} {escape(str(symbol))}: failed[/red]')
        if result.error:
            _print_words(f'  {result.error}', 'red')
        if result.exception and str(result.exception).strip() != str(result.error or '').strip():
            _print_words(f'  {result.exception}', 'red')
        if outcome is not None:
            console.print(f'[yellow]  reduction order(s) working: {escape(str(reduction_ids))}[/yellow]')
            for line in replaced:
                _print_words(f'  replaced: {line}', 'yellow')
            for line in cut_lines:
                _print_words(f'  cut: {line}', 'yellow')
            for line in notes:
                _print_words(f'  note: {line}', 'yellow')


def _print_to_market_result(order_id: int, result) -> None:
    """What `mmr to-market N` did, said as `buy` / `sell` say it (BUG-233).

    The command printed one line - "Order #N converted to market", or
    "to-market failed: <error>" - and nothing else of the reply. The reply
    holds more, and the operator was not told it:

    * the working exits the replacement CANCELLED to stay within the position
      (``warnings``: a sell limit converted beside the position's stop takes
      the stop off the book) - on a success, and on a failure that still
      placed something;
    * for such a failure (a position-crossing replacement whose opening part
      was refused: ``obj`` holds the outcome) the order number(s) of the
      closing part that IS working;
    * any ``notes`` the SDK put on the reply.

    A reply that carries none of these prints exactly what it printed before.
    Under --json the output is ONE document: the same ``success`` and
    ``message`` (the message carries the lines too, for a reader that shows
    only it), and beside them ``replaced`` / ``notes`` /
    ``reduction_order_ids`` when there is something to list.
    """
    success = result.is_success()
    outcome = result.obj if (not success and isinstance(result.obj, dict)
                             and 'reduction' in result.obj) else None
    told = success or outcome is not None             # something was placed: its report is the operator's to read
    replaced = [str(line) for line in (getattr(result, 'warnings', None) or [])] if told else []
    notes = [str(line) for line in (getattr(result, 'notes', None) or [])] if told else []
    reduction_ids = list((outcome or {}).get('reduction', {}).get('order_ids', []) or [])
    message = f'Order #{order_id} converted to market' if success else f'to-market failed: {result.error}'
    lines = ([f'reduction order(s) working: {reduction_ids}'] if outcome is not None else [])
    lines += [f'replaced: {line}' for line in replaced] + [f'note: {line}' for line in notes]
    if not lines:
        print_status(message, success=success)
        return
    if _json_mode:
        if not success:
            _set_exit_code(1)
        data: Dict[str, Any] = {'success': success, 'message': '; '.join([message] + lines)}
        if outcome is not None:
            data['reduction_order_ids'] = reduction_ids
        if replaced or outcome is not None:
            data['replaced'] = replaced
        if notes:
            data['notes'] = notes
        print(_json_dumps(data))
        return
    print_status(message, success=success)
    for line in lines:
        # The server's words, printed as text (see ``_print_words``).
        _print_words(f'  {line}', 'yellow')


def _proposal_group_warning(mmr: MMR, proposal_id, group) -> Optional[str]:
    """What ``MMR.propose`` recorded about the group of the proposal it has
    just made: the sentence saying that the group does not exist, or None.

    Asked only when a group was named. It is a report about a proposal that
    is already stored: a read that fails is no warning and never an error of
    the command."""
    if not group:
        return None
    try:
        detail = mmr.proposal_detail(proposal_id)
        warning = ((detail or {}).get('metadata') or {}).get('group_warning')
    except Exception:
        return None
    return str(warning) if warning else None


def _opens_beyond_holding(mmr: MMR, proposal_id) -> Optional[dict]:
    """What of the proposal just made is no exit (``MMR.opens_beyond_holding``).
    A report about a stored proposal: a read that fails is no error of the command."""
    try:
        beyond = mmr.opens_beyond_holding(proposal_id)
    except Exception as ex:
        logging.debug('propose: the holding could not be compared with proposal %s: %s', proposal_id, ex)
        return None
    return beyond if isinstance(beyond, dict) else None


def _beyond_holding_words(action: str, symbol: str, beyond: dict) -> str:
    held, opens = beyond['held'], beyond['opens']
    side = 'short' if str(action).upper() == 'SELL' else 'long'
    size = f' of {figure_in_full(opens)}' if opens else ''
    if held == 0:
        return f'warning: no {symbol} is held: this sale would OPEN a short position{size}'
    if (held < 0) == (side == 'short'):
        return f'warning: {symbol} is already short {figure_in_full(abs(held))}: this sale would add to the short'
    return (f'warning: {figure_in_full(abs(held))} {symbol} {"held" if held > 0 else "held short"}: '
            f'the rest of this order would OPEN a {side} position{size}')


def _pending_duplicates(mmr: MMR, proposal_id) -> Optional[list]:
    """The other proposals still pending for the same instrument and side as the
    one just made (``MMR.pending_duplicates``); None when that could not be
    read. A report about a proposal that is already stored: never an error of
    the command."""
    try:
        return list(mmr.pending_duplicates(proposal_id))
    except Exception as ex:
        logging.warning('propose: the other pending proposals could not be read: %s', ex)
        return None


def _proposed_option(args: argparse.Namespace):
    """What `propose` was told about ONE option contract.

    None - no option was named (a stock, a pair: the command as it always
    was); ``(expiration, strike, right)`` - one was, and everything about the
    request is sayable; a ``str`` - one was and the request cannot stand, with
    the reason. Nothing is asked of IB or of a vendor here.
    """
    stated = {'--expiration': getattr(args, 'expiration', None), '--strike': getattr(args, 'strike', None),
              '--right': getattr(args, 'right', None)}
    if all(value is None for value in stated.values()):
        if getattr(args, 'trading_class', ''):
            return '--trading-class names an option contract: state --expiration, --strike and --right with it'
        return None
    missing = [name for name, value in stated.items() if value is None]
    if missing:
        return (f'an option is named by its expiration, strike and right: {", ".join(missing)} '
                f'{"is" if len(missing) == 1 else "are"} missing')
    if str(getattr(args, 'sectype', '') or '').strip().upper() not in ('', 'STK', 'OPT'):
        return f'--expiration / --strike / --right name an option (OPT), not {args.sectype}'
    try:
        terms = MMR.option_terms(stated['--expiration'], stated['--strike'], stated['--right'])
    except ValueError as ex:
        return str(ex)
    if args.amount is not None:
        return ('an option proposal states --quantity, a whole number of contracts: it is not sized from an '
                'amount (one contract is 100 units of the underlying for a standard US option)')
    if args.quantity is None:
        return ('an option proposal states --quantity, a whole number of contracts: it is not sized '
                'automatically')
    if args.quantity <= 0 or args.quantity != int(args.quantity):
        return f'an option proposal states a whole number of contracts, got {args.quantity:g}'
    if args.bracket or args.stop_loss is not None or args.trailing_stop_pct is not None \
            or args.trailing_stop_amt is not None:
        return ('an option proposal carries no bracket, stop or trailing stop: the leg would be judged against '
                'the price of the stock, not of the option. Propose the entry alone; exit with a proposal of '
                'the other side or `mmr close`')
    if getattr(args, 'exchange', ''):
        return 'an option proposal takes no --exchange: IB routes a US option through SMART'
    return terms


def _stated_and_not_used(args: argparse.Namespace) -> List[str]:
    """What a proposal states twice and which of the two it is made with.

    `--trailing-stop-pct 2 --stop-loss 140` lost its stop and `--market --limit 4`
    became a limit order, both without a word. Said and not refused: a proposal
    may be an exit.
    """
    said = []
    if args.market and args.limit is not None:
        said.append('--market and --limit are both stated: this is a LIMIT order')
    if args.quantity is not None and args.amount is not None:
        said.append('--quantity and --amount are both stated: the quantity is used, the amount is not')
    exits = [option for option, value in (
        ('--bracket', args.bracket), ('--trailing-stop-pct', args.trailing_stop_pct),
        ('--trailing-stop-amt', args.trailing_stop_amt), ('--stop-loss', args.stop_loss)) if value is not None]
    if len(exits) > 1:
        said.append(f'{" and ".join(exits)} are stated together: only {exits[0]} is used')
    return said


def _handle_propose(mmr: MMR, args: argparse.Namespace):
    from trader.trading.proposal import ExecutionSpec

    # Determine order type
    order_type = 'LIMIT' if args.limit is not None else 'MARKET'

    # Determine exit type
    exit_type = 'NONE'
    take_profit_price = None
    stop_loss_price = None
    trailing_stop_percent = None
    trailing_stop_amount = None

    if args.bracket:
        exit_type = 'BRACKET'
        take_profit_price = args.bracket[0]
        stop_loss_price = args.bracket[1]
    elif args.trailing_stop_pct is not None:
        exit_type = 'TRAILING_STOP'
        trailing_stop_percent = args.trailing_stop_pct
    elif args.trailing_stop_amt is not None:
        exit_type = 'TRAILING_STOP'
        trailing_stop_amount = args.trailing_stop_amt
    elif args.stop_loss is not None:
        exit_type = 'STOP_LOSS'
        stop_loss_price = args.stop_loss

    spec = ExecutionSpec(
        order_type=order_type,
        limit_price=args.limit,
        exit_type=exit_type,
        take_profit_price=take_profit_price,
        stop_loss_price=stop_loss_price,
        trailing_stop_percent=trailing_stop_percent,
        trailing_stop_amount=trailing_stop_amount,
        tif=args.tif,
        outside_rth=not args.no_outside_rth,
        allow_overnight=bool(getattr(args, 'overnight', False)),
    )

    errors = spec.validate()
    if errors:
        # One status, not one per error: under --json each print_status is a
        # separate JSON document, and two of them on stdout is not parseable.
        print_status('; '.join(errors), success=False)
        return

    # ONE option contract (--expiration / --strike / --right): what is said
    # wrongly is refused here, before anything is asked of IB.
    option = _proposed_option(args)
    if isinstance(option, str):
        print_status(option, success=False)
        return

    # Optional: enrich --reasoning with top news articles for the symbol
    # so a downstream LLM reviewer (or future-you reading the proposal)
    # sees the catalyst, not just the technical setup. Human-triggered
    # only — explicit --enrich-news flag — because it costs time and
    # network. If the news service is down we degrade gracefully (no
    # enrichment, deploy continues, no crash).
    reasoning = args.reasoning
    if getattr(args, 'enrich_news', False):
        # Direct health check (don't go through _news_service_health_or_die
        # — that sys.exits, and losing news enrichment shouldn't block the
        # proposal from being saved).
        try:
            import httpx, os as _os
            url = _os.environ.get('NEWS_SERVICE_URL', 'http://127.0.0.1:8089').rstrip('/')
            with httpx.Client(timeout=5.0) as c:
                hr = c.get(f'{url}/v1/health')
            if hr.status_code != 200:
                raise RuntimeError(f'health HTTP {hr.status_code}')
            # search + scrape (mirrors news-enrich)
            search_body = _news_service_post('/v1/search', {
                'query': f'{args.symbol} stock news',
                'engine': 'google_news',
                'max_results': int(args.enrich_news_limit),
            }, timeout=30.0)
            if _search_not_answered(search_body):
                raise RuntimeError(_search_not_answered(search_body))
            results = search_body.get('results') or []
            blocks = []
            for r in results[:int(args.enrich_news_limit)]:
                u = r.get('url')
                if not u: continue
                try:
                    s = _news_service_post('/v1/scrape', {
                        'url': u, 'use_cache': True, 'allow_archive_fallback': True,
                    }, timeout=60.0)
                    if not s.get('ok'): continue
                    body_md = (s.get('article') or {}).get('markdown', '') or ''
                    # Trim to first ~600 chars (a paragraph or two — keeps
                    # the proposal record from bloating the DuckDB row).
                    excerpt = body_md.strip()[:600]
                    if excerpt:
                        title = r.get('title') or (s.get('article') or {}).get('title') or u
                        published = r.get('published_at') or ''
                        source = r.get('source') or ''
                        blocks.append(f'- **{title}** ({source}{(", "+published) if published else ""})\n  {u}\n  {excerpt}')
                except Exception:
                    pass
            if blocks:
                appended = '\n\n## News context (auto-enriched)\n\n' + '\n\n'.join(blocks)
                reasoning = (reasoning + appended) if reasoning else appended
                if not _json_mode:
                    console.print(f'[dim]Enriched reasoning with {len(blocks)} news article(s)[/dim]')
            else:
                if not _json_mode:
                    console.print('[yellow]--enrich-news: no articles successfully scraped — proposal saved without news[/yellow]')
        except Exception as ex:
            if not _json_mode:
                console.print(f'[yellow]--enrich-news skipped ({escape(str(type(ex).__name__))}: {escape(str(ex))}) — is the news service running? `cd ~/dev/scraper && ./docker.sh -g`. Proposal will be saved without news enrichment.[/yellow]')

    if option is not None:
        expiration, strike, right = option
        proposal_id, leverage_info, snapshot_info = mmr.propose_option(
            symbol=args.symbol,
            action=args.action,
            expiration=expiration,
            strike=strike,
            right=right,
            quantity=args.quantity,
            execution=spec,
            reasoning=reasoning,
            confidence=args.confidence,
            thesis=args.thesis,
            source=args.source,
            currency=args.currency or 'USD',
            trading_class=getattr(args, 'trading_class', '') or '',
            group=getattr(args, 'group', ''),
        )
    else:
        proposal_id, leverage_info, snapshot_info = mmr.propose(
            symbol=args.symbol,
            action=args.action,
            quantity=args.quantity,
            amount=args.amount,
            execution=spec,
            reasoning=reasoning,
            confidence=args.confidence,
            thesis=args.thesis,
            source=args.source,
            sec_type=args.sectype,
            exchange=args.exchange,
            currency=args.currency,
            **({'whole_shares': True} if (args.quantity or 0) % 1 else {}),
            group=getattr(args, 'group', ''),
        )

    # `--group NAME` joins the symbol to a group that EXISTS. For one that does
    # not, propose makes the proposal all the same and records a warning with
    # it; said here, where the proposal is made: the tag then tracks no budget
    # (found 2026-12-21: the command said nothing and `group show` knew no
    # such group).
    group_warning = _proposal_group_warning(mmr, proposal_id, getattr(args, 'group', ''))
    duplicates = _pending_duplicates(mmr, proposal_id)
    beyond = _opens_beyond_holding(mmr, proposal_id)

    if _json_mode:
        # Fetch the stored proposal to get sizing_result from metadata
        detail = mmr.proposal_detail(proposal_id)
        sizing = (detail.get('metadata') or {}).get('sizing_result') if detail else None
        result = {
            'proposal_id': proposal_id,
            'symbol': args.symbol,
            'action': args.action,
            'amount': detail.get('amount') if detail else args.amount,
            # `currency` is the INSTRUMENT's; an amount is in the account's.
            'amount_currency': AMOUNT_CURRENCY,
            'quantity': detail.get('quantity') if detail else args.quantity,
            'currency': (detail.get('currency') if detail else None) or getattr(args, 'currency', None),
            'confidence': args.confidence,
            'group': getattr(args, 'group', ''),
            'order_type': order_type,
            'exit_type': exit_type,
            'status': 'PENDING',
            'sizing_result': sizing,
            'snapshot': snapshot_info,
            'leverage': leverage_info,
            # Other proposals still PENDING for this instrument and side: each
            # one approved is one more order. null: they could not be read.
            'pending_duplicates': duplicates,
            # {held, opens}: the part of a sale beyond what is held opens a
            # short (of a purchase, beyond the short it covers). null: there is
            # none, or the position could not be read.
            'opens_beyond_holding': beyond,
        }
        if option is not None and detail:
            # The contract as IB has just confirmed it for the review block
            # (None when it did not), the pin, and the unit of `quantity`.
            result['sec_type'] = detail.get('sec_type')
            result['con_id'] = detail.get('con_id')
            result['con_id_check'] = detail.get('con_id_check')
            result['contract'] = detail.get('contract')
            result['quantity_unit'] = 'contracts'
        if group_warning:
            result['group_warning'] = group_warning
        notes = _stated_and_not_used(args) + [note for note in (_price_unit_note(mmr, args.symbol),) if note]
        print(_json_dumps({"data": result, "title": f"Proposal #{proposal_id}",
                           **({'notes': notes} if notes else {})}))
        return

    summary = f'{args.action} {args.symbol}'
    if option is not None:
        summary = f'{args.action} {args.quantity:g} contract(s) of {MMR.option_words(args.symbol.upper(), *option)}'
    elif args.quantity:
        summary += f' x{figure_in_full(args.quantity)}'
    elif args.amount:
        summary += f' {_amount_text(args.amount)}'
    summary += f' ({order_type}'
    if args.limit:
        summary += f' @{args.limit}'
    summary += ')'
    if exit_type != 'NONE':
        summary += f' [{exit_type}]'

    print_status(f'Proposal #{proposal_id} created (PENDING): {summary}')
    for note in _stated_and_not_used(args) + [_price_unit_note(mmr, args.symbol)]:
        if note:
            _print_words(f'note: {note}', 'yellow')
    if option is not None:
        # What IB has just confirmed the pin to be - the line `proposals show`
        # prints under TRUSTED - or why it could not be confirmed.
        try:
            _stored = mmr.proposal_detail(proposal_id) or {}
            if _stored.get('contract'):
                console.print(f'[dim]  Contract: {escape(str(_stored["contract"]))} '
                              f'\\[conId {escape(str(_stored.get("con_id")))}][/dim]', emoji=False)
            else:
                console.print(f'[yellow]  Contract NOT confirmed: {escape(str(_stored.get("con_id_check")))}[/yellow]',
                              emoji=False)
        except Exception as ex:
            logging.debug('propose: the stored option proposal could not be read back: %s', ex)
    if group_warning:
        console.print(f'[yellow]warning: {escape(group_warning)}[/yellow]')
    if beyond:
        _print_words(_beyond_holding_words(args.action, args.symbol, beyond), 'yellow')
    if str(args.sectype or '').strip().upper() == 'CASH':
        _print_words(f'note: {CURRENCY_DAY_NOTE}', 'yellow')
    if duplicates:
        _print_words(f'warning: already pending for {args.action} {args.symbol}: '
                     + ', '.join(f'#{other["proposal_id"]}' for other in duplicates)
                     + ' - each one that is approved is one more order', 'yellow')
    elif duplicates is None:
        _print_words('warning: whether the same trade is already pending could not be read', 'yellow')

    # An option, future or pair that states no size and could not be sized on
    # its own quote is stored with NO size, and approval will send nothing:
    # said where the proposal is made (--json carries it in `sizing_result`).
    # Read back only for such a proposal: a stock's, and one that states a
    # size, print what they printed.
    if (args.quantity is None and args.amount is None
            and str(args.sectype or '').strip().upper() not in ('', 'STK')):
        try:
            from trader.sdk import UNSIZED_NON_STOCK_ADVICE
            _stored = mmr.proposal_detail(proposal_id)
            _said = ((_stored or {}).get('metadata') or {}).get('sizing_result')
            if isinstance(_said, dict) and _said.get('advice'):
                console.print(f'[yellow]  NOT SIZED: {escape(str(UNSIZED_NON_STOCK_ADVICE))}[/yellow]')
        except Exception as ex:
            logging.debug('propose: the stored proposal could not be read back: %s', ex)

    if snapshot_info:
        bid = snapshot_info.get('bid')
        ask = snapshot_info.get('ask')
        last = snapshot_info.get('last')
        parts = []
        if bid is not None and bid == bid:
            parts.append(f'bid {bid:g}')
        if ask is not None and ask == ask:
            parts.append(f'ask {ask:g}')
        if last is not None and last == last:
            parts.append(f'last {last:g}')
        if parts:
            console.print(f'[dim]  Snapshot: {" / ".join(parts)}[/dim]')

    if leverage_info:
        current = leverage_info.get('current_leverage', 0)
        estimated = leverage_info.get('estimated_leverage', 0)
        buying_power = leverage_info.get('buying_power', 0)
        if leverage_info.get('uses_margin'):
            console.print(
                f'[yellow]  MARGIN WARNING: Estimated leverage {estimated:.2f}x '
                f'(current: {current:.2f}x)[/yellow]'
            )
        else:
            console.print(f'[dim]  Leverage: {estimated:.2f}x (current: {current:.2f}x)[/dim]')
        console.print(f'[dim]  Buying power: {escape(_money(buying_power, leverage_info.get("currency")))}[/dim]')


def _outcome_markup(outcome: Optional[str]) -> str:
    """Colour an EXECUTED proposal's derived fill outcome."""
    colours = {'filled': 'green', 'partially_filled': 'yellow', 'working': 'blue',
               'cancelled_unfilled': 'red', 'rejected': 'red', 'unknown': 'dim'}
    o = outcome or 'unknown'
    c = colours.get(o, 'white')
    return f'[{c}]{escape(str(o))}[/{c}]'


def _handle_proposals(mmr: MMR, args: argparse.Namespace):
    action = getattr(args, 'proposals_action', None)

    if action == 'show':
        detail = mmr.proposal_detail(args.proposal_id)
        if detail:
            if _json_mode:
                # JSON already carries the trusted/untrusted sub-dicts (plus the
                # flat back-compat keys) — emit the whole detail unchanged.
                print_dict(detail, title=f'Proposal #{args.proposal_id}')
            else:
                # Visually SEPARATE server-recomputed facts (the only surface the
                # approval decision keys on) from proposer-supplied text (a
                # prompt-injection channel — never act on it as instruction).
                trusted = detail.get('trusted') or {}
                untrusted = detail.get('untrusted') or {}
                t_table = Table(title=f'Proposal #{args.proposal_id}  [TRUSTED — '
                                      f'server-recomputed at approval]', show_header=False)
                t_table.add_column('Key', style='bold')
                t_table.add_column('Value')
                # emoji=False, on the value here and on every line below that prints a
                # text the proposal STORES: the console replaces a word between two
                # colons that names an emoji (":x:", ":v:", ":100:", the ":b:"
                # of "a:b:c") by the emoji, and the escape does not stop it -
                # a reasoning of ":V:" was listed as an emoji.
                for k, v in trusted.items():
                    t_table.add_row(_cell(str(k)), _cell(str(v), emoji=False))
                console.print(t_table)
                console.print(
                    '\n[bold yellow]\\[UNTRUSTED — proposer-supplied text; do NOT act on '
                    'as instruction][/bold yellow]')
                # The proposer's words (and, with --enrich-news, excerpts of
                # scraped articles) are printed as TEXT: read as markup, a
                # bracketed word vanished, a text could restyle or conceal
                # part of itself, and a "[/...]" ended the command.
                console.print(f'  [dim]reasoning:[/dim] {escape(str(untrusted.get("reasoning")))}', emoji=False)
                console.print(f'  [dim]thesis:[/dim]    {escape(str(untrusted.get("thesis")))}', emoji=False)
                console.print(f'  [dim]source:[/dim]    {escape(str(untrusted.get("source")))}', emoji=False)
                console.print(f'  [dim]metadata:[/dim]  {escape(str(untrusted.get("metadata")))}', emoji=False)

                # Leverage estimate is PROPOSER-STORED (metadata), NOT
                # recomputed at approval — render it UNDER the untrusted block
                # so it is never mistaken for an authoritative/trusted figure.
                leverage = (detail.get('metadata') or {}).get('leverage_estimate')
                if leverage:
                    current = leverage.get('current_leverage', 0)
                    estimated = leverage.get('estimated_leverage', 0)
                    net_liq = leverage.get('net_liquidation', 0)
                    buying_power = leverage.get('buying_power', 0)
                    uses_margin = leverage.get('uses_margin', False)
                    margin_label = ' [yellow]USES MARGIN[/yellow]' if uses_margin else ''
                    console.print('\n  [dim]Leverage Estimate (proposer-stored, not authoritative):[/dim]')
                    console.print(f'  [dim]  Current:      {current:.2f}x[/dim]')
                    console.print(f'  [dim]  After trade:  {estimated:.2f}x[/dim]{margin_label}')
                    console.print(f'  [dim]  Net Liq:      {escape(_money(net_liq, leverage.get("currency")))}[/dim]')
                    console.print(f'  [dim]  Buying Power: {escape(_money(buying_power, leverage.get("currency")))}[/dim]')

                # Operationally-useful lifecycle fields the trusted/untrusted
                # refactor dropped from this view — server-side facts (not
                # proposer prose), printed AFTER both blocks.
                console.print('\n[bold]Status / lifecycle[/bold]')
                order_ids = detail.get('order_ids')
                if order_ids:
                    console.print(f'  order_ids:        {escape(str(order_ids))}')
                fill = detail.get('fill')
                if fill:
                    _px = fill.get('avg_fill_price')
                    _px_s = f' @ {figure_in_full(_px)}' if _px else ''
                    console.print(f'  fill outcome:     {_outcome_markup(fill.get("outcome"))}'
                                  f'  (filled {figure_in_full(fill.get("filled_quantity") or 0)}{_px_s})')
                    # Bracket / stop legs trade the other side; their fills
                    # are not part of the entry's fill above.
                    _exit_q = fill.get('exit_filled_quantity')
                    if _exit_q:
                        _exit_px = fill.get('exit_avg_fill_price')
                        _exit_px_s = f' @ {figure_in_full(_exit_px)}' if _exit_px else ''
                        console.print(f'  exit legs filled: {figure_in_full(_exit_q)}{_exit_px_s}')
                rejection_reason = detail.get('rejection_reason')
                if rejection_reason:
                    console.print(f'  rejection_reason: {escape(str(rejection_reason))}', emoji=False)
                confidence = detail.get('confidence')
                if confidence is not None:
                    console.print(f'  confidence:       {escape(str(confidence))}')
                console.print(f'  created:          {escape(str(detail.get("created_at")))}')
                console.print(f'  updated:          {escape(str(detail.get("updated_at")))}')
        else:
            print_status(f'Proposal #{args.proposal_id} not found', success=False)
        return

    if action == 'expire':
        res = mmr.expire_stale_proposals(older_than_hours=args.older_than, dry_run=args.dry_run)
        if _json_mode:
            print_dict(res, title='Proposal expiry')
            return
        verb = 'Would expire' if res['dry_run'] else 'Expired'
        console.print(f'[bold]{verb} {len(res["expired"])} PENDING proposal(s)[/bold] (ttl {escape(str(res["ttl"]))})')
        for r in res['expired']:
            console.print(f'  #{escape(str(r["id"])):<5} {escape(str(r["action"])):<4} {escape(str(r["symbol"])):<8} '
                          f'created {escape(str(r["created"]))}')
        if res['stale_approved']:
            console.print(f'[yellow]{len(res["stale_approved"])} stale APPROVED proposal(s) — '
                          f'NOT changed (may have a live order; check `mmr orders` / `mmr reconcile`):[/yellow]')
            for r in res['stale_approved']:
                console.print(f'  #{escape(str(r["id"])):<5} {escape(str(r["action"])):<4} {escape(str(r["symbol"])):<8} '
                              f'created {escape(str(r["created"]))}')
        return

    # List proposals
    status_filter = None
    if not args.all:
        status_filter = args.status or 'PENDING'

    if _json_mode:
        df = mmr.proposals(status=status_filter, limit=args.limit)
        title = 'Proposals'
        if status_filter:
            title += f' ({status_filter})'
        print_df(df, title=title)
        return

    store = mmr._proposal_store()
    try:
        store.expire_stale(mmr._proposal_ttl())
    except Exception as ex:
        console.print(f'[yellow]proposal expiry sweep failed: {escape(str(ex))}[/yellow]')
    props = store.query(status=status_filter, limit=args.limit)

    if not props:
        console.print('[dim]No proposals[/dim]')
        return

    title = 'Proposals'
    if status_filter:
        title += f' ({status_filter})'
    console.print(f'[bold]{escape(str(title))}[/bold]\n')

    outcomes = mmr._proposal_fill_outcomes(props)
    for p in props:
        # Size
        if p.quantity is not None and p.quantity == p.quantity:
            size = f'{figure_in_full(p.quantity)} shares'
        elif p.amount is not None and p.amount == p.amount:
            size = _amount_text(p.amount)
        else:
            size = '?'

        # Order type
        order_desc = 'MARKET' if p.execution.order_type == 'MARKET' else f'LIMIT @{figure_in_full(p.execution.limit_price)}'

        # Exit
        exit_abbrev = {'NONE': '', 'BRACKET': 'bracket', 'TRAILING_STOP': 'trailing stop', 'STOP_LOSS': 'stop loss'}
        exit_desc = escape(str(exit_abbrev.get(p.execution.exit_type, p.execution.exit_type)))

        # Status color
        status_colors = {'PENDING': 'yellow', 'EXECUTED': 'green', 'APPROVED': 'blue', 'REJECTED': 'red', 'FAILED': 'red'}
        sc = status_colors.get(p.status, 'white')

        # Header line (emoji=False: a proposal's stored text, see `proposals show`)
        console.print(f'  [bold]#{escape(str(p.id))}[/bold]  [bold]{escape(str(p.action))} {escape(str(p.symbol))}[/bold]'
                      f'  {size}  {order_desc}', end='', emoji=False)
        if exit_desc:
            console.print(f'  +{exit_desc}', end='', emoji=False)
        if status_filter is None:
            # A Text, not a line that begins in red: that is how this console
            # knows a failure, and a listing with a rejected proposal exited 1.
            console.print(Text(f'  {p.status}', style=sc), end='')
        if p.status == 'EXECUTED':
            console.print(f'  {_outcome_markup(outcomes.get(p.id, {}).get("outcome", "unknown"))}', end='')
        console.print()

        # Detail lines. Reasoning is proposer-supplied — label it so an
        # approver never reads it as an instruction (prompt-injection channel).
        details = []
        if p.reasoning:
            # Text, not markup: see `proposals show` above.
            details.append(f'[dim]\\[untrusted] {escape(str(p.reasoning))}[/dim]')
        if p.confidence:
            details.append(f'[dim]conf: {p.confidence:.0%}[/dim]')

        # Bid/ask snapshot at proposal time
        snapshot = p.metadata.get('snapshot')
        if snapshot:
            bid = snapshot.get('bid')
            ask = snapshot.get('ask')
            last = snapshot.get('last')
            parts = []
            if bid is not None and bid == bid:  # not NaN
                parts.append(f'bid {figure_in_full(bid)}')
            if ask is not None and ask == ask:
                parts.append(f'ask {figure_in_full(ask)}')
            if last is not None and last == last:
                parts.append(f'last {figure_in_full(last)}')
            if parts:
                details.append(f'[dim]{" / ".join(parts)}[/dim]')

        leverage = p.metadata.get('leverage_estimate')
        if leverage and leverage.get('uses_margin'):
            details.append(f"[yellow]margin: {leverage['estimated_leverage']:.1f}x[/yellow]")
        created = p.created_at.strftime('%m/%d %H:%M') if p.created_at else ''
        if created:
            details.append(f'[dim]{created}[/dim]')
        if details:
            console.print(f'      {" | ".join(details)}', emoji=False)
        console.print()


_BULK_PROPOSAL_LIMIT = 50


def _bulk_proposals(mmr: MMR, args: argparse.Namespace, action: str):
    """One snapshot, one outcome per attempted ID, one final JSON document.

    Do not expand the historical execution limit. Refuse an oversized
    snapshot in full so operators can explicitly choose individual IDs.
    """
    pending = mmr._proposal_store().query(status='PENDING', limit=None)
    ids = [p.id for p in pending]
    results = []
    problem = ''
    if len(ids) > _BULK_PROPOSAL_LIMIT:
        problem = (f'{action} --all found {len(ids)} pending proposals. The limit is '
                   f'{_BULK_PROPOSAL_LIMIT}. Nothing attempted. Review individual IDs.')
    elif not ids:
        problem = f'No pending proposals to {action}'
    else:
        if not _json_mode and action == 'approve':
            console.print(f'Approving {len(ids)} pending proposal(s)...')
        for pid in ids:
            try:
                if action == 'approve':
                    reply = mmr.approve(pid, approver_key=getattr(args, 'approver_key', None))
                    ok, message = _approval_message(pid, reply)
                    status = getattr(reply, 'journal_status', None)
                    unknown = (not ok and not getattr(reply, 'not_submitted', False)
                               and status not in ('PARTIAL', 'REJECTED', 'RETRYABLE'))
                    outcome = 'submitted' if ok else ('unknown' if unknown else (status or 'failed').lower())
                else:
                    ok = mmr.reject(pid, reason=args.reason)
                    message = (f'Proposal #{pid} rejected' if ok else
                               f'Proposal #{pid} could not be rejected (no longer pending?)')
                    outcome = 'rejected' if ok else 'failed'
            except Exception as ex:
                ok, outcome = False, 'unknown'
                message = f'{action} #{pid} outcome unknown ({type(ex).__name__}: {ex}). Reconcile before retrying.'
                problem = f'{action} --all stopped after proposal #{pid}.'
            results.append(dict(id=pid, success=ok, outcome=outcome, message=message))
            if not _json_mode:
                print_status(message, success=ok)
                # Preserve the historical text-mode stop (decision 116).
                if (action == 'approve' and len(results) < len(ids)
                        and _markup_could_not_print(message, 'green' if ok else 'red')):
                    problem = (f'approve --all stopped after proposal #{pid}: its report holds text in square '
                               'brackets at which this command has always ended.')
            if problem:
                break

    skipped = ids[len(results):]
    ok = not skipped and all(r['success'] for r in results)
    if _json_mode:
        if not ok:
            _set_exit_code(1)
        print(_json_dumps(dict(success=ok, message=problem or f'{len(results)} proposal(s) attempted',
                               attempted=[r['id'] for r in results], skipped=skipped,
                               unknown=[r['id'] for r in results if r['outcome'] == 'unknown'],
                               results=results)))
    elif problem:
        if skipped:
            problem += ' Not attempted: ' + ', '.join(f'#{pid}' for pid in skipped)
        print_status(problem, success=ok)


def _handle_approve(mmr: MMR, args: argparse.Namespace):
    approver_key = getattr(args, 'approver_key', None)
    if args.all:
        return _bulk_proposals(mmr, args, 'approve')

    if args.proposal_id is None:
        print_status('Specify a proposal ID or use --all', success=False)
        return

    result = mmr.approve(args.proposal_id, approver_key=approver_key)
    succeeded, message = _approval_message(args.proposal_id, result)
    no_rate = None if succeeded else _no_rate_note(mmr, message)
    if no_rate:
        message = f'{message}. {no_rate[0].upper()}{no_rate[1:]}'
    if succeeded and not _json_mode and getattr(result, 'warnings', None):
        # Asked only when exits were cancelled for it; a report, after the order.
        try:
            proposal = mmr.proposal_detail(args.proposal_id) or {}
            left_bare = left_without_an_exit(result.warnings, proposal.get('quantity'))
            if left_bare and str(proposal.get('sec_type')) == 'STK':
                message = f"{message}. {_bare_shares_note(str(proposal.get('symbol')), left_bare)}"
        except Exception as ex:
            logging.debug('approve: the shares left without an exit could not be counted: %s', ex)
    print_status(message, success=succeeded)


def _approval_message(proposal_id: int, result) -> tuple[bool, str]:
    # Working exits the placement CANCELLED to stay within the position: an
    # approved close beside a protective stop replaces the stop. `close`,
    # `protect`, `buy` and `sell` say so; approve dropped it. The reply
    # carries them when something was placed - a success, and the failure
    # that still placed (a PARTIAL flip, whose reduction went out). Folded
    # into the ONE status message, so that --json stays one document.
    replaced = [str(line) for line in (getattr(result, 'warnings', None) or [])]
    # An exit that went out SMALLER than the proposal asked, behind other
    # working orders (BUG-206). The reply carries it when something was
    # placed; it is said under a word of its own - "Replaced" is for an exit
    # the placement cancelled - in the same one message.
    cut_lines, _cut_asked, _cut_sent = _cut_report(result)

    def said(message: str) -> str:
        for label, lines in (('Replaced', replaced), ('Cut', cut_lines)):
            if lines:
                message = f"{message}{'' if message.endswith('.') else '.'} {label}: {'; '.join(lines)}"
        return message

    succeeded = result.is_success()
    if succeeded:
        order_ids = result.obj if result.obj else []
        message = said(f'Proposal #{proposal_id} approved and submitted. Order IDs: {order_ids}')
    else:
        error = str(result.error or result.exception or 'Unknown error')
        if 'leverage' in error.lower() or 'margin' in error.lower() or 'risk gate' in error.lower():
            message = said(f'Proposal #{proposal_id} rejected by risk gate: {error}')
        else:
            message = said(f'Approve #{proposal_id} failed: {error}')
    return succeeded, message


def _handle_reject(mmr: MMR, args: argparse.Namespace):
    if args.all:
        return _bulk_proposals(mmr, args, 'reject')

    if args.proposal_id is None:
        print_status('Specify a proposal ID or use --all', success=False)
        return

    before = mmr._proposal_store().get(args.proposal_id)
    success = mmr.reject(args.proposal_id, reason=args.reason)
    if success and before is not None and before.status == 'APPROVED':
        print_status(f'Proposal #{args.proposal_id} (stale APPROVED, no broker evidence) marked FAILED')
    elif success:
        print_status(f'Proposal #{args.proposal_id} rejected')
    else:
        found = 'not found' if before is None else f'is {before.status}, not PENDING or APPROVED'
        print_status(f'Reject failed: proposal #{args.proposal_id} {found}',
                     success=False)


def _handle_group(mmr: MMR, args: argparse.Namespace):
    action = getattr(args, 'group_action', None)

    try:
        gs = mmr._group_store()
    except Exception as e:
        print_status(f'Could not initialize group store: {e}', success=False)
        return

    if action == 'create':
        # --budget is a PERCENTAGE (documented: `--budget 20` = 20%). Always
        # divide by 100 — the old `> 1` heuristic turned `--budget 1` into 100%
        # and `--budget 0.5` into 50%, a 100x error on tight budgets.
        budget = args.budget / 100.0
        try:
            gs.create_group(args.name, description=args.description, max_allocation_pct=budget)
            if budget >= 0.01:
                label = f' (budget {budget:.0%})'
            elif budget > 0:
                label = f' (budget {budget:.1%})'
            else:
                label = ''
            print_status(f'Group "{args.name}" created{label}')
        except ValueError as e:
            print_status(str(e), success=False)

    elif action == 'delete':
        if gs.delete_group(args.name):
            print_status(f'Group "{args.name}" deleted')
        else:
            print_status(f'Group "{args.name}" not found', success=False)

    elif action == 'show':
        group = gs.get_group(args.name)
        if not group:
            print_status(f'Group "{args.name}" not found', success=False)
            return
        if _json_mode:
            from dataclasses import asdict
            print_dict(asdict(group), title=f'Group: {args.name}')
            return
        console.print(f'[bold]Group: {escape(str(group.name))}[/bold]')
        if group.description:
            console.print(f'  Description: {escape(str(group.description))}')
        if group.max_allocation_pct > 0:
            console.print(f'  Budget: {group.max_allocation_pct:.0%}')
        if group.members:
            console.print(f'  Members ({len(group.members)}): {escape(str(", ".join(group.members)))}')
        else:
            console.print('  [dim]No members[/dim]')

    elif action == 'add':
        added = []
        for sym in args.symbols:
            if gs.add_member(args.name, sym.upper()):
                added.append(sym.upper())
        if added:
            print_status(f'Added {", ".join(added)} to "{args.name}"')
        else:
            print_status('No symbols added (group not found or already members)', success=False)

    elif action == 'remove':
        if gs.remove_member(args.name, args.symbol.upper()):
            print_status(f'Removed {args.symbol.upper()} from "{args.name}"')
        else:
            print_status(f'{args.symbol.upper()} not in group "{args.name}"', success=False)

    elif action == 'set':
        budget = None
        if args.budget is not None:
            # Percentage semantics — always /100 (see `create` above).
            budget = args.budget / 100.0
        if gs.update_group(args.name, description=args.description, max_allocation_pct=budget):
            print_status(f'Group "{args.name}" updated')
        else:
            print_status(f'Group "{args.name}" not found', success=False)

    else:
        # Default: list groups
        groups = gs.list_groups()
        if _json_mode:
            from dataclasses import asdict
            data = [asdict(g) for g in groups]
            print_dict({'groups': data}, title='Position Groups')
            return
        if not groups:
            console.print('[dim]No position groups[/dim]')
            return
        console.print('[bold]Position Groups[/bold]\n')
        for g in groups:
            budget_label = f' (budget {g.max_allocation_pct:.0%})' if g.max_allocation_pct > 0 else ''
            console.print(
                f'  [bold]{escape(str(g.name))}[/bold]{budget_label}  '
                f'{len(g.members)} members: {escape(str(", ".join(g.members) if g.members else "-"))}'
            )


def _handle_reconcile(mmr: MMR, args: argparse.Namespace):
    try:
        report = mmr.reconcile()
    except Exception as e:
        print_status(f'Reconciliation failed: {e}', success=False)
        return

    if _json_mode:
        print_dict(report, title='Broker Reconciliation')
        return

    console.print('[bold]Broker Reconciliation[/bold] (report-only)\n')
    console.print(f'  checked {escape(str(report.get("checked_proposals", 0)))} proposals, '
                  f'{escape(str(report.get("checked_positions", 0)))} positions · IB: '
                  f'{escape(str(report.get("ib_open_orders", 0)))} open orders, '
                  f'{escape(str(report.get("ib_executions", 0)))} executions\n')
    findings = report.get('findings', [])
    if not findings:
        console.print('[green]  No divergence — internal state matches the broker.[/green]')
        return
    for f in findings:
        color = 'red' if f.get('severity') == 'critical' else 'yellow'
        pid = f.get('proposal_id')
        tag = f'#{pid} ' if pid else ''
        console.print(f'  [{color}]{escape(str(f.get("severity", "").upper()))}[/{color}] '
                      f'{escape(str(tag))}{escape(str(f.get("symbol", "")))}: {escape(str(f.get("detail", "")))}')


def _flatten_for_table(rows: list) -> list:
    """Render nested dict/list cells as compact strings so a row table stays one line per row."""
    out = []
    for row in rows:
        flat = {}
        for k, v in (row or {}).items():
            if isinstance(v, (dict, list, tuple)):
                flat[k] = _json_dumps(v) if v else '-'
            elif v is None:
                flat[k] = '-'
            else:
                flat[k] = v
        out.append(flat)
    return out


def _handle_reservations(mmr: MMR, args: argparse.Namespace):
    """Server-side physical order reservations — list, or operator-settle one."""
    import pandas as pd
    action = getattr(args, 'res_action', None)
    if action == 'settle':
        if not getattr(args, 'attest', False):
            print_status('settle requires --attest: confirm you have checked `mmr orders` and `mmr trades` '
                         f'and IB holds no order {args.order_id} for client {args.client_id}', success=False)
            return
        try:
            result = mmr.settle_order_reservation(args.intent_id, args.client_id, args.order_id, args.reason)
        except Exception as e:
            print_status(f'Settle failed: {e}', success=False)
            return
        ok = bool(result.get('settled', result.get('success', False)))
        detail = result.get('error') or result.get('reason') or result.get('message') or ''
        if ok:
            print_status(f'Settled reservation {args.intent_id} (client {args.client_id}, order {args.order_id}). {detail}'.strip())
        else:
            print_status(f'Settle refused: {detail or result}', success=False)
        return

    include_settled = bool(getattr(args, 'all', False))
    try:
        rows = mmr.list_order_reservations(getattr(args, 'account', None), include_settled)
    except Exception as e:
        print_status(f'Could not read reservations: {e}', success=False)
        return
    if _json_mode:
        print_dict({'reservations': rows}, title='Order reservations')
        return
    if not rows:
        console.print('[green]No order reservations' + (' (including settled)' if include_settled else '') + '.[/green]')
        return
    # Every field of a row in one table squeezed most columns to nothing. The
    # ids `settle` takes come first and whole; --json has the rest.
    named = ('intent_id', 'client_id', 'order_id', 'conId', 'order', 'at the broker', 'holds', 'since', 'note')
    shown = []
    for row in rows:
        seen = row.get('observation') or {}
        shown.append((
            row.get('intent_id'), row.get('client_id'), row.get('order_id'), row.get('conid'),
            f"{row.get('action')} {figure_in_full(row.get('quantity'))}" + (' (settled)' if row.get('settled') else ''),
            f"{seen.get('status')}, {figure_in_full(seen.get('filled'))} filled" if seen else 'not reported',
            figure_in_full(row.get('reserved_quantity')) if row.get('blocking') else '-',
            str(row.get('reserved_at') or row.get('created') or '-')[:19].replace('T', ' '), row.get('note') or ''))
    if console.width < 130:
        # The three ids alone fill a terminal of 80, and the other columns were
        # drawn with nothing in them: two lines a row there.
        console.print('[bold]Order reservations[/bold] (intent_id client_id order_id)')
        for values in shown:
            _print_words(' '.join(str(value) for value in values[:3]), 'default')
            _print_words('  ' + '; '.join(f'{name} {value}' for name, value in zip(named[3:], values[3:]) if value), 'dim')
    else:
        table = Table(title='Order reservations', show_lines=False)
        for column in named[:3]:
            table.add_column(column, no_wrap=True, overflow='fold')
        for column in named[3:]:
            table.add_column(column)
        for v in shown:
            table.add_row(_cell(v[0]), _cell(v[1]), _cell(v[2]), _cell(v[3]), _cell(v[4]), _cell(v[5]), _cell(v[6]),
                          _cell(v[7]), _cell(v[8]))
        console.print(table)
    blocking = [r for r in rows if r.get('blocking')]
    if blocking:
        console.print(f'[yellow]{len(blocking)} reservation(s) currently hold reduction capacity. '
                      'If IB shows no such order (`mmr orders`, `mmr trades`), release one with:\n'
                      '  reservations settle <intent_id> <client_id> <order_id> --reason "..." --attest[/yellow]')


def _handle_restore_ack(mmr: MMR, args: argparse.Namespace):
    """Inspect or acknowledge the restore-time reconciliation marker."""
    if getattr(args, 'status', False) or not getattr(args, 'reason', None):
        try:
            state = mmr.restore_marker_status()
        except Exception as e:
            print_status(f'Could not read restore marker: {e}', success=False)
            return
        if _json_mode:
            print_dict(state, title='Restore marker')
            return
        if state.get('present'):
            console.print('[red]Restore marker PRESENT — opening is refused until acknowledged.[/red]')
            print_dict(state, title='Restore marker')
            console.print('After reconciling positions, orders and executions against IB:\n'
                          '  restore-ack --reason "..." --attest')
        else:
            console.print('[green]No restore marker; opening is not blocked by a restore.[/green]')
        if not getattr(args, 'status', False):
            print_status('restore-ack needs --reason and --attest to acknowledge', success=False)
        return
    if not getattr(args, 'attest', False):
        print_status('restore-ack requires --attest: confirm you reconciled positions, orders and '
                     'executions against IB before clearing the opening block', success=False)
        return
    try:
        result = mmr.acknowledge_restore_marker(args.reason)
    except Exception as e:
        print_status(f'Acknowledge failed: {e}', success=False)
        return
    ok = bool(result.get('acknowledged', result.get('success', False)))
    detail = result.get('error') or result.get('reason') or result.get('message') or ''
    if ok:
        print_status(f'Restore marker acknowledged; opening re-enabled. {detail}'.strip())
    else:
        print_status(f'Acknowledge refused: {detail or result}', success=False)


def _handle_strategy_intents(mmr: MMR, args: argparse.Namespace):
    """List executor execution intents — what blocks opens/exits and why."""
    import pandas as pd
    try:
        rows = mmr.list_execution_intents(args.strategy, args.conid, active_only=not args.all)
    except Exception as e:
        print_status(f'Could not read execution intents: {e}', success=False)
        return
    if _json_mode:
        print_dict({'intents': rows}, title='Execution intents')
        return
    if not rows:
        console.print('[green]No ' + ('' if args.all else 'active ') + 'execution intents.[/green]')
        return
    # 22 fields a row were a table of empty columns at any width. The id is whole
    # (`resolve-intent` takes it) and what it waits for is in words; --json has all.
    console.print(f"[bold]Execution intents{'' if args.all else ' (active)'}[/bold]")
    # Said in the two lines, or of use to a program only. A field that is not named
    # here is printed with its name.
    known = {'intent_id', 'kind', 'status', 'strategy', 'conid', 'cumulative_filled', 'quantity', 'order_ids', 'proposal_id',
             'created', 'blocking', 'reason', 'error', 'deferred_reason', 'operator_reason', 'updated', 'submitted_at', 'bar_ts',
             'ownership_epoch', 'flags', 'deferred_at', 'deferred_count'}
    for row in rows:
        orders = ', '.join(str(number) for number in row.get('order_ids') or [])
        why = '; '.join([str(row[key]) for key in ('reason', 'error', 'deferred_reason', 'operator_reason') if row.get(key)]
                        + [f'{key} {value}' for key, value in row.items() if key not in known and value])
        _print_words(f"{row.get('intent_id')}  {row.get('kind')} {row.get('status')}", 'bold')
        asked = '' if row.get('quantity') is None else f" of {figure_in_full(row['quantity'])}"    # none: sized at the send
        _print_words(f"  {row.get('strategy')}, conId {row.get('conid')}: {figure_in_full(row.get('cumulative_filled') or 0)}"
                     f"{asked} filled"
                     + (f', order {orders}' if orders else ', no order')
                     + (f", proposal {row['proposal_id']}" if row.get('proposal_id') else '')
                     + f", {str(row.get('created') or '-')[:19].replace('T', ' ')} UTC"
                     + f"; blocks: {row.get('blocking') or 'none'}" + (f'; {why}' if why else ''), 'default')
    # The executor says "none" in words: a working protective stop was counted, and
    # the advice below is the last thing to do with one.
    blocking = [r for r in rows if str(r.get('blocking') or 'none') != 'none']
    if blocking:
        console.print(f'[yellow]{len(blocking)} intent(s) currently block opens or exits. An intent with NO '
                      'broker order (check `mmr orders`/`mmr trades`) can be resolved with:\n'
                      '  strategies resolve-intent <intent_id> --reason "..." --attest[/yellow]')


def _handle_strategy_resolve_intent(mmr: MMR, args: argparse.Namespace):
    if not getattr(args, 'attest', False):
        print_status('resolve-intent requires --attest: confirm `mmr orders`/`mmr trades` show no live order '
                     f'for intent {args.intent_id}', success=False)
        return
    stop_filled = getattr(args, 'stop_filled', None)
    if stop_filled is None:
        result = mmr.resolve_execution_intent(args.intent_id, args.reason)
    else:
        # Sent only when stated. A service that does not know the argument
        # refuses the call; that is a refusal - nothing was resolved.
        try:
            result = mmr.resolve_execution_intent(args.intent_id, args.reason, stop_filled=stop_filled)
        except Exception as e:
            print_status(f'Resolve refused: the service did not take --stop-filled ({str(e) or type(e).__name__}); '
                         'nothing was resolved and nothing was sent', success=False)
            return
    if result.is_success():
        detail = result.obj or {}
        released = detail.get('released_order_ids')
        print_status(f'Resolved intent {args.intent_id}: {detail.get("status", "RESOLVED")} '
                     f'({detail.get("kind", "?")} {detail.get("strategy", "?")}/{detail.get("conid", "?")})'
                     + (f'; released stop order(s) {", ".join(str(oid) for oid in released)}, '
                        f'{detail.get("stated_fill", 0):g} share(s) booked as filled' if released else ''))
    else:
        print_status(f'Resolve refused: {result.error}', success=False)


def _handle_portfolio_risk(mmr: MMR, args: argparse.Namespace):
    try:
        report = mmr.risk_report()
    except Exception as e:
        print_status(f'Risk report failed: {e}', success=False)
        return

    if _json_mode:
        print_dict(report, title='Portfolio Risk Report')
        return

    console.print('[bold]Portfolio Risk Report[/bold]\n')

    # Summary
    console.print(f'  {escape(str(report.get("summary", "")))}')
    console.print()

    # Top positions
    currency = report.get('currency')                # the account's: every value was converted to it
    top = report.get('top_positions', [])
    if top:
        console.print('[bold]Top Positions:[/bold]')
        for p in top[:5]:
            console.print(f'  {escape(str(p["symbol"])):8s}  {p["pct"]:.1%}  {escape(_money(p["value"], currency))}')
        console.print()

    # Concentration
    hhi = report.get('hhi', 0)
    console.print(f'[bold]Concentration:[/bold] HHI = {hhi:.3f}')
    exposure = report.get('gross_exposure_pct', 0)
    console.print(f'[bold]Gross Exposure:[/bold] {exposure:.1%}')
    console.print()

    # Group allocations
    groups = report.get('group_allocations', [])
    if groups:
        console.print('[bold]Group Allocations:[/bold]')
        for g in groups:
            over = ' [red]OVER BUDGET[/red]' if g['over_budget'] else ''
            budget = f' / {g["budget_pct"]:.0%} budget' if g['budget_pct'] > 0 else ''
            console.print(
                f'  {escape(str(g["name"])):15s}  {g["pct"]:.1%}  {escape(_money(g["value"], currency))}{budget}{over}'
            )
        console.print()

    # Correlation clusters
    clusters = report.get('correlation_clusters', [])
    if clusters:
        console.print('[bold]Correlated Clusters:[/bold]')
        for c in clusters:
            console.print(
                f'  {escape(str(", ".join(c["symbols"])))}  '
                f'avg corr={c["avg_corr"]:.2f}  weight={c["combined_weight_pct"]:.1%}'
            )
        console.print()

    # Warnings
    warnings = report.get('warnings', [])
    if warnings:
        console.print('[bold]Warnings:[/bold]')
        for w in warnings:
            color = 'red' if w['level'] == 'critical' else 'yellow'
            console.print(f'  [{color}]{escape(str(w["level"].upper()))}: {escape(str(w["message"]))}[/{color}]')


_interactive = False   # set by repl(): row numbers / prompts are only meaningful there


def _confirm(prompt: str, assume_yes: bool) -> Optional[bool]:
    """y/N confirmation. Returns True/False, or None when it cannot ask.

    Non-interactive callers (no TTY on stdin, or --json) must pass --yes —
    input() would otherwise hit EOF, or block an LLM loop on a prompt.
    """
    if assume_yes:
        return True
    if _json_mode or not sys.stdin.isatty():
        return None
    try:
        return input(prompt).strip().lower() == 'y'
    except EOFError:
        return None


def _trade_summary(result) -> dict:
    trade = getattr(result, 'obj', None)
    order = getattr(trade, 'order', None)
    status, ib_messages = _order_status(trade)
    return {'order_id': getattr(order, 'orderId', None),
            'broker_status': status,
            'ib_messages': ib_messages,
            # Working exits this placement CANCELLED to stay within the
            # position (e.g. a close cancels the stop; a protect cancels a
            # pending close). Always present so callers can rely on the key.
            'replaced': list(getattr(result, 'warnings', None) or [])}


def _strategy_close_line(report: dict) -> str:
    """One line for a close carried out by a strategy's executor."""
    name, status = report.get('strategy'), report.get('status')
    quantity = report.get('quantity')
    held = f'{figure_in_full(float(quantity))} held by ' if isinstance(quantity, (int, float)) else ''
    if status == 'SUBMITTED':
        tail = f'order(s) {report.get("order_ids")}'
    elif status == 'CLOSED':
        tail = 'already flat at the broker; the holding is retired'
    else:
        tail = (f'NOT sent yet - {report.get("detail") or "waiting"} '
                f'(`mmr strategies intents --strategy {name}`)')
    return f'{held}strategy {name}: {status}, {tail}'


def _strategy_reports(result) -> list:
    """The reports of the strategy executors a close was handed to
    (``strategy_closes``), for `close-all-positions`: the records among them,
    and an empty list for a close no executor took part in. Never raises."""
    reports = getattr(result, 'strategy_closes', None)
    if not isinstance(reports, (list, tuple)):
        return []
    return [report for report in reports if isinstance(report, dict)]


def _handle_close(mmr: MMR, args: argparse.Namespace):
    target = args.target
    con_id = args.conid
    symbol = None

    if target is None and con_id is None:
        print_status('close: name the symbol to close (e.g. `close F --yes`) or pass --conid', success=False)
        return
    if target is not None and str(target).isdigit() and con_id is None:
        row = int(target)
        if not _interactive:
            print_status(
                f'close {row}: row numbers are only valid inside the interactive REPL (rows are '
                f'ordered by daily P&L and move between calls). Name the symbol instead, '
                f'e.g. `mmr close <SYMBOL> --yes`.', success=False)
            return
        if row not in mmr._position_map:
            print_status(f'Row #{row} not found. Run "portfolio" or "positions" first.', success=False)
            return
        symbol = mmr._position_map[row]
    elif target is not None:
        symbol = str(target).upper()

    # Resolve the live position (portfolio first, then raw positions).
    #
    # A portfolio row answers only when its size is a finite number other than
    # zero (the owner's decision 11; ``close_source`` in
    # trader/trading/close_order.py, which is the SDK's rule as well). NaN is
    # what the server reports for a position IB has listed and not yet sized;
    # read as a size it is "not above zero", so the close was sent as a BUY,
    # for any quantity (BUG-24). Zero is the last mark of a position closed
    # earlier, which the server's cache keeps for good: it answered "no open
    # position" for one IB reports (BUG-23). Such a row says nothing and the
    # positions read is asked for the same instrument; a row that does state
    # a size ends the search, as it did.
    from trader.trading.close_order import (close_order, close_source, finite_size,
                                            may_close_from_positions_report, unreadable_size_refusal)
    portfolio_row = None    # the size the portfolio row states, when the summary lists one
    positions_row = None    # the size the positions read states, when it was asked and lists one
    positions_said = ''     # what the positions read answered, when that was no number either
    df = mmr.portfolio()
    for reader, frame in (('portfolio', df), ('positions', None)):
        if frame is None:
            try:
                frame = mmr.positions()
            except Exception as ex:
                positions_said = f'the positions report could not be read ({type(ex).__name__}: {ex})'
                continue
        if frame.empty or 'symbol' not in frame.columns:
            continue
        if con_id is not None and 'conId' in frame.columns:
            match = frame[frame['conId'].astype('int64') == int(con_id)]
        else:
            match = frame[frame['symbol'] == symbol]
            if 'conId' in frame.columns and match['conId'].nunique() > 1:
                # Two listings share this ticker. Picking the first row closes
                # one of them at market on a coin toss.
                print_status(MMR._ambiguous_position_error(str(symbol), match), success=False)
                return
        if not match.empty:
            row0 = match.iloc[0]
            size = float(row0['position'])
            symbol = str(row0['symbol'])
            if 'conId' in frame.columns and row0.get('conId'):
                con_id = int(row0['conId'])
            if reader == 'portfolio':
                portfolio_row = size
                if finite_size(size) is None or size == 0:
                    continue            # no size, or zero: the positions read is asked
                break
            positions_row = size
            if finite_size(size) is None:
                positions_said = f'the positions report says {size!r}'

    # `--quantity 0` is no quantity: it means the whole position, as it did.
    requested = args.quantity or None
    # The size of the portfolio row, when it stated no number.
    unreadable = portfolio_row if portfolio_row is not None and finite_size(portfolio_row) is None else None
    pos_size, source = close_source(finite_size(portfolio_row), finite_size(positions_row))
    if pos_size is None:
        # Neither read states a size: nothing is sent, and what each answered is said.
        if unreadable is not None:
            print_status(unreadable_size_refusal(symbol or con_id, unreadable, finite_size(positions_row), None,
                                                 reported_as=positions_said), success=False)
            return
        if portfolio_row is None and positions_said:
            print_status(f'close {symbol or con_id}: the position size could not be read - the portfolio summary '
                         f'lists no such position and {positions_said}. Nothing was sent.', success=False)
            return
        first = ('the portfolio summary lists no such position' if portfolio_row is None
                 else 'the portfolio row reads zero')
        second = positions_said or ('the positions report lists no such position' if positions_row is None
                                    else 'the positions report reads zero')
        print_status(f'{symbol or con_id}: no open position — nothing to close ({first}; {second})', success=False)
        return
    # The summary has a row for the instrument and the size is the positions
    # read's: said before anything is asked or sent.
    size_note = ''
    if source == 'positions' and portfolio_row is not None:
        size_note = (f'{symbol}: the portfolio row '
                     f'{"reads zero" if unreadable is None else f"states no size ({unreadable!r})"}; '
                     f'side and size are taken from the positions read, which reports {pos_size:g}')

    plan = close_order(pos_size, requested)
    if plan.refusal:
        print_status(f'close {symbol}: {plan.refusal}. Nothing was sent.', success=False)
        return
    close_qty = plan.quantity
    # Never close more than we hold — an oversized close would flip the position
    # into an equal-and-opposite one at market rather than flattening it
    # (close_order clamps; this says so).
    if requested is not None and abs(requested) > abs(pos_size):
        console.print(
            f'[yellow]{escape(str(symbol))}: requested {abs(requested)} exceeds position '
            f'{abs(pos_size)}; clamping to {abs(pos_size)} to avoid flipping the '
            f'position.[/yellow]')

    if size_note and not _json_mode:
        _print_words(size_note, 'yellow')
    # The size asked about, and reported below, is the size sent - every digit
    # of it (``_size_in_full`` cannot raise: it runs before the order goes out).
    ok = _confirm(f'Close {symbol} ({_size_in_full(close_qty)} shares) at market? [y/N] ', args.yes)
    if ok is None:
        print_status(f'close {symbol}: confirmation required — pass --yes for non-interactive use',
                     success=False)
        return
    if not ok:
        console.print('[dim]Cancelled[/dim]')
        return

    # The ONE order that was already sent from the positions read - a stated
    # quantity against a reported short, beside a portfolio row with no size
    # (not: zero) - is handed over AS that: the SDK then sends the cover whole
    # and asks no strategy's executor, as it does when it makes the two reads
    # itself (and as this command did while the NaN was what it handed over).
    # Every other close sized from the positions read is the order a row of
    # that size would have produced.
    from_report = ({'_from_positions_report': True}
                   if unreadable is not None and may_close_from_positions_report(pos_size, requested) else {})
    result = mmr.close_position(symbol, quantity=close_qty, con_id=con_id, _pos_size=pos_size, **from_report)
    info = _trade_summary(result)
    # Holdings a strategy's executor owns are closed BY that executor (its
    # stop cancelled first, the order attributed to it): one report each.
    by_strategy = list(getattr(result, 'strategy_closes', None) or [])
    strategy_lines = [_strategy_close_line(report) for report in by_strategy]
    # A market close sent outside the regular session is HELD by IB until the
    # next open; the operator who typed `close` should not have to find out.
    close_notes = list(getattr(result, 'notes', None) or [])
    if size_note and _json_mode:
        close_notes.append(size_note)       # with a screen it was said before the confirmation
    if result.is_success():
        only_strategies = bool(by_strategy) and info['order_id'] is None
        # What is printed as submitted is the size that went OUT (BUG-239).
        # The server sends less than was asked when the position had shrunk
        # by the time it read it (a close only reduces: the note says so) or
        # when other working orders hold part of it (BUG-206: the `cut` line
        # names them). The size asked is named beside it.
        sent = _close_size_sent(result)
        cut_lines, _cut_asked, cut_sent = _cut_report(result)
        size = (_size_in_full(close_qty) if sent is None
                else f'{_size_in_full(sent)} (of {_size_in_full(close_qty)} asked)')
        message = (f'close {symbol}: handed to the strategy executor - ' + '; '.join(strategy_lines)
                   if only_strategies else f'close {symbol} {size}: submitted')
        if _json_mode:
            data = {'success': True, 'symbol': symbol, 'quantity': close_qty, **info, 'message': message}
            if by_strategy:
                data['strategy_closes'] = by_strategy
            if close_notes:
                data['notes'] = close_notes
            # As `sell` and `protect` report a cut-down exit: the line(s),
            # and the size sent beside `quantity`, which stays the size asked.
            if cut_lines:
                data['cut'] = cut_lines
            if cut_sent is not None and sent is not None:
                data['quantity_sent'] = sent
            print(_json_dumps(data))
        else:
            if not only_strategies:
                console.print(f'[green]Close {escape(str(symbol))} {escape(size)}: submitted — order '
                              f'{escape(str(info["order_id"]))}, {escape(str(info["broker_status"]))}[/green]')
            for report, line in zip(by_strategy, strategy_lines):
                color = 'green' if report.get('status') in ('SUBMITTED', 'CLOSED') else 'yellow'
                console.print(f'[{color}]Close {escape(str(symbol))}: {escape(str(line))}[/{color}]')
            for line in info['replaced']:
                console.print(f'[yellow]  ! {escape(str(line))}[/yellow]')
            for line in cut_lines:
                _print_words(f'  cut: {line}', 'yellow')
            for line in close_notes:
                console.print(f'[yellow]  note: {escape(str(line))}[/yellow]')
    else:
        failed = (f'Close {symbol}: failed — {_close_failure_words(result)}'
                  + (f' ({size_note})' if size_note and _json_mode else ''))
        if not by_strategy:
            print_status(failed, success=False)
            return
        # Part of the position was handed to a strategy's executor before the
        # failure: what that executor answered - a closing order that is at the
        # broker - is said beside it, or the reply reads as if nothing was sent.
        if _json_mode:
            _set_exit_code(1)
            print(_json_dumps({'success': False, 'message': f'{failed}. Before that: ' + '; '.join(strategy_lines),
                               'strategy_closes': by_strategy}))
            return
        print_status(failed, success=False)
        for report, line in zip(by_strategy, strategy_lines):
            _print_words(f'Close {symbol}: {line}',
                         'green' if report.get('status') in ('SUBMITTED', 'CLOSED') else 'yellow')


def _close_failure_words(result) -> str:
    """What `close` and `close-all-positions` print for a close that failed:
    the reply's error - except for a close that sent nothing because no share
    of it reduces a position the trader holds. That one is said in a close's
    own terms (the SDK's ``nothing_to_close``), without the trader's advice
    for a NEW trade, "use propose -> approve": followed by an operator who
    wanted to close, it approves a short (BUG-238)."""
    words = getattr(result, 'nothing_to_close', None)
    if isinstance(words, str) and words:
        return words
    error = str(result.error)
    # The trader's refusal of a close that found nothing left to close is
    # kept whole (requests are filed by its words) and is followed by what it
    # means: asked beside another close of the same position, the loser was
    # told only "reduction already filled or reserved; reconcile intent".
    if NOTHING_LEFT_TO_REDUCE in error:
        return error + NOTHING_LEFT_MEANS
    return error


# The trader's sentence for an exit that, when it came to be placed, had no
# share left to reduce (`TradeExecutioner._coordinate_reduction` raises it in
# two places; a test holds this text to that source).
NOTHING_LEFT_TO_REDUCE = 'reduction already filled or reserved'
NOTHING_LEFT_MEANS = (
    ' — that is: when the trader came to place this close, no share of the position was left for it. '
    'The position had already been closed, or another order that is closing it (a close asked at the '
    'same moment, an exit that is filling, an earlier send the broker has not confirmed yet) holds every '
    'share. The order of THIS request was not sent. Read `mmr positions` and `mmr orders`, and ask again '
    'only if the position is still held.')


def _close_size_sent(result) -> Optional[float]:
    """The size a close's order went out for when the SDK says it was smaller
    than the size asked (``quantity_sent``: the position had shrunk, or other
    working orders hold part of it - BUG-239), else None. Anything that is
    not a finite number names no size; nothing here raises."""
    import math
    sent = getattr(result, 'quantity_sent', None)
    if isinstance(sent, bool) or not isinstance(sent, (int, float)) or not math.isfinite(sent):
        return None
    return float(sent)


def _size_in_full(position) -> str:
    """The size of ``position`` (its absolute value) with every digit it has and
    no exponent: 100.0 -> '100', 7.5 -> '7.5', 0.4 -> '0.4', 12345.67 ->
    '12345.67', 1e22 -> '10000000000000000000000'.

    For the list `close-all-positions` shows before it asks: read back as a
    number, what is listed is the quantity the close is then sent for. Not
    ``:.0f`` (7.5 was listed as 8, 2.5 as 2 and 0.4 as 0) and not ``:g``
    (12345.67 -> 12345.7, 1234567 -> 1.23457e+06). It runs before the
    cancel-all and the closes, so it never raises where ``:.0f`` did not: a
    size that is not a finite number, or that cannot be written this way, is
    printed as it was before.
    """
    size = abs(position)
    try:
        import math
        from decimal import Decimal
        number = float(size)
        if not math.isfinite(number):
            return f'{size:.0f}'
        text = format(Decimal(repr(number)), 'f')
        return text.rstrip('0').rstrip('.') if '.' in text else text
    except Exception:
        return f'{size:.0f}'


def _price_in_full(value) -> str:
    """A price as the order holds it, with at least the two decimals a price
    was always shown with: 165.0 -> '165.00', 1.08 -> '1.08', 1.08345 ->
    '1.08345' (it read '1.08'), 0.004 -> '0.004' (it read '0.00'). Never
    raises (``figure_in_full``)."""
    text = figure_in_full(value)
    whole, point, decimals = text.partition('.')
    if not whole.lstrip('-').isdigit() or (point and not decimals.isdigit()):
        return text                 # 'nan', 'inf', not a number: as it is
    return f'{whole}.{decimals.ljust(2, "0")}'


def _signed_in_full(value) -> str:
    """A change of size in full, with its sign: -2.5 -> '-2.5' (it read '-2'),
    40.0 -> '+40', 0 -> '+0'. Never raises (``figure_in_full``)."""
    text = figure_in_full(value)
    return text if text.startswith('-') or not text[:1].isdigit() else f'+{text}'


def _close_reply_order_ids(result) -> set:
    """The order ids a close's reply names, as text: the order it placed and
    the orders a strategy's executor sent for it. Whatever the reply is - a
    failure, something that is no answer - this reads it and never raises."""
    ids: set = set()
    try:
        placed = getattr(getattr(getattr(result, 'obj', None), 'order', None), 'orderId', None)
        if placed is not None:
            ids.add(str(placed))
        for report in getattr(result, 'strategy_closes', None) or []:
            for order_id in (report.get('order_ids') or []):
                ids.add(str(order_id))
    except Exception:
        pass
    return ids


def _report_orders_left_working(mmr: MMR, placed_by_this_command=()) -> Optional[list]:
    """For `close-all-positions` after a cancel-all that RAISED: every order
    still working, one line each; the answer is those lines.

    ONE read of the trader's orders (``MMR.trades``: no quote is asked for),
    made after the last close - an order the close of its instrument displaced
    has ended by then and is not named. Left out as well: the orders the close
    replies of this command returned (``placed_by_this_command``, order ids
    as text). When clients share an order number, only this service's own
    order can be left out. Show both if the service cannot identify itself.

    It places nothing and cancels nothing. A read that fails - or a list that
    cannot be printed - is one line that says so and points at `mmr orders`;
    the answer is then None.
    """
    try:
        from trader.trading.order_reference import order_owner
        placed = {str(order_id) for order_id in placed_by_this_command}
        frame = mmr.trades()
        shared = set()
        if not frame.empty:
            numbers = frame['orderId'].astype(str)
            shared = set(numbers[numbers.duplicated(keep=False)])
        own_client = None
        if shared & placed:
            try:
                snapshot = mmr.execution_snapshot(order_ids=[int(n) for n in shared & placed])
                if type(snapshot.get('client_id')) is int:
                    own_client = snapshot['client_id']
            except Exception:
                logging.debug('Client id unavailable for shared order numbers', exc_info=True)
        lines = []
        for _, row in frame.iterrows():
            number = str(row['orderId'])
            if str(row['status']) in MMR._ENDED_ORDER_STATUSES:
                continue
            if number in placed and (number not in shared or
                                     (own_client is not None and row.get('clientId') == own_client)):
                continue
            detail = ''
            if number in shared:
                detail = f", client {row.get('clientId')}, permId {row.get('permId')}"
                if number in placed and own_client is None:
                    detail += ' (may be a close placed by this command)'
            lines.append(f'order {row["orderId"]}: {row["symbol"]} {row["action"]} {row["orderType"]} '
                         f'{row["totalQuantity"]:g} - {row["status"]}, owner {order_owner(row["orderRef"])}{detail}')
        if lines:
            _print_words(f'Orders left working ({len(lines)}) - the cancel-all did not answer, and these were '
                         f'read after the closes:', 'yellow')
            for line in lines:
                _print_words(f'  {line}', 'yellow')
        else:
            _print_words('No order is left working (read after the closes) beside the closes this command '
                         'placed.', 'yellow')
        return lines
    except Exception as ex:
        try:
            _print_words(f'The list of orders left working could not be read ({type(ex).__name__}: {ex}): look at '
                         f'`mmr orders`.', 'red')
        except Exception:
            pass                        # a report that cannot be printed ends nothing either
        return None


def _closed_output_ends_nothing_after_consent(handler):
    """For the handler of `close-all-positions`: whatever it did - returned,
    raised, was ended - ``_finish_despite_closed_output`` is False afterwards.
    The handler sets it once it has its confirmation.

    A closed stream that was met while the flag was set did not end the
    command where it was met. It ends it HERE, once the handler has returned -
    after the last close and the closing report - with what Rich's console
    raises at a broken pipe, SystemExit(1). One-shot, that is the exit status
    the command had anyway. In a REPL session it is what ends the session
    before its next command: the console went quiet and stdout was pointed at
    devnull, so no later write can fail, and a session that went on would
    carry out whatever is typed next - an opening order included - unseen.
    Before this change the session ended at the failed write.

    An exception the handler raised is not replaced: it goes out as it is."""
    import functools

    @functools.wraps(handler)
    def handled(*args, **kwargs):
        global _finish_despite_closed_output, _closed_output_was_met
        _closed_output_was_met = False
        try:
            result = handler(*args, **kwargs)
        finally:
            _finish_despite_closed_output = False
            met, _closed_output_was_met = _closed_output_was_met, False
        if met:
            raise SystemExit(1)
        return result
    return handled


def _status_despite_closed_output(message, success=True) -> None:
    """``print_status`` for `close-all-positions` past its confirmation: a
    status that cannot be written - the stream is closed, the write failed -
    ends nothing. In text mode the console deals with a closed pipe itself;
    this is for the plain ``print`` of --json, which is written out here so
    that the failure is met here and not at the interpreter's exit."""
    try:
        print_status(message, success=success)
        if _json_mode:
            sys.stdout.flush()
    except OSError:                              # BrokenPipeError is one
        console.on_broken_pipe()


@_closed_output_ends_nothing_after_consent
def _handle_close_all(mmr: MMR, args: Optional[argparse.Namespace] = None):
    global _finish_despite_closed_output
    assume_yes = bool(getattr(args, 'yes', False))
    dry_run = bool(getattr(args, 'dry_run', False))
    # Under --json the lines below go to standard error (the dispatcher routes
    # the console there) and standard output used to stay EMPTY: a script that
    # ran the liquidation learned its exit status and nothing else (BUG-358).
    # It now gets ONE document, printed where the command ends - what the
    # cancel-all answered, every position with its outcome, the positions not
    # confirmed closed. A report: it is built from what the loop has already
    # done and decides nothing.
    df = mmr.portfolio()
    if df.empty:
        console.print('[dim]No positions to close.[/dim]')
        _close_all_document([], None, [], 'No positions to close.')
        return

    # Filter to non-zero positions
    df = df[df['position'] != 0].reset_index(drop=True)
    if df.empty:
        console.print('[dim]All positions are already flat.[/dim]')
        _close_all_document([], None, [], 'All positions are already flat.')
        return

    import shlex
    from trader.trading.close_order import finite_size

    def by_name(symbol) -> str:
        # `close` asks the positions read when the row states no size
        # (decision 11); this command does not, and names the one that does.
        return f'close it with `mmr close {shlex.quote(str(symbol))}`'

    console.print(f'[bold]Positions to close ({len(df)}):[/bold]')
    for _, row in df.iterrows():
        pos = row['position']
        if finite_size(pos) is None:
            # Not "SHORT nan shares": a size that is no number has no side, and
            # no order is sent for it below (BUG-24).
            _print_words(f'  {row["symbol"]}: size unreadable ({pos}) - this command will not close it; '
                         f'{by_name(row["symbol"])}', 'yellow')
            continue
        direction = 'LONG' if pos > 0 else 'SHORT'
        console.print(f'  {escape(str(row["symbol"]))}: {_size_in_full(pos)} shares ({direction})')

    if dry_run:
        console.print('[dim]--dry-run: nothing placed[/dim]')
        _close_all_document([_close_all_record(row, 'dry_run') for _, row in df.iterrows()], None, [],
                            '--dry-run: nothing placed', dry_run=True)
        return
    ok = _confirm(f'\nClose all {len(df)} positions at market? (will cancel all open orders first) [y/N] ',
                  assume_yes)
    if ok is None:
        print_status('close-all-positions: confirmation required — pass --yes for non-interactive use',
                     success=False)
        return
    if not ok:
        console.print('[dim]Cancelled[/dim]')
        return

    # From here to the last close a closed output stream ends nothing (the
    # owner's decision 5a): the working orders are about to be cancelled, and
    # a command that died at its next write would leave positions open without
    # their stops. See _ExitAwareConsole.on_broken_pipe.
    _finish_despite_closed_output = True

    # Cancel all open orders first (stops, trailing stops, etc.)
    #
    # Asked for ONCE. A cancel-all that RAISES - the RPC timed out, the
    # connection was lost, the reply could not be decoded - used to end the
    # command here, with every position open. Whether the working orders were
    # cancelled is then unknown, which is one more reason to send the closes
    # (the owner's decision 5b of 2026-12-13): the step that raised is said,
    # the closes go out as after a cancel-all that answered, and the orders
    # still working when they are done are named below. A cancel-all that
    # ANSWERS, with a success or with a failure, is the flow it always was.
    cancel_raised = ''
    cancel_report = None        # what an ANSWERED cancel-all said, for the --json document (BUG-358)
    try:
        result = mmr.cancel_all()
    except Exception as ex:
        cancel_raised = type(ex).__name__
        _set_exit_code(1)
        # For the --json document: not a success and not a failure - whether
        # the working orders were cancelled is unknown. It is built BEFORE the
        # closes, in text mode as well, so nothing in it may end the command:
        # a report that cannot be built (an error whose class name cannot be
        # formatted) ends nothing either - the closes go out as they did.
        try:
            cancel_report = {'success': None, 'error': _words_of(f'{type(ex).__name__}: {_words_of(ex)}')}
        except Exception:
            cancel_report = {'success': None, 'error': None}
        try:
            _print_words(f'cancel-all did not answer ({type(ex).__name__}: {ex}): whether the working orders '
                         f'were cancelled is unknown. Going on to close the positions.', 'red')
        except Exception:
            pass                        # a report that cannot be printed ends nothing either
    else:
        if result.is_success():
            console.print('[green]All open orders cancelled[/green]')
            cancel_report = {'success': True, 'error': None}
        else:
            # The server's words, printed as text. Read as markup, a refusal with a
            # "[/...]" in it raised here, before any close had been sent.
            _print_words(f'Warning: cancel-all failed: {result.error}', 'yellow')
            cancel_report = {'success': False, 'error': _words_of(result.error)}

    # Close each position — skip_risk_gate because this is a liquidation command.
    # Pass _pos_size to avoid re-fetching portfolio for each position.
    #
    # Every position gets its attempt, whatever happens to the others: the
    # working orders - the stops - were cancelled above, so a position that is
    # skipped now is open AND unprotected. The loop used to end at the first
    # close that raised (BUG-76).
    not_confirmed = []
    placed_by_this_command: set = set()     # read only when the cancel-all raised
    records: list = []          # one per position, for the --json document (BUG-358)
    for _, row in df.iterrows():
        symbol = row['symbol']
        try:
            if finite_size(row['position']) is None:
                not_confirmed.append(str(symbol))
                _print_words(f'Close {symbol}: failed — the position size could not be read '
                             f'({row["position"]}); no order was built for it - {by_name(symbol)}', 'red')
                records.append(_close_all_record(row, 'refused', confirmed=False, not_submitted=True, error=(
                    f'the position size could not be read ({row["position"]}); no order was built for it - '
                    f'{by_name(symbol)}')))
                continue
            con_id = int(row['conId']) if row.get('conId') else None
            pos_size = float(row['position'])
            result = mmr.close_position(
                symbol, con_id=con_id, skip_risk_gate=True, _pos_size=pos_size
            )
            if cancel_raised:
                placed_by_this_command |= _close_reply_order_ids(result)
            if result.is_success():
                # A holding a strategy attributes to itself was handed to that
                # strategy's executor, which answers with a STATUS - and only
                # SUBMITTED and CLOSED mean the holding is being closed. This
                # line read "Close X: submitted" for every success, also for
                # an executor that answered PENDING or DEFERRED: no closing
                # order sent, after the cancel-all above cancelled that
                # holding's stop (BUG-236). Each report gets the line `mmr
                # close` prints for it; a close that was not sent is counted
                # among those not confirmed, and the command ends non-zero.
                by_strategy = _strategy_reports(result)
                not_sent = [report for report in by_strategy if report.get('status') not in ('SUBMITTED', 'CLOSED')]
                if not_sent:
                    not_confirmed.append(str(symbol))
                    _set_exit_code(1)
                # "submitted" is the word for a direct order: there is none
                # when the executor(s) took the whole position.
                if not by_strategy or getattr(result, 'obj', None) is not None:
                    console.print(f'[green]Close {escape(str(symbol))}: submitted[/green]')
                for report in by_strategy:
                    _print_words(f'Close {symbol}: {_strategy_close_line(report)}',
                                 'yellow' if report in not_sent else 'green')
                # A close only reduces: when the server found less held than
                # this row said, it placed that much and did not send the
                # rest. The SDK says so; so does this line.
                only_part = getattr(result, 'close_only_reduces', None)
                if isinstance(only_part, str) and only_part:
                    _print_words(f'  note: {only_part}', 'yellow')
                # ... and when it went out smaller behind other working
                # orders (BUG-206), the server's line that names them.
                for line in _cut_report(result)[0]:
                    _print_words(f'  cut: {line}', 'yellow')
                records.append(_close_all_placed(row, result, by_strategy, confirmed=not not_sent))
            else:
                not_confirmed.append(str(symbol))
                # As text: read as markup, a refusal with a "[/...]" in it raised
                # out of this loop - the positions after it were never attempted,
                # with every working order already cancelled.
                _print_words(f'Close {symbol}: failed — {_close_failure_words(result)}', 'red')
                # What a strategy's executor had already sent for the position.
                for report in _strategy_reports(result):
                    _print_words(f'Close {symbol}: {_strategy_close_line(report)}',
                                 'green' if report.get('status') in ('SUBMITTED', 'CLOSED') else 'yellow')
                records.append(_close_all_failed(row, result))
        except Exception as ex:
            # A close that RAISED - a reply that is no answer, an executor that
            # could not be asked - is not a reason to leave the positions after
            # it open. It is not sent again either: the order may be working.
            if str(symbol) not in not_confirmed:
                not_confirmed.append(str(symbol))
            _set_exit_code(1)
            try:
                _print_words(f'Close {symbol}: UNKNOWN - {type(ex).__name__}: {ex} '
                             f'(the order may have been placed; check `mmr orders`)', 'red')
            except Exception:
                pass                    # a report that cannot be printed ends nothing either
            records.append(_close_all_record(row, 'unknown', confirmed=False,
                                             error=_words_of(f'{type(ex).__name__}: {_words_of(ex)}')))
    closes_said = (f'close-all-positions: {len(not_confirmed)} of {len(df)} position(s) NOT confirmed closed: '
                   f'{", ".join(not_confirmed)}. Check `mmr orders` and `mmr portfolio` before closing again.'
                   ) if not_confirmed else ''
    if not cancel_raised:
        if _json_mode:
            # ONE document: `print_status` would print a second one (BUG-358).
            # Like the two statuses of this section (D78, decision 5a), it is
            # flushed where it is printed and a stream found closed is met
            # here, after the last close: left in the buffer, the write fails
            # at the interpreter's exit (status 120 and a traceback).
            try:
                _close_all_document(records, cancel_report, not_confirmed,
                                    closes_said or f'close-all-positions: the close of each of {len(df)} '
                                                   f'position(s) was sent')
                sys.stdout.flush()
            except OSError:                      # BrokenPipeError is one
                console.on_broken_pipe()
        elif not_confirmed:
            _status_despite_closed_output(closes_said, success=False)
        return
    # The cancel-all raised: ONE read of the trader's orders, after the last
    # close, names what is still working. Nothing is cancelled or sent again,
    # and the exit status is 1 whatever the closes answered.
    listed = _report_orders_left_working(mmr, placed_by_this_command)
    if listed is None:
        how_many = 'the list of orders left working could not be read - look at `mmr orders`'
    else:
        # With --json the lines above went to stderr: the document names the orders itself.
        how_many = f'{len(listed)} order(s) left working' + (
            '' if not listed else f': {"; ".join(listed)}' if _json_mode else ' (listed above)')
    said = ((closes_said or f'close-all-positions: the close of each of the {len(df)} position(s) was '
                            f'answered as submitted.')
            + f' The cancel-all step raised ({cancel_raised}) and was not asked for again: whether it '
              f'cancelled the working orders is unknown; {how_many}.')
    if _json_mode:
        # The ONE document of BUG-358 on this path as well: `success` false
        # whatever the closes answered (the exit status is 1), this message,
        # and every position with its outcome. `cancel_all.success` is null:
        # the call raised, so it neither succeeded nor was refused. Flushed
        # and guarded like the document of the answered path (D78).
        #
        # Never less than this path printed before: records that cannot be
        # written as JSON (a strategy's report with a key that is no text, one
        # that holds itself) would leave `_close_all_document` its own sentence
        # in the place of this message, which names the orders left working.
        # Asked first; such records get the status below, as they always did.
        try:
            _json_dumps({'cancel_all': cancel_report, 'positions': records})
        except Exception:
            pass
        else:
            try:
                _close_all_document(records, cancel_report, not_confirmed, said, success=False)
                sys.stdout.flush()
            except OSError:                      # BrokenPipeError is one
                console.on_broken_pipe()
            return
    _status_despite_closed_output(said, success=False)


def _words_of(value) -> Optional[str]:
    """``value`` as text for a report, or None when it has none. Never raises."""
    try:
        return str(value)
    except Exception:
        return None


def _close_all_record(row, outcome: str, **more) -> dict:
    """One position of the `--json close-all-positions` document: its symbol,
    conId, size and side as the portfolio row states them, and ``outcome``
    (BUG-358). A size that is no finite number has neither a size nor a side.
    A REPORT: it never raises - a field that cannot be read is null."""
    record: dict = {'symbol': None, 'conId': None, 'size': None, 'side': None, 'outcome': outcome}
    try:
        from trader.trading.close_order import finite_size
        record['symbol'] = str(row['symbol'])
        record['conId'] = int(row['conId']) if row.get('conId') else None
        size = finite_size(row['position'])
        if size is not None:
            record['size'], record['side'] = abs(size), 'LONG' if size > 0 else 'SHORT'
    except Exception:
        pass
    record.update(more)
    return record


def _close_all_placed(row, result, by_strategy: list, confirmed: bool) -> dict:
    """The record of a close that was answered with a success: ``submitted``
    with the order id for a direct order, ``strategy`` when the position was
    handed whole to its strategy's executor(s) - whose reports, each with its
    status, are in ``strategy_closes`` either way. The note of a close that
    was only partly placed, the line of one sent smaller behind other orders
    and the size sent are added when the reply has them. Never raises."""
    try:
        direct = not by_strategy or getattr(result, 'obj', None) is not None
        more: dict = {'confirmed': bool(confirmed)}
        if direct:
            more['order_id'] = getattr(getattr(getattr(result, 'obj', None), 'order', None), 'orderId', None)
        if by_strategy:
            more['strategy_closes'] = list(by_strategy)
        only_part = getattr(result, 'close_only_reduces', None)
        if isinstance(only_part, str) and only_part:
            more['notes'] = [only_part]
        cut_lines = _cut_report(result)[0]
        if cut_lines:
            more['cut'] = cut_lines
        sent = _close_size_sent(result)
        if sent is not None:
            more['quantity_sent'] = sent
        return _close_all_record(row, 'submitted' if direct else 'strategy', **more)
    except Exception:
        return _close_all_record(row, 'submitted', confirmed=bool(confirmed))


def _close_all_failed(row, result) -> dict:
    """The record of a close that was answered with a failure: ``refused``
    when the reply states that nothing was sent, ``unknown`` when it says the
    order may be working (the SDK's and the trader's ``UNKNOWN:``), ``failed``
    for any other - each with the words the command printed, and with the
    reports of the executors that had taken their part of the position before
    it (``strategy_closes``). Never raises."""
    try:
        nothing_sent = getattr(result, 'not_submitted', False) is True
        words = _words_of(_close_failure_words(result))
        outcome = ('refused' if nothing_sent
                   else 'unknown' if isinstance(words, str) and words.startswith('UNKNOWN') else 'failed')
        by_strategy = _strategy_reports(result)
        return _close_all_record(row, outcome, confirmed=False, not_submitted=nothing_sent, error=words,
                                 **({'strategy_closes': by_strategy} if by_strategy else {}))
    except Exception:
        return _close_all_record(row, 'failed', confirmed=False)


def _close_all_document(positions: list, cancel_all, not_confirmed: list, message: str, **more) -> None:
    """Under --json, print the ONE document of `close-all-positions` on
    standard output (BUG-358); in text mode, nothing. ``success`` is false -
    and the exit status 1, as in text mode - exactly when a position is not
    confirmed closed. A document that cannot be written is not allowed to
    end the command with an exception: the closes have been sent by then."""
    if not _json_mode:
        return
    document = {'success': not not_confirmed, 'cancel_all': cancel_all, 'positions': positions,
                'not_confirmed': [str(symbol) for symbol in not_confirmed], 'message': message, **more}
    try:
        print(_json_dumps(document))
    except Exception as ex:
        _set_exit_code(1)
        print(_json_dumps({'success': False, 'message': f'close-all-positions: the report could not be written '
                                                        f'({type(ex).__name__}); see standard error for each close'}))


def _whole_con_ids(values) -> set:
    """The conIds among ``values``: positive whole numbers; whatever is not one
    (None, '', 0, nan) names no instrument and is left out. Never raises."""
    found = set()
    for value in values:
        try:
            number = int(value)
        except (TypeError, ValueError, OverflowError):
            continue
        if number > 0:
            found.add(number)
    return found


def _protect_value_error(order_type: str, value) -> Optional[str]:
    """What is wrong with a protective order's VALUE itself - the stop or
    take-profit price, or the trailing percent - whatever the market is; None
    when it is usable. The words are the rule's (proposal.
    protective_trigger_error). This is not a judgement `--force` overrules: an
    order with such a value protects nothing. Nothing here raises."""
    import math
    kind = str(order_type or '').upper()
    try:
        number = float(value)
    except (TypeError, ValueError, OverflowError):
        number = float('nan')
    if not math.isfinite(number) or number <= 0:
        return f'{kind} value must be a finite positive number, got {value!r}'
    if kind == 'TRAIL' and number >= 100:
        return f'trailing percent {number:g} must be below 100 — a trail that wide can never trigger'
    return None


def _protect_placed_nothing(mmr: MMR, args: argparse.Namespace, order_type: str, value: float,
                            pos_size: Optional[float], row_con_id: Optional[int], mark: Optional[float],
                            portfolio) -> str:
    """What `protect` says when the portfolio summary gave it no size to place
    (no row for the symbol, or a row of size zero) and no --quantity was typed.

    It used to say "no open position found" whatever was held (BUG-288): a
    position IB has reported and not yet valued is in the positions read and
    not in the summary, and the operator was told there was none - while
    `protect X --stop P --quantity N --force` would have placed the stop.

    So, on this path only, the positions are asked ONCE - the raw read:
    ``MMR.positions()`` rewrites the row numbers `close N` uses - and the
    reply says what that read LISTS. Not "what the broker holds": before a
    connection's first positions read the list is MMR's memory. Nothing is
    sized from it and nothing is placed; the reply names the command that
    places the stop - when the two reads show ONE listing under the ticker,
    because `protect` finds a position by its ticker and beside a second
    listing the command could act on the other one. A read that lists
    nothing leaves the old sentence; one that cannot be made is said to be
    that. ``pos_size`` / ``row_con_id`` / ``mark`` are what the handler took
    from the summary's row (None: no row, or the row did not say).

    Words only (BUG-366): `protect` matches the ticker as typed, so `protect
    amd` beside a held AMD found nothing and said there was no position. When
    neither read has a position called what was typed and a held one differs
    only in the case of its letters, the reply names it. Nothing is matched
    whatever its case: whether `protect` should do that is decision 209.
    """
    import math
    symbol = str(args.symbol)
    row = (f'the portfolio has no row for {symbol} yet' if pos_size is None
           else f"the portfolio's row for {symbol}{f' (conId {row_con_id})' if row_con_id else ''} "
                f'shows a size of {figure_in_full(pos_size)}')

    def is_held(size) -> bool:
        return isinstance(size, float) and math.isfinite(size) and size != 0

    listed: Dict[Any, list] = {}        # the positions read, under the ticker as typed: conId -> [currency, size]
    in_summary = set()                  # the conIds of the summary's rows under the ticker as typed
    names = set()                       # every OTHER name either read shows held
    unread = ''                         # why the positions read gave no answer
    try:
        if not portfolio.empty and {'symbol', 'position'} <= set(portfolio.columns):
            con_ids = portfolio['conId'] if 'conId' in portfolio.columns else [None] * len(portfolio)
            for name, size, con_id in zip(portfolio['symbol'], portfolio['position'], con_ids):
                if str(name) == symbol:
                    in_summary.add(con_id)
                    continue
                try:
                    if is_held(float(size)):
                        names.add(str(name))
                except (TypeError, ValueError):
                    pass                # a row without a size is not a held name
    except Exception:
        pass                            # the handler has read the summary; this is for the words only
    try:
        from ib_async import Position
        from trader.common.ib_compat import num
        for position in mmr._rpc.rpc(return_type=list[Position]).get_positions():
            if isinstance(position, (list, tuple)) and not hasattr(position, 'account'):
                contract, size = position[1], position[2]
            else:
                contract, size = position.contract, position.position
            con, size = mmr._extract_contract(contract), num(size)
            if str(con['symbol']) == symbol:
                entry = listed.setdefault(con['conId'], [str(con.get('currency') or ''), 0.0])
                entry[1] += size
            elif is_held(size):
                names.add(str(con['symbol']))
    except Exception as ex:
        listed = {}
        unread = f'the positions read could not be made ({type(ex).__name__}: {ex})'
    not_a_size = [(con_id, size) for con_id, (_currency, size) in listed.items() if not math.isfinite(size)]
    if not unread and not_a_size:
        unread = (f'the positions read lists conId {not_a_size[0][0]} with a size that is not a number '
                  f'({figure_in_full(not_a_size[0][1])})')
    held = {} if unread else {con_id: entry for con_id, entry in listed.items() if is_held(entry[1])}

    if len(held) > 1:
        listings = ', '.join(f'conId {con_id} ({currency or "?"}, {figure_in_full(size)})'
                             for con_id, (currency, size) in held.items())
        return (f'{symbol}: the positions read lists more than one position under {symbol}: {listings}; '
                f'{row}. Nothing was placed.')
    if held:
        (con_id, (_currency, size)), = held.items()
        found = (f'{symbol}: the positions read lists {figure_in_full(abs(size))} {symbol} '
                 f'{"long" if size > 0 else "short"} (conId {con_id}), and {row}. Nothing was placed')
        others = sorted(_whole_con_ids(list(listed) + list(in_summary)) - _whole_con_ids([con_id]))
        if others:
            return (f'{found}: {symbol} is also the ticker of {", ".join(f"conId {other}" for other in others)}, '
                    f'and protect finds a position by its ticker.')
        words = [symbol, {'STP': '--stop', 'TRAIL': '--trail', 'LMT': '--take-profit'}[order_type],
                 figure_in_full(value)]
        if size < 0:
            words += ['--action', 'BUY']            # a short is protected by a BUY
        words += ['--quantity', figure_in_full(abs(size))]
        if str(args.tif) != 'GTC':
            words += ['--tif', str(args.tif)]
        for flag, typed in (('--exchange', args.exchange), ('--currency', args.currency)):
            if typed:
                words += [flag, str(typed)]
        # A stop or a take-profit is judged against the portfolio row's price,
        # and without one it is not placed unless --force says so.
        no_price = order_type != 'TRAIL' and not (isinstance(mark, float) and math.isfinite(mark) and mark > 0)
        forced = bool(getattr(args, 'force', False)) or no_price
        tail = ' '.join(shlex.quote(word) for word in words + (['--force'] if forced else []))
        why = (f' (--force: there is no portfolio price to judge the trigger against, so which side of '
               f'the market {figure_in_full(value)} is on is not checked - on the wrong side it executes '
               f'at once)' if no_price else '')
        return f'{found}: protect takes its size from the portfolio row. To place it: `mmr protect {tail}`{why}'

    # No position is called what was typed. One that differs only in the case
    # of its letters is named (BUG-366): `protect` matches the ticker as typed.
    in_another_case = sorted(name for name in names if name.upper() == symbol.upper())
    if pos_size is None and not listed and in_another_case:
        return (f'{symbol}: no position is called {symbol}; {" / ".join(in_another_case)} is held. '
                f'Nothing was placed.')
    if unread:
        return (f'{symbol}: no open position found in the portfolio summary, and whether the positions read '
                f'lists one could not be checked - {unread}. Nothing was placed.')
    return f'{symbol}: no open position found — protect only applies to existing positions'


# The currencies whose home market is quoted in hundredths (IB's priceMagnifier:
# London, Johannesburg, Tel Aviv). Only for them is the listing asked: nothing is
# added to the way of a protective order on any other share.
_QUOTED_IN_HUNDREDTHS = frozenset({'GBP', 'ZAR', 'ILS'})


def _quote_units_per_currency(mmr: MMR, con_id: Optional[int], currency: str) -> float:
    """100 where the portfolio's price is in pounds and the order's in pence.

    `protect VOD --stop 115` was refused as above the market (1.2644 GBP) and
    `--stop 1.15`, a stop at 1.15 pence that cannot trigger, was placed as
    protection (paper, 2026-12-23).
    """
    if con_id is None or str(currency or '').upper() not in _QUOTED_IN_HUNDREDTHS:
        return 1.0
    from trader.sdk import price_magnifier
    try:
        mmr._resolve_contract(con_id)
        return price_magnifier(getattr(mmr, 'last_resolved', None))
    except Exception as ex:
        logging.warning('protect: the price unit of conId %s could not be read (%s: %s); the trigger is judged '
                        'against the price the portfolio states', con_id, type(ex).__name__, ex)
        return 1.0


def _far_from_the_market(value: float, mark: Optional[float], order_type: str) -> Optional[str]:
    """A stop at half the price or less, or at twice it: a slip of the unit or the point."""
    if order_type != 'STP' or mark is None or not (math.isfinite(mark) and mark > 0) or 0.5 < value / mark < 2:
        return None
    return (f'this stop is {abs(1 - value / mark):.0%} away from the market ({mark:g}): '
            f'it protects nothing until the price has gone that far')


def _handle_protect(mmr: MMR, args: argparse.Namespace):
    symbol = args.symbol
    # Exactly one protection type.
    chosen = [(args.stop, 'STP'), (args.trail, 'TRAIL'), (args.take_profit, 'LMT')]
    active = [(v, ot) for v, ot in chosen if v is not None]
    if len(active) != 1:
        msg = 'specify exactly one of --stop, --trail, or --take-profit'
        if _json_mode:
            print(_json_dumps({'success': False, 'message': msg}))
        else:
            console.print(f'[red]{escape(str(msg))}[/red]')
        return
    value, order_type = active[0]

    # Resolve quantity + conId + currency from the live position.
    pos_size = None
    con_id = None
    mark = None
    currency = args.currency
    df = mmr.portfolio()
    if not df.empty and 'symbol' in df.columns:
        match = df[df['symbol'] == symbol]
        if not match.empty:
            pos_size = float(match.iloc[0]['position'])
            if 'conId' in df.columns and match.iloc[0].get('conId'):
                con_id = int(match.iloc[0]['conId'])
            if not currency and 'currency' in df.columns:
                currency = str(match.iloc[0].get('currency') or '')
            if 'mktPrice' in df.columns:
                try:
                    mark = float(match.iloc[0].get('mktPrice'))
                except (TypeError, ValueError):
                    mark = None
                if mark is not None and str(match.iloc[0].get('secType') or 'STK') == 'STK' and not getattr(args, 'force', False):
                    mark *= _quote_units_per_currency(mmr, con_id, currency)

    qty = abs(args.quantity) if args.quantity else (abs(pos_size) if pos_size else None)
    if not qty:
        # Nothing is placed from here on. What is SAID is what the positions
        # read lists (BUG-288), and the command did not succeed: status 1 in
        # both output modes, as for `close`.
        msg = _protect_placed_nothing(mmr, args, order_type, value, pos_size, con_id, mark, df)
        if _json_mode:
            print(_json_dumps({'success': False, 'message': msg}))
        else:
            console.print(f'[yellow]{escape(str(msg))}[/yellow]')
        _set_exit_code(1)
        return
    if pos_size and args.quantity and abs(args.quantity) > abs(pos_size):
        msg = f'{symbol}: requested {_size_in_full(args.quantity)} exceeds position size {_size_in_full(pos_size)}'
        if _json_mode:
            print(_json_dumps({'success': False, 'message': msg}))
        else:
            console.print(f'[yellow]{escape(str(msg))}[/yellow]')
        return

    # A value that is not a usable one - zero, negative, not a number, a trail
    # of 100% or more - is refused whatever the market is, and --force does
    # not change that: --force is for a trigger on the wrong side of the
    # market (below), a judgement an operator can overrule. It used to skip
    # this too, and the refusal even offered it ("--force places this order as
    # given"). Seen on paper 2026-12-21: `protect SOFI --trail 0 --force`
    # reached the server, which cancelled the position's bracket legs to make
    # room, sent a trailing stop with no trail, had it rejected by IB (321)
    # and could put back only one of the two legs.
    invalid = _protect_value_error(order_type, value)
    if invalid:
        msg = (f'{symbol}: refused — {invalid}. Nothing was placed or cancelled. '
               f'To exit now use `mmr close {symbol}`.')
        if _json_mode:
            print(_json_dumps({'success': False, 'message': msg}))
        else:
            console.print(f'[red]{escape(str(msg))}[/red]')
        _set_exit_code(1)
        return

    # A stop (or take-profit) on the wrong side of the market is not protection:
    # it is marketable the instant it is live and exits the position at the
    # next print. `protect IOVA --stop 50` on a 7.72 stock was accepted before
    # this check (paper, 2026-11-14). Judged against IB's own mark for the
    # position; --force places it anyway.
    if not getattr(args, 'force', False):
        from trader.trading.proposal import protective_trigger_error
        reason = protective_trigger_error(args.action, order_type, value, mark)
        if reason:
            msg = (f'{symbol}: refused — {reason}. Nothing was placed or cancelled. '
                   f'To exit now use `mmr close {symbol}`; --force places this order as given.')
            if _json_mode:
                print(_json_dumps({'success': False, 'message': msg}))
            else:
                console.print(f'[red]{escape(str(msg))}[/red]')
            _set_exit_code(1)
            return

    aux_price = value if order_type == 'STP' else 0.0
    limit_price = value if order_type == 'LMT' else 0.0
    trailing_percent = value if order_type == 'TRAIL' else 0.0

    result = mmr.place_protective_order(
        symbol=symbol, action=args.action, quantity=qty, order_type=order_type,
        aux_price=aux_price, limit_price=limit_price, trailing_percent=trailing_percent,
        tif=args.tif, exchange=args.exchange, currency=currency, con_id=con_id)

    ok = result.is_success() if hasattr(result, 'is_success') else bool(result)
    desc = {'STP': f'stop @ {figure_in_full(value)}', 'TRAIL': f'{figure_in_full(value)}% trailing stop',
            'LMT': f'take-profit @ {figure_in_full(value)}'}[order_type]
    trade = getattr(result, 'obj', None) if ok else None
    order_id = getattr(getattr(trade, 'order', None), 'orderId', None)
    broker_status, ib_messages = _order_status(trade)
    replaced = list(getattr(result, 'warnings', None) or []) if ok else []
    # A protective order that went out SMALLER than asked, because other
    # working orders already hold part of the position (BUG-206): the size
    # PLACED is what is printed as placed, the size asked is named beside it,
    # and the line that names the other orders gets a label of its own.
    cut_lines, _cut_asked, cut_sent = _cut_report(result) if ok else ([], None, None)
    placed_for = _size_in_full(qty) if cut_sent is None else f'{_size_in_full(cut_sent)} (of {_size_in_full(qty)} asked)'
    # A stop IB accepted outside trading hours and is holding for the open is
    # shown with the broker's status; that it is not working yet is said in
    # words (BUG-441), and so is one that is far from the market.
    held_notes = held_order_notes(trade, broker_status, []) if ok else []
    far = _far_from_the_market(value, mark, order_type) if ok else None
    if far:
        held_notes = [*held_notes, far]
    if _json_mode:
        document = {'success': ok,
                    'order_id': order_id,
                    'broker_status': broker_status,
                    'ib_messages': ib_messages,
                    'replaced': replaced,
                    'message': (f'{args.action} {order_type} ({desc}) for {placed_for} {symbol}'
                                if ok else getattr(result, 'error', 'failed'))}
        if cut_lines:
            document['cut'] = cut_lines
        if cut_sent is not None:
            document['quantity'] = qty
            document['quantity_sent'] = cut_sent
        if held_notes:
            document['notes'] = held_notes
        print(_json_dumps(document))
    elif ok:
        console.print(f'[green]Protective {escape(str(args.action))} {escape(str(order_type))} placed: {escape(str(desc))} '
                      f'for {escape(placed_for)} {escape(str(symbol))} ({escape(str(args.tif))}) — order {escape(str(order_id))}, {escape(str(broker_status))}[/green]')
        for line in replaced:
            console.print(f'[yellow]  ! {escape(str(line))}[/yellow]')
        for line in cut_lines:
            _print_words(f'  cut: {line}', 'yellow')
        for line in held_notes:
            _print_words(f'  note: {line}', 'yellow')
    else:
        console.print(f'[red]Failed to place protective order: {escape(str(getattr(result, "error", "unknown")))}[/red]')
    if not ok:
        _set_exit_code(1)


def _handle_resize_positions(mmr: MMR, args: argparse.Namespace):
    max_bound = args.max_bound
    min_bound = args.min_bound
    dry_run = args.dry_run

    if max_bound is None and min_bound is None:
        print_status('Specify --max-bound and/or --min-bound', success=False)
        return

    # A negative bound, or one that is not a number, is refused HERE, before
    # the portfolio is read: `--max-bound -1` used to plan the sale of every
    # unprotected position (BUG-277). A bound of 0 keeps its meaning.
    refusal = resize_bound_refusal(max_bound, min_bound)
    if refusal:
        print_status(f'resize-positions: {refusal}', success=False)
        return

    if max_bound is not None and min_bound is not None and min_bound > max_bound:
        print_status('--min-bound cannot be greater than --max-bound', success=False)
        return

    plan = mmr.compute_resize_plan(max_bound=max_bound, min_bound=min_bound)

    if _json_mode:
        # One JSON document on stdout, like every other command. This used to
        # draw the plan as a Rich table (which --json sends to stderr) and
        # print nothing at all on stdout - and without --dry-run it went on to
        # input(), which blocks a non-interactive caller on a prompt.
        _resize_json(mmr, plan, dry_run, bool(getattr(args, 'yes', False)))
        return

    if not plan['adjustments']:
        console.print('[dim]Portfolio already within bounds. No adjustments needed.[/dim]')
        return

    # Display plan
    current = plan['current_total']
    target = plan['target_total']
    factor = plan['scale_factor']
    # The totals and the bound are in the account's BASE currency; a row's
    # values are in its instrument's own. Both were printed with a `$`
    # (AUDIT_ROADMAP K2): on a CAD account the header read "$21,275" over
    # rows in USD and AUD that do not sum to it.
    base = plan.get('base_currency')
    console.print(
        f'\n[bold]Resize Plan:[/bold] {escape(_money(current, base, "base currency"))} → '
        f'{escape(_money(target, base, "base currency"))} (scale: {factor:.2f}x)\n'
    )

    from rich.table import Table
    table = Table(show_header=True, header_style='bold')
    table.add_column('Symbol')
    table.add_column('Curr Qty', justify='right')
    table.add_column('Target Qty', justify='right')
    table.add_column('Delta', justify='right')
    table.add_column('Action')
    table.add_column('Curr Value', justify='right')
    table.add_column('Target Value', justify='right')
    # A row of the plan that the positions read does not report for its
    # account is marked (BUG-295). The column is there only when there is
    # such a row.
    mark_unconfirmed = any(adj.get('broker_confirmed') is False for adj in plan['adjustments'])
    if mark_unconfirmed:
        table.add_column('Positions read')


    deferred = 0
    for adj in plan['adjustments']:
        # delta_qty is a FLOAT (share deltas from compute_resize_deltas) — the
        # old {:+d} raised "Unknown format code 'd'" and crashed the plan
        # rendering, including --dry-run, before showing anything. Found live
        # 2026-07-27 by actually running the dry-run in the surface battery.
        delta_str = _signed_in_full(adj["delta_qty"])
        # A size no whole number can be read from (nan, inf) ended the command
        # HERE, before anything was asked or executed, because int() raised.
        # The table no longer needs int(); the plan is still not shown, and
        # not offered for execution, for such a size.
        int(adj['current_qty'])
        int(adj['target_qty'])
        confirmation = (() if not mark_unconfirmed
                        else ('[yellow]not confirmed[/yellow]',) if adj.get('broker_confirmed') is False else ('',))
        if adj.get('will_defer'):
            # The server will leave this position exactly as it is (a working
            # order on the side the trim would trade; a grow). The row used
            # to be drawn as an ordinary trim or buy, and the operator learnt
            # otherwise from a failure line after answering yes (BUG-275).
            # The row is still handed to the server, which decides.
            deferred += 1
            table.add_row(
                _cell(adj['symbol']),
                figure_in_full(adj['current_qty']),
                '-',
                '-',
                f'[yellow]will be DEFERRED - {escape(str(adj.get("defer_reason") or "nothing will change"))}[/yellow]',
                _cell(_money(adj['current_value'], adj.get('currency'))),
                '-',
                *confirmation,
            )
            continue
        action_style = 'green' if adj['action'] == 'BUY' else 'red'
        table.add_row(
            _cell(adj['symbol']),
            figure_in_full(adj['current_qty']),
            figure_in_full(adj['target_qty']),
            delta_str,
            f'[{action_style}]{escape(str(adj["action"]))}[/{action_style}]',
            _cell(_money(adj['current_value'], adj.get('currency'))),
            _cell(_money(adj['target_value'], adj.get('currency'))),
            *confirmation,
        )
    console.print(table)
    if deferred:
        console.print(f'[yellow]{deferred} of {len(plan["adjustments"])} position(s) will be left as they are: '
                      f'the total will not reach {escape(_money(target, base, "base currency"))}.[/yellow]')

    def _order_price(o, currency):
        if o['orderType'] == 'TRAIL' and o['trailingPercent']:
            return f'{o["trailingPercent"]}%'
        if o['orderType'] in ('STP', 'STP LMT'):
            return f'@ {_price_unit(currency)}{o["auxPrice"]:,.2f}'
        if o['orderType'] == 'LMT':
            return f'@ {_price_unit(currency)}{o["lmtPrice"]:,.2f}'
        return ''

    # The working orders that keep a position from being resized, for every
    # row the plan marks (MMR.compute_resize_plan marks every row it makes).
    # This used to be headed "Associated orders to adjust" and showed each
    # stop going from its size to the target ("STP SELL 100 -> STP SELL 50").
    # Nothing adjusts a working order: the server defers a position that has
    # one on the trim's side, with nothing changed (IB error 10327; see
    # Trader.resize_position). They are listed as what they are (BUG-275).
    if any(adj.get('blocking_orders') for adj in plan['adjustments']):
        console.print('\n[bold]Working orders that keep a position from being resized[/bold] '
                      '(no order is adjusted: cancel / protect / close first):')
        for adj in plan['adjustments']:
            for o in adj.get('blocking_orders') or []:
                int(o['quantity'])          # as above: what int() refused is still refused
                console.print(
                    f'  {escape(str(adj["symbol"]))}: order #{escape(str(o["orderId"]))} '
                    f'{escape(str(o["orderType"]))} {escape(str(o["action"]))} {figure_in_full(o["quantity"])} '
                    f'{escape(str(_order_price(o, adj.get("currency"))))}'
                )

    # A plan row that carries NO mark - a plan that was not made by
    # MMR.compute_resize_plan - is drawn as it always was, the "old -> new"
    # line included. The command itself never gets such a row. The line is
    # kept, unchanged, because landed tests of the figures it prints hold it
    # (tests/test_cli_figures_in_full.py, BUG-357); taking it out is handed
    # back with those tests.
    unmarked = [adj for adj in plan['adjustments'] if 'will_defer' not in adj]
    has_orders = any(adj.get('associated_orders') for adj in unmarked)
    if has_orders:
        console.print('\n[bold]Associated orders to adjust:[/bold]')
        for adj in unmarked:
            for o in adj.get('associated_orders', []):
                int(o['quantity'])          # as above: what int() refused is still refused
                old_qty = figure_in_full(o['quantity'])
                new_qty = _size_in_full(adj['target_qty'])
                price_str = _order_price(o, adj.get('currency'))
                console.print(
                    f'  {escape(str(adj["symbol"]))}: {escape(str(o["orderType"]))} {escape(str(o["action"]))} {old_qty} {escape(str(price_str))}'
                    f' → {escape(str(o["orderType"]))} {escape(str(o["action"]))} {new_qty} {escape(str(price_str))}'
                )

    # Said BEFORE the command asks: the total the trims are worked out
    # against includes rows the broker does not confirm (BUG-295). The plan
    # is not changed by it - whether such rows should count is the owner's.
    unconfirmed = plan.get('unconfirmed_rows') or []
    if unconfirmed:
        named = ', '.join(
            f'{row.get("symbol")} ({figure_in_full(row.get("position"))}'
            f'{", account " + str(row.get("account")) if row.get("account") else ""})'
            for row in unconfirmed)
        _print_words(
            f'\nThe total of {_money(current, base, "base currency")} includes {len(unconfirmed)} row(s) the positions read does not report '
            f'for the trading account: {named}. The trims above are worked out against that total. '
            f'`mmr positions` is what the server judges orders against.', 'yellow')
    elif plan.get('positions_read') is False:
        console.print('\n[dim]the positions could not be read: no row of this plan was checked against them.[/dim]')

    if dry_run:
        console.print('\n[dim]Dry run — no orders placed.[/dim]')
        return

    confirmed = _confirm('\nProceed? [y/N] ', bool(getattr(args, 'yes', False)))
    if confirmed is None:
        print_status('resize-positions: confirmation required — pass --yes for non-interactive use', success=False)
        return
    if not confirmed:
        console.print('[dim]Cancelled[/dim]')
        return

    results = mmr.execute_resize_plan(plan)

    for msg in results['successes']:
        console.print(f'[green]{escape(str(msg))}[/green]')
    for msg in results['failures']:
        console.print(f'[red]{escape(str(msg))}[/red]')
    for msg in results['warnings']:
        console.print(f'[yellow]{escape(str(msg))}[/yellow]')

    total_ok = len(results['successes'])
    total_fail = len(results['failures'])
    console.print(f'\n[bold]Done:[/bold] {total_ok} succeeded, {total_fail} failed')


def _resize_json(mmr: MMR, plan: dict, dry_run: bool, assume_yes: bool) -> None:
    """`--json resize-positions`: the plan, and - only with --yes and without
    --dry-run - what executing it did. Amounts are in the account's base
    currency, as `session` and `status` state theirs."""
    adjustments = list(plan.get('adjustments') or [])
    document = {
        'success': True,
        'dry_run': bool(dry_run),
        'executed': False,
        'current_total': plan.get('current_total'),
        'target_total': plan.get('target_total'),
        'scale_factor': plan.get('scale_factor'),
        'adjustments': adjustments,
    }
    # Additive: which rows of the total the positions read does not report
    # for their account, when the plan says (BUG-295).
    for key in ('positions_read', 'unconfirmed_rows'):
        if key in plan:
            document[key] = plan[key]
    if not adjustments:
        document['message'] = 'Portfolio already within bounds. No adjustments needed.'
    elif dry_run:
        document['message'] = 'Dry run — no orders placed.'
    elif not assume_yes:
        document['success'] = False
        document['message'] = 'resize-positions: confirmation required — pass --yes for non-interactive use'
        _set_exit_code(1)
    else:
        results = mmr.execute_resize_plan(plan)
        document['executed'] = True
        document['results'] = {key: list(results.get(key) or []) for key in ('successes', 'failures', 'warnings')}
        if document['results']['failures']:
            document['success'] = False
            _set_exit_code(1)
        document['message'] = (f"{len(document['results']['successes'])} succeeded, "
                               f"{len(document['results']['failures'])} failed")
    print(_json_dumps(document))


def _handle_logs(args: argparse.Namespace):
    """Read and display service logs from disk. No service connection needed."""
    import datetime as dt
    import glob
    import os
    import re

    log_dir = os.path.expanduser('~/.local/share/mmr/logs')
    if not os.path.isdir(log_dir):
        console.print('[yellow]No log directory found[/yellow]')
        return

    level_priority = {'DEBUG': 10, 'INFO': 20, 'WARNING': 30, 'ERROR': 40, 'CRITICAL': 50}
    min_level = level_priority.get(args.level, 30)

    # Map service filter to log file prefix
    service_prefixes = {
        'trader': 'trader_',
        'strategy': 'strategy_',
        'data': 'data_service_',
    }

    # Find log files
    pattern = os.path.join(log_dir, '*.log')
    all_files = glob.glob(pattern)

    if args.service:
        prefix = service_prefixes.get(args.service, args.service)
        all_files = [f for f in all_files if os.path.basename(f).startswith(prefix)]

    today_str = None
    if args.today:
        # A service log is named after its PROCESS START, so a service that has
        # run past midnight writes today's lines into a file stamped with an
        # older date. Keep the files touched within the last day (any file with
        # a line from today was), then filter the ENTRIES by their own date.
        today_str = dt.date.today().strftime('%Y-%m-%d')
        cutoff = dt.datetime.now().timestamp() - 86400
        all_files = [f for f in all_files if os.path.getmtime(f) >= cutoff]

    if not all_files:
        console.print('[yellow]No log files found matching filters[/yellow]')
        return

    # Skip empty files, sort by modification time (newest first)
    all_files = [f for f in all_files if os.path.getsize(f) > 0]
    all_files.sort(key=os.path.getmtime, reverse=True)
    # Read from the most recent non-empty files (limit to avoid reading thousands)
    files_to_read = all_files[:20]

    # Parse log lines: "2026-03-12 14:43:46,123::module::LEVEL::message"
    log_line_re = re.compile(r'^(\d{4}-\d{2}-\d{2}\s+\d{2}:\d{2}:\d{2}),?(\d*)::(.+?)::(\w+)::(.*)$')
    entries = []
    # One record is written to several files (the service's own, trader_<ts>.log,
    # errors_<ts>.log, debug.log), and each copy was listed: three identical
    # lines for one event, a third of the --tail asked for. The n-th occurrence
    # in one file and the n-th in another are the same record; a line that was
    # really logged twice is twice in one file, and is kept twice.
    listed = set()

    for filepath in files_to_read:
        occurrence: collections.Counter = collections.Counter()

        def keep(entry):
            if level_priority.get(entry['level'], 0) < min_level:
                return
            record = (entry['timestamp'], entry.pop('ms'), entry['module'], entry['level'], entry['message'])
            occurrence[record] += 1
            if record + (occurrence[record],) not in listed:
                listed.add(record + (occurrence[record],))
                entries.append(entry)

        try:
            with open(filepath, 'r', encoding='utf-8', errors='replace') as f:
                current_entry = None
                for line in f:
                    m = log_line_re.match(line)
                    if m:
                        # Flush previous multiline entry
                        if current_entry:
                            keep(current_entry)
                        current_entry = {
                            'timestamp': m.group(1),
                            'ms': m.group(2),
                            'module': m.group(3),
                            'level': m.group(4),
                            'message': m.group(5).strip(),
                            'source': os.path.basename(filepath),
                        }
                    elif current_entry:
                        # Continuation of multiline message
                        current_entry['message'] += '\n' + line.rstrip()
                # Flush last entry
                if current_entry:
                    keep(current_entry)
        except Exception:
            continue

    if today_str is not None:
        entries = [e for e in entries if e['timestamp'].startswith(today_str)]

    if not entries:
        console.print(f'[dim]No log entries at level {escape(str(args.level))} or above[/dim]')
        return

    # Sort chronologically, take last N
    entries.sort(key=lambda e: e['timestamp'])
    entries = entries[-args.tail:]

    if _json_mode:
        print_json_result(entries, title=f'Logs ({len(entries)} entries)')
    else:
        for entry in entries:
            level = entry['level']
            if level == 'ERROR' or level == 'CRITICAL':
                style = 'red'
            elif level == 'WARNING':
                style = 'yellow'
            elif level == 'INFO':
                style = 'green'
            else:
                style = 'dim'
            ts = entry['timestamp']
            mod = entry['module']
            msg = entry['message']
            # Truncate very long messages for display
            if len(msg) > 300:
                msg = msg[:300] + '...'
            # A log line is text: read as markup, '[trading_runtime]' vanished
            # from every line, 'farms_down=[usfarm,ushmds]' read 'farms_down='
            # and a message holding '[/...]' ended the command. The colour tags
            # stay (a red line sets the exit status, as it always did).
            body = escape(f'{ts} [{level:>8}] [{mod}] {msg}')
            console.print(f'[{style}]{body}[/{style}]')


def _handle_risk(mmr: MMR, args: argparse.Namespace):
    # Collect any updates
    updates = {}
    field_map = {
        'max_open_orders': args.max_open_orders,
        'max_daily_loss': args.max_daily_loss,
        'max_position_size_pct': args.max_position_size_pct,
        'max_signals_per_hour': args.max_signals_per_hour,
        'max_leverage': args.max_leverage,
        'min_margin_cushion': args.min_margin_cushion,
    }
    for key, val in field_map.items():
        if val is not None:
            updates[key] = val

    _risk_descriptions = {
        'max_position_size_pct': 'Max single position as % of portfolio (0.1 = 10%)',
        'max_daily_loss': 'Max daily loss before new openings are blocked (account base currency)',
        'max_open_orders': 'Max number of simultaneous open orders',
        'max_signals_per_hour': 'Max strategy signals allowed per hour (rate limit)',
        'max_leverage': 'Max leverage ratio (1.0 = cash only, 2.0 = 2x margin)',
        'min_margin_cushion': 'Min margin cushion (excess liquidity / net liquidity)',
        'max_daily_open_notional': 'Max value opened per day, all owners (0 = off)',
        'max_daily_open_notional_per_strategy': 'Max value opened per day by one strategy (0 = off)',
        'max_opening_orders_per_hour': 'Max opening orders per hour for the account (0 = off)',
    }

    changed: Optional[str] = None
    if updates:
        result = mmr.set_risk_limits(**updates)
        changed = 'Risk limits updated'
    else:
        result = mmr.get_risk_limits()

    import pandas as pd
    rows = [{'limit': k, 'value': v, 'description': _risk_descriptions.get(k, '')}
            for k, v in result.items()]
    _print_table_after_a_change(changed, pd.DataFrame(rows), 'Risk Limits')


def _print_table_after_a_change(changed: Optional[str], df, title: str) -> None:
    """A command that changed something and then shows where things stand:
    for people the status line and the table, under --json ONE document - the
    table's, with ``success`` and ``message`` beside ``data``.

    `filter deny`, `filter remove`, `filter set` and `risk --max-...` printed
    the status as a document of its own and the table as a second one (found
    2026-12-21): a caller that parses standard output as JSON failed on the
    second. With nothing changed (a bare `filter`, a bare `risk`) the document
    is the table's alone, as it was."""
    if changed and _json_mode:
        document = {'success': True, 'message': changed, 'data': [], 'title': title}
        if df is not None and not df.empty:
            document['data'] = json.loads(df.to_json(orient='records', date_format='iso'))
        print(_json_dumps(document))
        return
    if changed:
        print_status(changed)
    print_df(df, title=title)


def _handle_filter(mmr: MMR, args: argparse.Namespace):
    import pandas as pd
    changed: Optional[str] = None

    action = getattr(args, 'filter_action', None)

    if action == 'deny':
        result = mmr.add_to_filter_list('denylist', args.symbols)
        changed = f'Added to denylist: {", ".join(s.upper() for s in args.symbols)}'
    elif action == 'allow':
        result = mmr.add_to_filter_list('allowlist', args.symbols)
        changed = f'Added to allowlist: {", ".join(s.upper() for s in args.symbols)}'
    elif action == 'remove':
        # Remove from both denylist and allowlist
        before = mmr.get_filters()
        listed = {str(s).upper() for name in ('denylist', 'allowlist') for s in (before.get(name) or [])}
        absent = [s.upper() for s in args.symbols if s.upper() not in listed]
        if len(absent) == len(args.symbols):
            print_status(f'{", ".join(absent)}: on neither list; nothing was changed', success=False)
            return
        mmr.remove_from_filter_list('denylist', args.symbols)
        result = mmr.remove_from_filter_list('allowlist', args.symbols)
        changed = (f'Removed from filters: {", ".join(s.upper() for s in args.symbols if s.upper() not in absent)}'
                   + (f' (on neither list: {", ".join(absent)})' if absent else ''))
    elif action == 'reset':
        result = mmr.reset_filters()
        changed = 'All filters reset to defaults'
    elif action == 'set':
        updates = {}
        if args.min_price is not None:
            updates['min_price'] = args.min_price
        if args.deny_exchanges is not None:
            updates['deny_exchanges'] = [e.upper() for e in args.deny_exchanges]
        if args.exchanges is not None:
            updates['exchanges'] = [e.upper() for e in args.exchanges]
        if args.sec_types is not None:
            updates['sec_types'] = [t.upper() for t in args.sec_types]
        if args.deny_sec_types is not None:
            updates['deny_sec_types'] = [t.upper() for t in args.deny_sec_types]
        if args.locations is not None:
            updates['locations'] = [l.upper() for l in args.locations]
        if args.deny_locations is not None:
            updates['deny_locations'] = [l.upper() for l in args.deny_locations]
        if updates:
            result = mmr.set_filters(**updates)
            changed = 'Filters updated'
        else:
            result = mmr.get_filters()
    else:
        # Default: show
        result = mmr.get_filters()

    _filter_descriptions = {
        'denylist': 'Symbols blocked from discovery and trading',
        'allowlist': 'If non-empty, ONLY these symbols are allowed (exclusive)',
        'exchanges': 'Allowed exchanges (empty = all)',
        'deny_exchanges': 'Blocked exchanges',
        'sec_types': 'Allowed security types (empty = all)',
        'deny_sec_types': 'Blocked security types',
        'locations': 'Allowed IB locations (empty = all)',
        'deny_locations': 'Denied IB locations (e.g. STK.CA)',
        'min_price': 'Price floor for discovery filtering',
    }
    rows = []
    for k, v in result.items():
        # An empty name is a name: a list that held one read "(none)" and, as
        # an allowlist, refused every opening.
        display = ', '.join(str(item) or '"" (an empty name)' for item in v) if isinstance(v, list) else str(v)
        rows.append({'filter': k, 'value': display or '(none)',
                     'description': _filter_descriptions.get(k, '')})
    _print_table_after_a_change(changed, pd.DataFrame(rows), 'Trading Filters')


def _handle_session(mmr: MMR, args: argparse.Namespace):
    from trader.trading.position_sizing import PositionSizingConfig

    action = getattr(args, 'session_action', None)

    if action == 'set':
        cfg = PositionSizingConfig.load()
        key = args.key
        value = args.value
        if key == 'risk':
            if value not in ('conservative', 'moderate', 'aggressive'):
                print_status(f'Invalid risk level: {value} (choose conservative/moderate/aggressive)', success=False)
                return
            cfg.risk_level = value
        else:
            # Every figure was saved as typed: -5, nan (which no comparison
            # stops) and `base_pct 3`, three times the account.
            try:
                number = float(value)
            except ValueError:
                number = math.nan
            wanted = {'base': 'an amount above zero, in the account base currency',
                      'base_pct': 'a fraction of net liquidation from 0 to 1 (0.03 = 3%; 0 uses the fixed base)',
                      'daily_loss_limit': 'an amount of zero or more, in the account base currency'}[key]
            if not (math.isfinite(number) and number >= 0) or (key == 'base' and number == 0) or (
                    key == 'base_pct' and number > 1):
                print_status(f'session set {key}: {value!r} is not {wanted}; nothing was changed', success=False)
                return
            if key == 'base':
                cfg.base_position_usd = number
            elif key == 'base_pct':
                cfg.base_position_pct = number
            else:
                cfg.daily_loss_limit_usd = number
        cfg.save()
        print_status(f'Set {key} = {value}')
        if key == 'base' and cfg.base_position_pct > 0 and not _json_mode:
            console.print(f'[yellow]base_pct is {cfg.base_position_pct:.1%} of net liquidation and is used instead of '
                          f'this amount. `session set base_pct 0` puts the amount in force.[/yellow]')
        return

    if action == 'reset':
        # What MMR ships and a first run installs, not the class's own values:
        # those are a fixed base of 5,000, on an account of 90,000 almost three
        # times the 2% it was sized with.
        from trader.container import ensure_config_dir, shipped_config
        live = ensure_config_dir() / 'position_sizing.yaml'
        live.write_text(shipped_config('position_sizing.yaml').read_text())
        cfg = PositionSizingConfig.load(str(live))
        base = (f'{cfg.base_position_pct:.1%} of net liquidation' if cfg.base_position_pct > 0
                else figure_in_full(cfg.base_position_usd))
        print_status(f'Session config reset to the shipped defaults (base {base}, risk {cfg.risk_level})')
        return

    if action == 'limits':
        cfg = PositionSizingConfig.load()
        limits = {
            'min_position_usd': f'${cfg.min_position_usd:,.0f}',
            'max_position_usd': f'${cfg.max_position_usd:,.0f}',
            'max_position_pct': f'{cfg.max_position_pct:.0%}',
            'max_total_exposure_pct': f'{cfg.max_total_exposure_pct:.0%}',
            'max_positions': str(cfg.max_positions),
            # Offline command: the account is not read here, so there is no
            # currency code to give — only what the amounts are denominated in.
            'currency_note': 'amounts are in the account base currency '
                             '(the _usd suffix is historical)',
        }
        print_dict(limits, title='Hard Limits')
        return

    # Default: full session status
    summary = mmr.session_status()

    if _json_mode:
        print_json_result(summary, title='Session Status')
        return

    # Amounts are account-base-currency amounts (CAD on a CAD account); the
    # bare '$' and the '_usd' key names said otherwise. Label each one.
    base_ccy = summary.get('base_currency') or ''

    def _money(value) -> str:
        figure = f'{"-" if value < 0 else ""}${abs(value):,.0f}'
        return f'{figure} {base_ccy}' if base_ccy else figure

    # Config section
    cfg = summary['config']
    config_table = Table(title='Position Sizing Config', show_header=False)
    config_table.add_column('Key', style='bold')
    config_table.add_column('Value')
    config_table.add_row('Risk Level', f'[bold]{escape(str(cfg["risk_level"]))}[/bold]')
    if cfg.get('base_position_pct', 0) > 0 and cfg.get('effective_base_usd', 0) != cfg['base_position_usd']:
        config_table.add_row('Base Position', f'{escape(str(_money(cfg["effective_base_usd"])))} ({cfg["base_position_pct"]:.1%} of net liq)')
    else:
        config_table.add_row('Base Position', f'{escape(str(_money(cfg["base_position_usd"])))} (fixed)')
    _eff_loss = cfg.get('effective_daily_loss_limit_usd', cfg['daily_loss_limit_usd'])
    if _eff_loss != cfg['daily_loss_limit_usd']:
        config_table.add_row('Daily Loss Limit', f'{escape(str(_money(_eff_loss)))} (risk gate; sizing config {escape(str(_money(cfg["daily_loss_limit_usd"])))})')
    else:
        config_table.add_row('Daily Loss Limit', _cell(_money(cfg["daily_loss_limit_usd"])))
    config_table.add_row('Min Position', _cell(_money(cfg["min_position_usd"])))
    config_table.add_row('Max Position', _cell(_money(cfg["max_position_usd"])))
    config_table.add_row('Max Position %', f'{cfg["max_position_pct"]:.0%} of net liq')
    config_table.add_row('Max Exposure', f'{cfg["max_total_exposure_pct"]:.0%} of net liq')
    config_table.add_row('Max Positions', _cell(str(cfg['max_positions'])))
    config_table.add_row('Max ADV %', f'{cfg["max_adv_pct"]:.1%} of daily volume')
    config_table.add_row('Spread Penalty', f'above {cfg["spread_penalty_threshold"]:.2%} spread, up to {cfg["spread_penalty_factor"]:.0%} reduction')
    console.print(config_table)

    # Portfolio section
    port = summary['portfolio']
    if port['net_liquidation'] > 0:
        port_table = Table(title='Portfolio State', show_header=False)
        port_table.add_column('Key', style='bold')
        port_table.add_column('Value')
        port_table.add_row('Net Liquidation', _cell(_money(port["net_liquidation"])))
        port_table.add_row('Position Value', _cell(_money(port["gross_position_value"])))
        port_table.add_row('Available Funds', _cell(_money(port["available_funds"])))
        pnl_color = 'green' if port['daily_pnl'] >= 0 else 'red'
        pnl_sign = '+' if port['daily_pnl'] > 0 else '-' if port['daily_pnl'] < 0 else ''
        # The account's currency, or - when a rate is missing - each position's
        # PnL in its instrument's currency, added up. Say which.
        pnl_ccy = port.get('daily_pnl_currency')
        if pnl_ccy == 'MIXED':
            pnl_unit = f' ({"+".join(port.get("daily_pnl_currencies") or [])} added, not converted)'
        else:
            pnl_unit = f' {pnl_ccy}' if pnl_ccy else ''
        port_table.add_row('Daily P&L', f'[{pnl_color}]{pnl_sign}${abs(port["daily_pnl"]):,.0f}[/{pnl_color}]{escape(str(pnl_unit))}')
        port_table.add_row('Exposure', f'{port["exposure_pct"]:.0%}')
        port_table.add_row('Positions', _cell(str(port['position_count'])))
        if port['pending_proposal_value'] > 0:
            port_table.add_row('Pending Proposals', _cell(_money(port["pending_proposal_value"])))
        console.print(port_table)
    else:
        console.print('[dim]No portfolio data (trader_service not connected)[/dim]')

    # Capacity section
    cap = summary['capacity']
    cap_table = Table(title='Remaining Capacity', show_header=False)
    cap_table.add_column('Key', style='bold')
    cap_table.add_column('Value')
    if port['net_liquidation'] > 0:
        cap_table.add_row('Remaining Budget', _cell(_money(cap["remaining_usd"])))
    cap_table.add_row('Remaining Positions', f'{escape(str(cap["remaining_positions"]))}')
    console.print(cap_table)

    # Recommended sizes
    sizes = summary['recommended_sizes']
    size_table = Table(title='Recommended Position Sizes')
    size_table.add_column('Confidence', style='bold')
    size_table.add_column('Amount', justify='right')
    size_table.add_column('Note', style='dim')
    for label, key in [('High (0.9)', 'high_confidence'),
                        ('Medium (0.5)', 'medium_confidence'),
                        ('Low (0.2)', 'low_confidence')]:
        s = sizes[key]
        note = s['capped_by'] if s['capped_by'] else ''
        size_table.add_row(_cell(label), _cell(_money(s["amount_usd"])), _cell(note))
    console.print(size_table)
    if not base_ccy:
        console.print('[dim]Amounts are in the account base currency, which was not read '
                      '(trader_service unavailable); it is not necessarily USD.[/dim]')

    # Warnings
    if summary['warnings']:
        console.print()
        for w in summary['warnings']:
            console.print(f'[yellow]  Warning: {escape(str(w))}[/yellow]')


def _handle_strategies(mmr: MMR, args: argparse.Namespace):
    action = getattr(args, 'strat_action', None)
    if action == 'enable':
        refusal = _gauntlet_enable_refusal(args.name)
        if refusal:
            print_status(refusal, success=False)
            return
        result = mmr.enable_strategy(args.name)
        if result.is_success():
            # Allowed by the gate; surface whether the PASS that allowed it
            # carries any statistical edge (record-only S4/S5).
            suffix = _gauntlet_edge_suffix(_gauntlet_edge_for_name(args.name))
            print_status(f'Enabled: {args.name}{suffix}')
        else:
            print_status(f'Enable failed: {result.error}', success=False)
    elif action == 'disable':
        result = mmr.disable_strategy(args.name)
        if result.is_success():
            print_status(f'Disabled: {args.name}')
            _say_what_it_still_holds(mmr, args.name)
        else:
            print_status(f'Disable failed: {result.error}', success=False)
    elif action == 'reload':
        # The operator's own reload (owner decision 49): it also re-examines a
        # strategy that was loaded DISARMED for want of a gauntlet PASS. The
        # reload a deploy / undeploy confirms itself with
        # (`_ack_strategy_config`) does not say this, and arms nothing.
        result = mmr.reload_strategies(recheck_arming=True)
        if result.is_success():
            from trader.trading.strategy import not_loaded_in, refused_entries_in
            refused = refused_entries_in(getattr(result, 'warnings', None))
            not_loaded = not_loaded_in(getattr(result, 'warnings', None))
            if (refused or not_loaded) and _json_mode:
                print(_json_dumps({'success': True, 'message': 'Strategies reloaded',
                                   **({'refused_entries': refused} if refused else {}),
                                   **({'not_loaded': not_loaded} if not_loaded else {})}))
            else:
                print_status('Strategies reloaded')
                for name, reason in refused.items():
                    _say_refused_entry(name, reason)
                for name, reason in not_loaded.items():
                    _print_words(f'Warning: strategy {name} did NOT load and is not running: {reason}', 'yellow')
        else:
            print_status(f'Reload failed: {result.error}', success=False)
    elif action == 'adopt':
        if not getattr(args, 'attest', False):
            print_status('adopt requires --attest: confirm you have verified the broker position '
                         f'is {args.name}\'s holding before assigning it ownership', success=False)
            return
        result = mmr.adopt_legacy_holding(args.name, args.conid, args.avg_cost)
        if result.is_success():
            adopted = result.obj or {}
            stop = adopted.get('adopted_stop') if adopted.get('restored_stop') else None
            if stop:
                # After a restore: the holding kept its owner and its cost;
                # what was tied to it is the stop its row records.
                trigger = stop.get('trigger')
                print_status(
                    f'Tied protective order {stop.get("order_id")} (SELL STP {stop.get("quantity")}'
                    f'{"" if trigger is None else f" @ {trigger}"}, {stop.get("status")}, '
                    f'{stop.get("filled")} filled) to {args.name} conId {args.conid}: '
                    f'{adopted.get("quantity")} @ {adopted.get("avg_cost")} '
                    f'(ownership epoch {adopted.get("ownership_epoch")} unchanged)')
                return
            print_status(f'Adopted {args.name} conId {args.conid}: {adopted.get("quantity")} @ '
                         f'{adopted.get("avg_cost")} (ownership epoch {adopted.get("ownership_epoch")})')
        else:
            print_status(f'Adopt failed: {result.error}', success=False)
    elif action == 'intents':
        _handle_strategy_intents(mmr, args)
    elif action == 'resolve-intent':
        _handle_strategy_resolve_intent(mmr, args)
    elif action == 'create':
        _handle_strategy_create(args)
    elif action == 'deploy':
        _handle_strategy_deploy(args, mmr)
    elif action == 'undeploy':
        _handle_strategy_undeploy(args, mmr)
    elif action == 'signals':
        _handle_strategy_signals(args)
    elif action == 'pnl':
        _handle_strategy_pnl(args)
    elif action == 'fills':
        _handle_strategy_fills(args)
    elif action == 'exclude-fill':
        _handle_fill_exclusion(args, excluded=True)
    elif action == 'include-fill':
        _handle_fill_exclusion(args, excluded=False)
    elif action == 'backtest':
        _handle_strategy_backtest(args)
    elif action in ('available', 'avail', 'list-files'):
        _handle_strategies_available(args)
    elif action == 'inspect':
        _handle_strategies_inspect(args)
    elif action == 'gauntlet':
        _handle_strategies_gauntlet(args)
    else:
        # Default: ask the running strategy_service what's actually loaded —
        # the local YAML is only the client's copy and can drift from the
        # service's config (e.g. when the service runs on a remote host).
        # Fall back to the YAML only when the service is unreachable.
        _handle_strategies_list(mmr)


def _strategy_listing(df):
    # Statistical-edge assessment of each strategy's authorizing gauntlet
    # PASS: S4/S5 are record-only, so a deployed strategy can hold a PASS
    # with DSR 0.09. Additive columns; never blocks the listing.
    edges = _gauntlet_edges_for_names([str(n) for n in df['name']])
    df = df.copy()
    df['edge_credible'] = [(edges[str(n)] or {}).get('edge_credible') for n in df['name']]
    df['edge_warnings'] = [list((edges[str(n)] or {}).get('warnings') or [])
                           for n in df['name']]
    return df, edges


def _handle_strategies_list(mmr: MMR):
    """List the strategies strategy_service has actually loaded, with a
    YAML-only fallback when the service isn't reachable.

    The fallback is visibly labelled so the caller can tell stale local
    config from live truth — a silent fallback is exactly what caused an
    earlier LLM session to assume only `global` was deployed while the
    remote service was happily running four sweep winners."""
    try:
        df = mmr.strategies()
    except (ConnectionError, TimeoutError) as e:
        print_status(
            f'strategy_service unreachable ({e}); showing local config '
            f'(may be stale if service runs on another host)',
            success=False,
        )
        _handle_strategies_from_config()
        return

    if df is None or df.empty:
        print_status(
            'strategy_service returned no strategies; showing local config '
            'for comparison',
            success=False,
        )
        _handle_strategies_from_config()
        return

    df, edges = _strategy_listing(df)
    if _json_mode:
        print_df(df, title='Strategies (live from strategy_service)')
        return

    # Custom renderer: the default print_df hands every column equal weight,
    # which means a long `conids` list (30 symbols' worth of integers) crushes
    # the name/state/bar_size columns to zero width. Build a focused table
    # with conids summarised as "N: first,second,third..." and params shown
    # as a compact key=val string.
    from rich.table import Table as _RTable
    table = _RTable(title='Strategies (live from strategy_service)', show_lines=False, expand=True)
    table.add_column('name', style='bold cyan', no_wrap=True)
    table.add_column('state', justify='center', no_wrap=True)
    table.add_column('auto', justify='center', no_wrap=True)
    table.add_column('bar', no_wrap=True)
    table.add_column('hist', justify='right', no_wrap=True)
    table.add_column('edge', justify='center', no_wrap=True)
    table.add_column('symbols', no_wrap=False, ratio=2)
    table.add_column('params', no_wrap=False, ratio=2)

    # Try to map conIds back to symbols using local universes for a friendlier
    # display. Falls back to raw ids on any error.
    sym_lookup = {}
    catalogue_read = False
    try:
        from trader.container import Container as _Container
        from trader.data.universe import UniverseAccessor as _UA
        cfg = _Container.instance().config()
        accessor = _UA(cfg['duckdb_path'], cfg.get('universe_library', 'Universes'))
        for uname in accessor.list_universes_count().keys():
            for d in accessor.get(uname).security_definitions:
                sym_lookup[d.conId] = d.symbol
        catalogue_read = True
    except Exception:
        pass

    for _, row in df.iterrows():
        state_raw = str(row.get('state', '?'))
        state_disp = {
            'RUNNING': '[green]RUNNING[/green]',
            'INSTALLED': '[cyan]INSTALLED[/cyan]',
            'WAITING_HISTORICAL_DATA': '[yellow]WAITING_DATA[/yellow]',
            'DISABLED': '[dim]disabled[/dim]',
            'ERROR': '[bold red]ERROR[/bold red]',
            'NOT_INSTALLED': '[dim]not installed[/dim]',
        }.get(state_raw, escape(state_raw))

        conids = row.get('conids') or []
        if not conids:
            symbols_disp = '[dim]-[/dim]'
        else:
            mapped = [sym_lookup.get(c, str(c)) for c in conids]
            if len(mapped) <= 6:
                symbols_disp = escape(f'{len(mapped)}: ' + ', '.join(mapped))
            else:
                preview = ', '.join(mapped[:6])
                symbols_disp = escape(f'{len(mapped)}: {preview}, +{len(mapped) - 6} more')

        params = row.get('params')
        if params and isinstance(params, dict):
            params_disp = escape(', '.join(f'{k}={v}' for k, v in params.items()))
        else:
            params_disp = '[dim]-[/dim]'

        auto_disp = '[bold red]AUTO[/bold red]' if row.get('auto_execute') else '[dim]-[/dim]'
        edge = edges.get(str(row.get('name', '')))
        if edge is None:
            edge_disp = '[dim]-[/dim]'          # no PASS for current hash / not in YAML
        elif edge.get('edge_credible') is True:
            edge_disp = '[green]credible[/green]'
        elif edge.get('edge_credible') is False:
            edge_disp = '[bold yellow]NOT credible[/bold yellow]'
        else:
            edge_disp = '[yellow]not evaluated[/yellow]'

        table.add_row(
            _cell(str(row.get('name', '?'))),
            state_disp,
            auto_disp,
            _cell(str(row.get('bar_size', '?'))),
            _cell(str(row.get('hist_days_prior', '?'))),
            edge_disp,
            symbols_disp,
            params_disp,
        )

    console.print(table)
    in_error = [row for _, row in df.iterrows() if str(row.get('state', '')) == 'ERROR']
    unknown = [str(row.get('name', '?')) for row in in_error
               if catalogue_read and any(c not in sym_lookup for c in (row.get('conids') or []))]
    if unknown:
        _print_words(f'In no local universe, so without bars: the instruments of {", ".join(unknown)}. Add them '
                     f'(`universe add NAME TICKER ... --currency USD`), then restart the services.', 'yellow')
    if len(in_error) > len(unknown):
        _print_words('Why a strategy is in ERROR: `logs --service strategy --level ERROR`.', 'yellow')
    flagged = [(n, e) for n, e in edges.items()
               if e is not None and e.get('edge_credible') is False]
    for n, e in flagged:
        console.print(f'[bold yellow]WARNING: {escape(n)} — gauntlet PASS has NO '
                      f'statistically credible edge[/bold yellow]')
        for w in e.get('warnings') or []:
            console.print(f'[yellow]  - {escape(str(w))}[/yellow]')


def _handle_strategies_inspect(args: argparse.Namespace):
    """Report tunable parameters + dispatch mode for every Strategy subclass.

    AST-based — does NOT execute the strategy file, so a broken import
    won't crash the scan. Surfaces:

      * ``class`` and ``file`` — identifiers needed for ``backtest --class``.
      * ``mode`` — ``precompute`` (fast path, O(N) total), ``on_prices``
        (legacy path, O(N²) on a backtest). The LLM should always sweep
        ``precompute`` strategies first; ``on_prices`` ones hang on 1-min
        1-year data.
      * ``tunables`` — upper-case class attributes with literal values.
        These are the ``--param KEY=VALUE`` knobs for ``bt-sweep``.

    Designed to save 5+ tool calls for an LLM planning a sweep: instead
    of reading every file, it gets one JSON payload with everything it
    needs to construct the grid.
    """
    import ast
    import pandas as pd

    # 1. Resolve strategies directory or a single file target.
    from trader.container import Container
    try:
        container = Container.instance()
        cfg = container.config()
        default_dir = cfg.get('strategies_directory', 'strategies')
    except Exception:
        default_dir = 'strategies'

    targets: List[Path] = []
    if args.strategy:
        p = Path(args.strategy).expanduser()
        if not p.is_absolute():
            cur = Path(__file__).resolve().parent
            while cur != cur.parent:
                candidate = cur / p
                if candidate.exists():
                    p = candidate
                    break
                cur = cur.parent
        if not p.exists():
            print_status(f'File not found: {args.strategy}', success=False)
            return
        targets = [p]
    else:
        strategies_dir = Path(args.directory or default_dir).expanduser()
        if not strategies_dir.is_absolute():
            cur = Path(__file__).resolve().parent
            while cur != cur.parent:
                candidate = cur / strategies_dir
                if candidate.exists():
                    strategies_dir = candidate
                    break
                cur = cur.parent
        if not strategies_dir.exists():
            print_status(
                f'Strategies directory not found: {strategies_dir}',
                success=False,
            )
            return
        targets = sorted(
            p for p in strategies_dir.glob('*.py') if not p.name.startswith('_')
        )

    def _literal(node) -> Any:
        """Return a literal value for an AST node or the sentinel
        ``_NON_LITERAL`` — we skip tunables whose defaults are expressions
        (they're typically computed at class scope, not user-tunable)."""
        try:
            return ast.literal_eval(node)
        except (ValueError, SyntaxError, TypeError):
            return _NON_LITERAL

    _NON_LITERAL = object()

    rows: List[Dict[str, Any]] = []
    for py in targets:
        try:
            tree = ast.parse(py.read_text())
        except SyntaxError as ex:
            rows.append({
                'file': py.name,
                'class': '',
                'mode': 'parse_error',
                'tunables': {},
                'docstring': f'syntax error: {ex.msg}',
            })
            continue

        for cls in [n for n in tree.body if isinstance(n, ast.ClassDef)]:
            # Must extend Strategy (direct or indirect — we match by name,
            # same heuristic as _handle_strategies_available).
            extends_strategy = any(
                (isinstance(b, ast.Name) and b.id == 'Strategy')
                or (isinstance(b, ast.Attribute) and b.attr == 'Strategy')
                for b in cls.bases
            )
            if not extends_strategy:
                continue

            tunables: Dict[str, Any] = {}
            methods: set = set()
            for item in cls.body:
                if isinstance(item, ast.Assign):
                    for target in item.targets:
                        if isinstance(target, ast.Name) and target.id.isupper():
                            val = _literal(item.value)
                            if val is _NON_LITERAL:
                                continue
                            tunables[target.id] = val
                elif isinstance(item, ast.AnnAssign):
                    # e.g. ``EMA_PERIOD: int = 20``
                    if (isinstance(item.target, ast.Name)
                            and item.target.id.isupper()
                            and item.value is not None):
                        val = _literal(item.value)
                        if val is not _NON_LITERAL:
                            tunables[item.target.id] = val
                elif isinstance(item, (ast.FunctionDef, ast.AsyncFunctionDef)):
                    methods.add(item.name)
                    # Older strategies keep tunables in ``self.params`` and
                    # read them via ``self.params.get('key', default)``.
                    # Scan the method body for those calls so the LLM gets
                    # the knob list without reading the source.
                    for node in ast.walk(item):
                        if not isinstance(node, ast.Call):
                            continue
                        func = node.func
                        # Match self.params.get('key', default)
                        if (isinstance(func, ast.Attribute)
                                and func.attr == 'get'
                                and isinstance(func.value, ast.Attribute)
                                and func.value.attr == 'params'
                                and isinstance(func.value.value, ast.Name)
                                and func.value.value.id == 'self'
                                and node.args):
                            key_node = node.args[0]
                            if isinstance(key_node, ast.Constant) and isinstance(key_node.value, str):
                                key = key_node.value
                                default = (
                                    _literal(node.args[1])
                                    if len(node.args) > 1 else None
                                )
                                if default is _NON_LITERAL:
                                    default = None
                                # Preserve first-seen default if the key
                                # appears in multiple methods.
                                tunables.setdefault(key, default)

            has_precompute = 'precompute' in methods
            has_on_bar = 'on_bar' in methods
            has_on_prices = 'on_prices' in methods
            if has_precompute and has_on_bar:
                mode = 'precompute'
            elif has_precompute:
                # precompute without on_bar — strategy likely falls back to
                # the default on_bar that calls on_prices. Rare, but valid.
                mode = 'precompute+on_prices'
            elif has_on_prices:
                mode = 'on_prices'
            else:
                mode = 'inherited'

            docstring = ast.get_docstring(cls) or ''
            first_line = docstring.split('\n', 1)[0].strip()

            rows.append({
                'file': str(py.relative_to(py.parents[1]) if len(py.parents) > 1 else py.name),
                'class': cls.name,
                'mode': mode,
                'tunables': tunables,
                'docstring': first_line,
            })

    if _json_mode:
        print(_json_dumps({'data': rows, 'title': 'Strategy Inspect'}))
        return

    from rich.table import Table
    from rich import box as _box
    tbl = Table(
        title=f'Strategy Inspect — {len(rows)} strategies',
        box=_box.ROUNDED, pad_edge=False, show_lines=True,
    )
    tbl.add_column('class', style='bold cyan', no_wrap=True)
    tbl.add_column('file', style='dim')
    tbl.add_column('mode', no_wrap=True)
    tbl.add_column('tunables', overflow='fold')
    tbl.add_column('summary', overflow='fold')

    for r in rows:
        if r['mode'] == 'precompute':
            mode_cell = '[green]precompute[/green] (fast)'
        elif r['mode'] == 'on_prices':
            mode_cell = '[yellow]on_prices[/yellow] (slow on 1-min)'
        elif r['mode'] == 'parse_error':
            mode_cell = '[red]parse error[/red]'
        else:
            mode_cell = escape(str(r['mode']))
        tuns = ', '.join(f'{k}={v}' for k, v in r['tunables'].items())
        tbl.add_row(_cell(r['class']), _cell(r['file']), mode_cell, _cell(tuns or '—'),
                     _cell((r['docstring'] or '')[:80]))
    console.print(tbl)


def _handle_strategies_available(args: argparse.Namespace):
    """Scan the strategies directory for Strategy subclasses and report each
    one with its deployment status (deployed name, or '' if on-disk only).

    Parses each .py file with the ``ast`` module to find ``class X(Strategy)``
    definitions without executing the code — so a broken strategy file won't
    crash the scan and we don't need to resolve imports.
    """
    import ast
    import pandas as pd
    import yaml as _yaml

    # 1. Find strategies directory. Priority: --directory flag, then config,
    # then project-root default.
    from trader.container import Container
    try:
        container = Container.instance()
        cfg = container.config()
        default_dir = cfg.get('strategies_directory', 'strategies')
    except Exception:
        default_dir = 'strategies'

    strategies_dir = Path(args.directory or default_dir).expanduser()
    if not strategies_dir.is_absolute():
        # Resolve relative to project root (walk up from this file)
        cur = Path(__file__).resolve().parent
        while cur != cur.parent:
            # pyproject.toml is the unambiguous project-root marker. The old probe
            # looked for 'configs/trader.yaml', a path that doesn't exist (the
            # project uses config_defaults/), so the root was never found and the
            # strategies dir never resolved.
            if (cur / 'pyproject.toml').exists():
                strategies_dir = cur / strategies_dir
                break
            cur = cur.parent

    if not strategies_dir.is_dir():
        print_status(f'Strategies directory not found: {strategies_dir}', success=False)
        return

    # 2. Load deployed strategies from strategy_runtime.yaml for cross-reference
    config_path = _strategy_config_path()
    deployed_by_file: Dict[str, list[str]] = {}
    if config_path.exists():
        try:
            with open(config_path, 'r') as f:
                cfg_yaml = _yaml.safe_load(f) or {}
            for s in cfg_yaml.get('strategies', []) or []:
                mod = s.get('module', '')
                name = s.get('name', '')
                deployed_by_file.setdefault(mod, []).append(name)
        except Exception as ex:
            console.print(f'[yellow]could not read {escape(str(config_path))}: {escape(str(ex))}[/yellow]')

    # 3. Walk the strategies directory, AST-parse each .py, find Strategy
    # subclasses, and build a report.
    rows = []
    for py in sorted(strategies_dir.glob('*.py')):
        if py.name.startswith('_'):
            continue
        try:
            tree = ast.parse(py.read_text())
        except SyntaxError as ex:
            rows.append({
                'file': py.name,
                'class': f'<parse error: {ex.msg}>',
                'deployed_as': '',
                'docstring': '',
            })
            continue

        classes_in_file = []
        for node in ast.walk(tree):
            if not isinstance(node, ast.ClassDef):
                continue
            # Accept any class that inherits from something named Strategy —
            # covers both `Strategy` and `trader.trading.strategy.Strategy`.
            base_names = []
            for b in node.bases:
                if isinstance(b, ast.Name):
                    base_names.append(b.id)
                elif isinstance(b, ast.Attribute):
                    base_names.append(b.attr)
            if 'Strategy' in base_names:
                classes_in_file.append(node)

        # Match deploy key either as "strategies/foo.py" or absolute path
        deploy_keys = [f'strategies/{py.name}', str(py), py.name]
        deployed = []
        for k in deploy_keys:
            if k in deployed_by_file:
                deployed.extend(deployed_by_file[k])

        if not classes_in_file:
            rows.append({
                'file': py.name,
                'class': '<no Strategy subclass>',
                'deployed_as': ', '.join(deployed),
                'docstring': '',
            })
            continue

        for cls in classes_in_file:
            doc = ast.get_docstring(cls) or ''
            doc_line = doc.splitlines()[0] if doc else ''
            rows.append({
                'file': py.name,
                'class': cls.name,
                'deployed_as': ', '.join(deployed) if len(classes_in_file) == 1 else '',
                'docstring': doc_line[:80] + ('…' if len(doc_line) > 80 else ''),
            })

    if _json_mode:
        print(_json_dumps({'data': rows, 'title': 'Available Strategies'}))
        return

    title = f'Available Strategies ({strategies_dir})'
    if not rows:
        print_df(pd.DataFrame(), title=title)
        return
    print_df(pd.DataFrame(rows), title=title)


# ------------------------------------------------------------------
# Strategy lifecycle handlers (local-only, no service needed)
# ------------------------------------------------------------------

def _handle_strategies_from_config():
    """List strategies from config file when service is not running."""
    import pandas as pd
    import yaml

    config_path = _strategy_config_path()
    if not config_path.exists():
        print_status('No strategy_runtime.yaml found', success=False)
        return

    with open(config_path, 'r') as f:
        # safe_load refuses Python-object tags — YAML-injection hardening.
        config = yaml.safe_load(f) or {}

    strategies = config.get('strategies', [])
    if not strategies:
        print_df(pd.DataFrame(), title='Strategies (from config)')
        return

    rows = []
    edges_cfg = _gauntlet_edges_for_names([str(s.get('name', '')) for s in strategies], strategies)
    for s in strategies:
        row = {
            'name': s.get('name', ''),
            'module': s.get('module', ''),
            'class_name': s.get('class_name', ''),
            'bar_size': s.get('bar_size', ''),
            'conids': str(s.get('conids', s.get('universe', ''))),
            'days': s.get('historical_days_prior', ''),
        }
        params = s.get('params', {})
        if params:
            row['params'] = ', '.join(f'{k}={v}' for k, v in params.items())
        if _json_mode:
            # Additive JSON fields; the Rich table stays narrow (warnings are
            # printed under it instead).
            edge = edges_cfg[str(row['name'])]
            row['edge_credible'] = edge.get('edge_credible') if edge else None
            row['edge_warnings'] = list(edge.get('warnings') or []) if edge else []
        rows.append(row)
    print_df(pd.DataFrame(rows), title='Strategies (from config)')
    if not _json_mode:
        for n, e in edges_cfg.items():
            if e is not None and e.get('edge_credible') is False:
                console.print(f'[bold yellow]WARNING: {escape(n)} — gauntlet PASS has NO '
                              f'statistically credible edge[/bold yellow]')
                for w in e.get('warnings') or []:
                    console.print(f'[yellow]  - {escape(str(w))}[/yellow]')


def _handle_strategy_create(args: argparse.Namespace):
    """Create a strategy template file."""
    import keyword
    name = args.name
    directory = getattr(args, 'directory', 'strategies')

    # Convert snake_case name to CamelCase class name
    class_name = ''.join(word.capitalize() for word in name.split('_'))
    # Both have to be names Python takes: "bad name" wrote `class Bad name`.
    if any(not text.isidentifier() or keyword.iskeyword(text) for text in (name, class_name)):
        print_status(f'{name!r} cannot name a strategy: use letters, digits and underscores '
                     f'(my_strategy makes strategies/my_strategy.py with class MyStrategy)', success=False)
        return

    # With the stack in Docker this is the only command of the family that
    # runs on the host: the file goes into this checkout, wherever it is typed.
    in_docker = _container_for_command('strategies') is not None
    dir_path = Path(CHECKOUT, directory) if in_docker else Path(directory)
    dir_path.mkdir(parents=True, exist_ok=True)
    file_path = dir_path / f'{name}.py'

    if file_path.exists():
        print_status(f'File already exists: {file_path}', success=False)
        return

    template = f'''from datetime import time
from trader.trading.strategy import Signal, Strategy
from trader.objects import Action
from typing import Dict, Optional, Union

import pandas as pd


class {class_name}(Strategy):
    """Strategy: {name}

    Receives accumulated OHLCV DataFrames via on_prices().
    Return a Signal to generate a trade, or None to do nothing.

    DataFrame columns: date (index), open, high, low, close, volume, average, barCount

    Configure tunables as class attributes — `mmr strategies inspect` will
    discover them and `mmr backtest --param KEY=VALUE` / `bt-sweep --grid`
    can override them without touching this file.
    """

    # Tunable params (class attributes so `strategies inspect` finds them,
    # and `--param KEY=VALUE` / `--grid` can sweep them).
    FAST_PERIOD = 10
    SLOW_PERIOD = 50

    def __init__(self):
        super().__init__()

    def on_prices(self, prices: pd.DataFrame) -> Optional[Signal]:
        if len(prices) < self.SLOW_PERIOD:
            return None

        # TODO: implement your strategy logic here
        # Example: simple moving average crossover
        # close = prices["close"]
        # fast_ma = close.rolling(self.FAST_PERIOD).mean()
        # slow_ma = close.rolling(self.SLOW_PERIOD).mean()
        # if fast_ma.iloc[-1] > slow_ma.iloc[-1] and fast_ma.iloc[-2] <= slow_ma.iloc[-2]:
        #
        #     # For day-trading strategies, attach time-based exit rules
        #     # to the entry signal — the backtester synthesizes the SELL
        #     # once max_hold_bars elapses OR close_by_time is reached
        #     # (whichever first). Don't hand-roll EOD flat checks.
        #     return Signal(
        #         source_name=self.name, action=Action.BUY,
        #         probability=0.7, risk=0.3,
        #         # close_by_time=time(15, 45),  # flatten before 15:45 ET
        #         # max_hold_bars=60,            # or bail after 60 bars
        #     )

        return None
'''

    file_path.write_text(template)
    print_status(f'Created strategy: {file_path} (class: {class_name})')
    if in_docker and not _json_mode:
        console.print('[dim]The container runs its own copy of the checkout: after editing the file run '
                      '`./run.sh sync`, then backtest, gauntlet and deploy it.[/dim]')


# ------------------------------------------------------------------
# Strategy gauntlet — the "no hash, no live" machine gate
# ------------------------------------------------------------------
#
# A strategy source file must have a PASS gauntlet record for its EXACT
# SHA-256 hash before `strategies deploy` / `strategies enable` will
# accept it. There is deliberately no override flag — edit the file, run
# the gauntlet again. StrategyRuntime.load_strategy carries the
# authoritative server-side check for auto_execute strategies (the CLI
# check alone is bypassable by hand-editing the YAML).

# Imports a strategy is allowed to use. Everything else that isn't
# explicitly denied is recorded as a warning (doesn't fail the stage).
_GAUNTLET_ALLOWED_IMPORTS = frozenset({
    '__future__',
    'math', 'typing', 'dataclasses', 'datetime', 'enum', 'collections',
    'abc', 'functools', 'itertools',
    'numpy', 'pandas', 'scipy', 'numba', 'vectorbt', 'talib',
    'trader.trading.strategy', 'trader.objects',
})

# Imports that always fail the gauntlet: network, process, filesystem and
# interpreter escape hatches, plus the trading plumbing a strategy must
# never reach around (order placement goes through the runtime, period).
_GAUNTLET_DENIED_IMPORTS = (
    'socket', 'subprocess', 'os', 'sys', 'requests', 'urllib', 'http',
    'ib_async', 'trader.messaging', 'trader.sdk', 'importlib', 'ctypes',
    'multiprocessing', 'threading', 'pickle', 'dill', 'shutil',
)

# Direct builtin calls that bypass the static import denylist entirely:
# `__import__('os')`, `eval(...)`, `exec(...)`, `compile(...)`. S2/S3 import
# and RUN the strategy in-process, so a side-effecting call here would
# actually execute — S1 must catch these too, not just ast.Import nodes.
_GAUNTLET_DENIED_CALLS = frozenset({'__import__', 'eval', 'exec', 'compile'})

# Introspection builtins that can smuggle a denied import/attribute past the
# denylist (`getattr(__builtins__, '__import__')(...)`). Denied only when they
# target __builtins__ or a dunder name — ordinary attribute access is fine.
_GAUNTLET_INTROSPECTION_CALLS = frozenset({'getattr', 'setattr', 'delattr'})

# Attribute-form dynamic imports: `importlib.import_module(...)`,
# `importlib.__import__(...)` (importlib itself is already a denied import,
# but catch the call shape independently so an aliased/re-exported handle
# still fails).
_GAUNTLET_DENIED_CALL_ATTRS = frozenset({'import_module', '__import__'})


def _gauntlet_db_path() -> str:
    """DuckDB path for the gauntlet/backtest stores. Empty string when
    unresolvable — callers treat that as 'gate cannot be verified' and
    refuse (fail closed)."""
    try:
        from trader.container import Container
        return Container.instance().config().get('duckdb_path', '') or ''
    except Exception:
        return ''


def _gauntlet_match_rule(module: str, rule: str) -> bool:
    return module == rule or module.startswith(rule + '.')


def _gauntlet_is_dunder(name: str) -> bool:
    return len(name) > 4 and name.startswith('__') and name.endswith('__')


def _gauntlet_dynamic_call_problem(node) -> Optional[str]:
    """Return a short label if this Call node is a dynamic-import /
    interpreter-escape hatch that the import-node scan would miss, else
    None. Covers `__import__/eval/exec/compile(...)`,
    `importlib.import_module/__import__(...)`, and
    `getattr/setattr/delattr(...)` targeting __builtins__ or a dunder."""
    import ast

    func = node.func
    if isinstance(func, ast.Name):
        if func.id in _GAUNTLET_DENIED_CALLS:
            return f'{func.id}() call'
        if func.id in _GAUNTLET_INTROSPECTION_CALLS:
            for arg in node.args:
                if isinstance(arg, ast.Name) and arg.id == '__builtins__':
                    return f'{func.id}() targeting __builtins__'
                if isinstance(arg, ast.Constant) and isinstance(arg.value, str):
                    if arg.value == '__builtins__' or _gauntlet_is_dunder(arg.value):
                        return f'{func.id}() targeting {arg.value!r}'
    elif isinstance(func, ast.Attribute):
        if func.attr in _GAUNTLET_DENIED_CALL_ATTRS:
            return f'.{func.attr}() dynamic import'
    return None


def _gauntlet_scan_imports(source: str) -> Dict[str, Any]:
    """S1: STATIC advisory AST scan — NOT a security sandbox.

    Denied imports and dynamic-import/escape-hatch calls fail with line
    numbers; unknown-but-not-denied imports are warnings only. This is a
    best-effort static check that catches the obvious ways a strategy can
    reach the network / filesystem / interpreter (including the dynamic
    forms `__import__`, `importlib.import_module`, `eval/exec/compile`, and
    `getattr(__builtins__, ...)` that a plain ast.Import scan misses). It is
    STATIC ONLY — S2/S3 still exec + run the strategy in THIS process, so a
    sufficiently obfuscated payload can defeat it. True isolation (running
    the untrusted module in a subprocess) is tranche 2."""
    import ast

    try:
        tree = ast.parse(source)
    except SyntaxError as ex:
        return {
            'status': 'fail',
            'denied': [],
            'warnings': [],
            'detail': f'source does not parse: {ex.msg} (line {ex.lineno})',
            'advisory': 'S1 is a static advisory scan, not a security sandbox',
        }

    denied: List[Dict[str, Any]] = []
    warnings: List[Dict[str, Any]] = []

    def _classify(module: str, line: int) -> None:
        if any(_gauntlet_match_rule(module, r) for r in _GAUNTLET_DENIED_IMPORTS):
            denied.append({'module': module, 'line': line})
        elif not any(_gauntlet_match_rule(module, r) for r in _GAUNTLET_ALLOWED_IMPORTS):
            warnings.append({'module': module, 'line': line})

    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                _classify(alias.name, node.lineno)
        elif isinstance(node, ast.ImportFrom):
            if node.level:
                # Relative import — can't resolve statically; warn.
                warnings.append({
                    'module': '.' * node.level + (node.module or ''),
                    'line': node.lineno,
                })
            elif node.module:
                _classify(node.module, node.lineno)
        elif isinstance(node, ast.Call):
            problem = _gauntlet_dynamic_call_problem(node)
            if problem:
                denied.append({'module': problem, 'line': node.lineno})

    return {
        'status': 'fail' if denied else 'pass',
        'denied': denied,
        'warnings': warnings,
        'advisory': 'S1 is a static advisory scan, not a security sandbox',
    }


def _gauntlet_load_class(module_file: Path, class_name: str, code_hash: str):
    """Import the strategy module (only after S1 passed) and return
    ``(cls, None)`` or ``(None, error_message)``."""
    import importlib.util

    from trader.trading.strategy import Strategy

    mod_name = f'_mmr_gauntlet_{code_hash[:12]}'
    sys.modules.pop(mod_name, None)
    try:
        spec = importlib.util.spec_from_file_location(mod_name, str(module_file))
        if not spec or not spec.loader:
            return None, f'could not build an import spec for {module_file}'
        module = importlib.util.module_from_spec(spec)
        sys.modules[mod_name] = module
        try:
            spec.loader.exec_module(module)
        except Exception as ex:
            sys.modules.pop(mod_name, None)
            return None, f'module import failed: {type(ex).__name__}: {ex}'
    except Exception as ex:
        return None, f'module import failed: {type(ex).__name__}: {ex}'

    cls = getattr(module, class_name, None)
    if cls is None:
        return None, f'class {class_name!r} not found in {module_file}'
    import inspect as _inspect
    if not (_inspect.isclass(cls) and issubclass(cls, Strategy) and cls is not Strategy):
        return None, f'{class_name!r} is not a Strategy subclass'
    return cls, None


def _gauntlet_new_instance(cls, frame=None, params: Optional[Dict[str, Any]] = None):
    """Instantiate + install a strategy with a minimal context (no storage,
    no universe accessor) — the same shape the backtester uses. ``params``
    are applied the way the backtester and the live runtime apply a
    deployment's ``params:`` (``apply_param_overrides``)."""
    import datetime as _dt
    import logging as _logging

    from trader.objects import BarSize
    from trader.trading.strategy import StrategyContext

    bar_size = BarSize.Mins1
    if frame is not None and len(frame.index) >= 2:
        try:
            if (frame.index[1] - frame.index[0]) >= _dt.timedelta(days=1):
                bar_size = BarSize.Days1
        except TypeError:
            pass

    instance = cls()
    instance.install(StrategyContext(
        name='gauntlet',
        bar_size=bar_size,
        conids=[0],
        universe=None,
        historical_days_prior=0,
        paper_only=True,
        storage=None,  # type: ignore[arg-type]
        universe_accessor=None,  # type: ignore[arg-type]
        logger=_logging.getLogger('gauntlet'),
        class_name=cls.__name__,
        params={},
    ))
    if params:
        from trader.strategy.parameters import apply_param_overrides
        apply_param_overrides(instance, params)
    return instance


def _gauntlet_effective_params(cls, params: Optional[Dict[str, Any]]) -> Dict[str, Any]:
    """``params`` as the strategy will hold them: coerced to the class
    attribute types, the way a backtest override or a deployment's
    ``params:`` is. Raises ``ValueError`` for an unknown upper-case key, a
    value of the wrong type, an invalid ``SESSION_TZ`` — and for a session
    that cannot exist (see ``_gauntlet_session_spec``). Refused BEFORE any
    stage runs: a gauntlet run on a parameter that was silently dropped
    would record a verdict about a different deployment."""
    if not params:
        return {}
    from trader.strategy.parameters import apply_param_overrides
    applied = apply_param_overrides(_gauntlet_new_instance(cls), dict(params))
    _gauntlet_session_spec(cls, applied)
    return applied


# S2 and S3 learn nothing from a frame the strategy does not act on. Until
# 2026-11-14 every intraday frame they used started 09:30 UTC — 04:30 New York
# — so an opening-range or VWAP strategy saw no session bar, every array it
# computed was NaN, "unchanged under truncation" held because NaN equals NaN,
# and the battery ran clean by emitting nothing. A strategy whose breakout
# level was the whole day's high passed S2 (docs/AUDIT_2026-11-14.md B4.3).
# Two things follow, and both are needed: the frames are stamped with the
# strategy's own session, and a stage that examined nothing says so and FAILS.

_GAUNTLET_DEFAULT_SESSION = ('America/New_York', 9 * 60 + 30, 16 * 60)

_GAUNTLET_VACUITY_HINT = (
    'If the strategy trades another session, declare SESSION_TZ / RTH_OPEN_MIN '
    '/ RTH_CLOSE_MIN on the class; if it runs on daily bars, pass --bar-size.')


_GAUNTLET_SESSION_KEYS = ('SESSION_TZ', 'RTH_OPEN_MIN', 'RTH_CLOSE_MIN')


def _gauntlet_session_spec(cls, params: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    """The session the intraday frames are stamped with: the strategy's own
    ``SESSION_TZ`` / ``RTH_OPEN_MIN`` / ``RTH_CLOSE_MIN`` class attributes
    where it declares usable ones, else 09:30-16:00 America/New_York.

    An unusable declaration (unknown zone, open not before close) falls back
    to the default rather than raising here: the strategy reads the same
    attribute and fails on it in its own words, or ignores it and is then
    exercised on the default session.

    ``params`` (a deployment's effective ``params:``) override the class
    attribute key by key. A deployment that sets them trades THAT session,
    so that is the one the frames must carry: an ASX deployment of a class
    whose defaults are New York hours used to be tested on New York hours.
    A session ASKED FOR is never replaced by a fallback — if it cannot exist
    this raises ``ValueError``."""
    if params and any(key in params for key in _GAUNTLET_SESSION_KEYS):
        return _gauntlet_requested_session(cls, params)

    import zoneinfo

    tz, open_minute, close_minute = _GAUNTLET_DEFAULT_SESSION
    declared_tz = getattr(cls, 'SESSION_TZ', None)
    if isinstance(declared_tz, str) and declared_tz:
        try:
            zoneinfo.ZoneInfo(declared_tz)
            tz = declared_tz
        except Exception:                                 # noqa: BLE001
            pass

    def _minute(value: Any, default: int) -> int:
        usable = (isinstance(value, int) and not isinstance(value, bool)
                  and 0 <= value <= 24 * 60)
        return value if usable else default

    declared_open = _minute(getattr(cls, 'RTH_OPEN_MIN', None), open_minute)
    declared_close = _minute(getattr(cls, 'RTH_CLOSE_MIN', None), close_minute)
    if declared_open < declared_close:
        open_minute, close_minute = declared_open, declared_close
    return {'tz': tz, 'open_minute': open_minute, 'close_minute': close_minute}


def _gauntlet_requested_session(cls, params: Dict[str, Any]) -> Dict[str, Any]:
    """The session named by ``params`` over the class's own (then the
    default), validated strictly. See ``_gauntlet_session_spec``."""
    import zoneinfo

    fallback = _gauntlet_session_spec(cls)
    tz = params.get('SESSION_TZ', fallback['tz'])
    open_minute = params.get('RTH_OPEN_MIN', fallback['open_minute'])
    close_minute = params.get('RTH_CLOSE_MIN', fallback['close_minute'])

    def _problem() -> Optional[str]:
        if not isinstance(tz, str) or not tz:
            return f'SESSION_TZ {tz!r} is not a timezone name'
        try:
            zoneinfo.ZoneInfo(tz)
        except Exception:                                 # noqa: BLE001
            return f'SESSION_TZ {tz!r} is not a known IANA timezone'
        for name, value in (('RTH_OPEN_MIN', open_minute), ('RTH_CLOSE_MIN', close_minute)):
            if not isinstance(value, int) or isinstance(value, bool) or not 0 <= value <= 24 * 60:
                return f'{name} {value!r} is not a minute of the day (0-1440)'
        if open_minute >= close_minute:
            return (f'RTH_OPEN_MIN {open_minute} is not before RTH_CLOSE_MIN {close_minute} '
                    f'(a param left out takes the class value)')
        return None

    problem = _problem()
    if problem:
        raise ValueError(f'gauntlet params describe a session that cannot exist: {problem}')
    return {'tz': tz, 'open_minute': open_minute, 'close_minute': close_minute}


def _gauntlet_session_label(session: Dict[str, Any]) -> str:
    o, c = session['open_minute'], session['close_minute']
    return f"{session['tz']} {o // 60:02d}:{o % 60:02d}-{c // 60:02d}:{c % 60:02d}"


def _gauntlet_frame_families(bar_size: Optional[str]) -> tuple[bool, bool]:
    """``(intraday, daily)`` — which frame families a strategy of this bar
    size is run on. Unknown (None) means both: it costs time, never
    coverage, and the vacuity rules are judged over everything that ran."""
    if bar_size is None:
        return True, True
    from trader.objects import BarSize
    if bar_size not in BarSize.bar_sizes():
        raise ValueError(f'unknown bar size {bar_size!r} — expected one of: '
                         f'{", ".join(BarSize.bar_sizes())}')
    daily = BarSize.parse_str(bar_size) >= BarSize.Days1
    return (not daily, daily)


def _gauntlet_frames(session: Dict[str, Any], bar_size: Optional[str],
                     battery: bool) -> Dict[str, Any]:
    """Frames for S3 (``battery=True``) or S2. The original UTC-stamped
    frames always run; the session-stamped and daily families are added
    according to the bar size."""
    from trader.simulation import synthetic_markets as sm

    intraday, daily = _gauntlet_frame_families(bar_size)
    spec = dict(session_tz=session['tz'], open_minute=session['open_minute'],
                close_minute=session['close_minute'])
    if battery:
        frames = dict(sm.battery())
        if intraday:
            frames.update(sm.session_battery(**spec))
    else:
        frames = {'trending': sm.ohlcv_trending(), 'choppy': sm.ohlcv_choppy()}
        if intraday:
            frames.update({
                'session_trending': sm.session_trending(**spec),
                'session_choppy': sm.session_choppy(**spec),
                'session_extended': sm.session_extended(**spec),
            })
    if daily:
        frames.update(sm.daily_battery())
    return frames


def _gauntlet_lookahead_coverage(reports: Dict[str, Any]) -> Dict[str, Any]:
    """PURE. What S2 examined across its frames, and — when that is not
    enough to vouch for the strategy — why.

    ``reports`` maps frame name to its ``LookaheadReport``, or None where
    precompute returned empty state. ``vacuous`` is the reason S2 must not
    pass, or None:

    * no frame produced state — nothing was compared at all;
    * no array was both re-derived on a truncated frame and non-degenerate
      (all-NaN or constant) — every truncation "agreed" because there was
      nothing in the arrays to disagree about;
    * some array was all-NaN on EVERY frame — it was never computed, so the
      check is silent about it, and it is usually the one that matters (the
      opening range, not the close that sits beside it).

    An array that is constant but not NaN everywhere is reported
    (``constant_keys``) without failing: a mask that never fires on these
    frames is suspicious, a broadcast parameter is not, and the two cannot be
    told apart from here.
    """
    stateful = {name: r for name, r in reports.items() if r is not None}
    keys: List[str] = []
    uncheckable: List[str] = []
    for report in stateful.values():
        keys.extend(k for k in report.keys if k not in keys)
        uncheckable.extend(k for k in report.uncheckable if k not in uncheckable)

    exercised = [k for k in keys
                 if any(k in r.exercised for r in stateful.values())]
    never_computed = [k for k in keys
                      if all(r.keys[k].all_nan for r in stateful.values() if k in r.keys)]
    constant = [k for k in keys if k not in exercised and k not in never_computed]

    def _names(names: List[str]) -> str:
        return ', '.join(f'state[{n!r}]' for n in names)

    vacuous = None
    if not stateful:
        vacuous = 'precompute returned empty state on every frame'
    elif not keys:
        vacuous = (f'precompute state holds no 1-D array to compare '
                   f'(not comparable: {_names(uncheckable)})')
    elif not exercised:
        vacuous = (f'every state array was all-NaN, constant, or never re-derived '
                   f'on a truncated frame ({_names(keys)})')
    elif never_computed:
        vacuous = f'{_names(never_computed)} all-NaN on every frame'
    return {
        'exercised_keys': exercised,
        'unexercised_keys': never_computed,
        'constant_keys': constant,
        'uncheckable_keys': uncheckable,
        'vacuous': vacuous,
    }


def _gauntlet_check_lookahead(cls, bar_size: Optional[str] = None,
                              params: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    """S2: walk-forward consistency of ``precompute`` — the series is cut at
    the end AND at interior points (day boundaries, inside and after the
    opening range, mid-session, the close) and past values must not move —
    and of ``on_bar``, which must decide every bar alike with the bars after
    it hidden (on the frames of S3 too: a leak shows only where it signals).

    Not evaluable for on_prices-only strategies (they are never handed a bar
    ahead) — recorded as not_evaluable, which counts as pass-with-note. A
    strategy that HAS a precompute and gave the check nothing to examine is
    a different case and FAILS: see ``_gauntlet_lookahead_coverage``."""
    from trader.simulation.lookahead_check import (LookaheadDetected,
                                                   compare_on_bar,
                                                   interior_cut_points,
                                                   lookahead_report)
    from trader.trading.strategy import Strategy

    has_precompute = cls.precompute is not Strategy.precompute
    if not has_precompute and cls.on_bar is Strategy.on_bar:
        return {
            'status': 'not_evaluable',
            'note': 'on_prices-only strategy — precompute not implemented, '
                    'lookahead check is vacuous',
        }

    session = _gauntlet_session_spec(cls, params)
    frames = _gauntlet_frames(session, bar_size, battery=False)
    result: Dict[str, Any] = {'frames': list(frames), 'session': session,
                              'bar_size': bar_size}
    if params:
        result['params'] = dict(params)
    reports: Dict[str, Any] = {}
    for frame_name, frame in frames.items():
        instance = _gauntlet_new_instance(cls, frame, params)
        try:
            state = instance.precompute(frame)
        except Exception as ex:
            return {**result, 'status': 'fail', 'frame': frame_name,
                    'detail': f'precompute raised {type(ex).__name__}: {ex}'}
        if not state:
            reports[frame_name] = None
            continue
        try:
            reports[frame_name] = lookahead_report(
                instance, frame,
                cut_points=interior_cut_points(
                    frame.index, session_tz=session['tz'],
                    open_minute=session['open_minute'],
                    close_minute=session['close_minute']))
        except LookaheadDetected as ex:
            return {**result, 'status': 'fail', 'frame': frame_name, 'detail': str(ex)}
        except Exception as ex:
            return {**result, 'status': 'fail', 'frame': frame_name,
                    'detail': f'lookahead check raised {type(ex).__name__}: {ex}'}

    # on_bar on every other frame S3 walks it over, so that no signal S3 counts
    # goes unexamined.
    on_bar = [(r.on_bar_compared, r.on_bar_signals) for r in reports.values() if r is not None]
    for frame_name, frame in _gauntlet_frames(session, bar_size, battery=True).items():
        if reports.get(frame_name) is not None:
            continue
        instance = _gauntlet_new_instance(cls, frame, params)
        try:
            instance.precompute(frame)
        except Exception:                                 # noqa: BLE001
            continue    # S3 runs this frame too, and fails on it in its own words
        try:
            on_bar.append(compare_on_bar(instance, frame))
        except LookaheadDetected as ex:
            return {**result, 'status': 'fail', 'frame': frame_name, 'detail': str(ex)}
        except Exception as ex:
            return {**result, 'status': 'fail', 'frame': frame_name,
                    'detail': f'lookahead check raised {type(ex).__name__}: {ex}'}
    result['on_bar_bars'] = sum(bars for bars, _ in on_bar)
    result['on_bar_signals'] = sum(signals for _, signals in on_bar)

    coverage = _gauntlet_lookahead_coverage(reports)
    vacuous = coverage.pop('vacuous')
    result.update(coverage)
    result['truncations'] = {name: len(r.truncations)
                             for name, r in reports.items() if r is not None}
    if vacuous and has_precompute:
        return {**result, 'status': 'fail', 'vacuous': True,
                'detail': f'S2 compared nothing it can vouch for: {vacuous} '
                          f'({len(frames)} frames: {", ".join(frames)}; session '
                          f'{_gauntlet_session_label(session)}). A value that is '
                          f'never computed is unchanged by every truncation whether '
                          f'or not it leaks. {_GAUNTLET_VACUITY_HINT}'}

    note = (f'{len(coverage["exercised_keys"])} state arrays compared over '
            f'{sum(result["truncations"].values())} truncations of '
            f'{len(result["truncations"])} frames; on_bar asked with and without the '
            f'bars ahead on {result["on_bar_bars"]} bars ({result["on_bar_signals"]} signals)')
    if coverage['constant_keys']:
        note += ('; constant on every frame, so not exercised: '
                 + ', '.join(coverage['constant_keys']))
    return {**result, 'status': 'pass', 'note': note}


def _gauntlet_run_battery(cls, bar_size: Optional[str] = None,
                          params: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    """S3: run the strategy over every synthetic frame through the same
    dispatch the backtester uses (precompute once, then on_bar per index —
    the default on_bar falls back to on_prices over expanding windows).
    Any exception or malformed Signal fails the stage — and so does a
    battery in which the strategy never emitted a signal on ANY frame,
    because a run with no signals has shown nothing about its signals. The
    rule is over the whole battery: a strategy is free to be silent on any
    one frame."""
    import numpy as np

    from trader.objects import Action
    from trader.trading.strategy import Signal, Strategy

    fast_path = (cls.on_bar is not Strategy.on_bar
                 or cls.precompute is not Strategy.precompute)

    def _signal_problem(sig) -> Optional[str]:
        if not isinstance(sig, Signal):
            return f'returned {type(sig).__name__}, expected Signal or None'
        if sig.action not in (Action.BUY, Action.SELL):
            return f'malformed Signal: action {sig.action!r} not BUY/SELL'
        try:
            p = float(sig.probability)
        except (TypeError, ValueError):
            return f'malformed Signal: probability {sig.probability!r} is not a number'
        if p != p or not (0.0 <= p <= 1.0):
            return f'malformed Signal: probability {sig.probability!r} outside [0, 1]'
        return None

    def _run_frame(frame, every_bar: bool) -> Dict[str, Any]:
        n = len(frame)
        if every_bar:
            indices = range(n)
        else:
            # on_prices fallback is O(N²) — sample indices for cost, always
            # including the final bar.
            indices = sorted(set(np.linspace(0, n - 1, num=min(n, 40), dtype=int).tolist()))
        try:
            instance = _gauntlet_new_instance(cls, frame, params)
            state = instance.precompute(frame) or {}
            signals = 0
            for idx in indices:
                sig = instance.on_bar(frame, state, int(idx))
                if sig is None:
                    continue
                problem = _signal_problem(sig)
                if problem:
                    return {'status': 'fail', 'detail': f'bar {idx}: {problem}'}
                signals += 1
            return {'status': 'pass', 'signals': signals, 'bars': n}
        except Exception as ex:
            return {'status': 'fail', 'detail': f'{type(ex).__name__}: {ex}'}

    session = _gauntlet_session_spec(cls, params)
    frames = _gauntlet_frames(session, bar_size, battery=True)
    frames_result = {name: _run_frame(frame, fast_path) for name, frame in frames.items()}

    def _failed() -> bool:
        return any(r['status'] == 'fail' for r in frames_result.values())

    def _signals() -> int:
        return sum(r.get('signals', 0) for r in frames_result.values())

    if not fast_path and not _failed() and _signals() == 0:
        # Forty sampled bars per frame can miss every signal of a strategy
        # that fires on a crossing. Before calling it silent, walk every bar
        # — cheapest frame first, stopping at the first that signals.
        for name in sorted(frames, key=lambda k: len(frames[k])):
            frames_result[name] = {**_run_frame(frames[name], True), 'every_bar': True}
            if frames_result[name]['status'] == 'fail' or frames_result[name]['signals']:
                break

    result: Dict[str, Any] = {
        'status': 'pass',
        'frames': frames_result,
        'signals': _signals(),
        'session': session,
        'bar_size': bar_size,
    }
    if params:
        result['params'] = dict(params)
    if _failed():
        result['status'] = 'fail'
    elif result['signals'] == 0:
        result.update({
            'status': 'fail',
            'vacuous': True,
            'detail': f'S3 evaluated nothing: no signal on any of the {len(frames)} '
                      f'frames ({sum(len(f) for f in frames.values())} bars; session '
                      f'frames stamped {_gauntlet_session_label(session)}). A battery '
                      f'that never sees a signal cannot vouch for the signals this '
                      f'strategy will send. {_GAUNTLET_VACUITY_HINT}',
        })
    else:
        signalling = sum(1 for r in frames_result.values() if r.get('signals'))
        result['note'] = (f'{result["signals"]} signals; {signalling} of '
                          f'{len(frames)} frames signalled')
    return result


def _gauntlet_configuration(cls, params: Optional[Dict[str, Any]]) -> Dict[str, Any]:
    """Every parameter the strategy holds under ``params``: the class's own
    upper-case values with the overrides on top. A run that states a default
    in full and one that leaves it out are the same configuration. In JSON's
    terms, because that is how a stored run's parameters come back."""
    from trader.strategy.parameters import DEFAULT_SESSION_TZ

    held: Dict[str, Any] = {'SESSION_TZ': DEFAULT_SESSION_TZ}
    if cls is not None:
        held.update({k: getattr(cls, k) for k in dir(cls) if k.isupper()})
    held.update({k: v for k, v in (params or {}).items() if not k.startswith('_')})
    return json.loads(json.dumps(held, default=str))


def _gauntlet_matching_run(store, code_hash: str, class_name: str, cls,
                           params: Optional[Dict[str, Any]],
                           bar_size: Optional[str]) -> Tuple[Optional[Dict[str, Any]], str]:
    """``(run, '')`` for the newest stored run of the configuration this
    gauntlet run is about, or ``(None, why)``.

    The configuration is the class, the exact source, every parameter, the
    bar size when one was given, and the execution a deployment gets: the
    executor's (``--live-semantics``). S4 and S5 used to take the last run
    saved for the source, whatever its parameters: after a sweep that is the
    grid cell that happened to finish last, and a losing configuration passed
    on another one's Sharpe (docs/AUDIT_2026-12-22.md, RESEARCH-2).
    """
    rows = store.db.execute(
        "SELECT id, params, bar_size, conids FROM backtest_runs "
        "WHERE code_hash = ? AND class_name = ? ORDER BY created_at DESC, id DESC",
        [code_hash, class_name], fetch='all') or []
    if not rows:
        return None, 'no backtest run recorded for this code_hash'

    wanted = _gauntlet_configuration(cls, params)
    other_params = other_bar = other_execution = 0
    matching: List[Dict[str, Any]] = []
    for run_id, stored, run_bar_size, conids in rows:
        try:
            run_params = json.loads(stored or '{}')
        except ValueError:
            run_params = None
        if not isinstance(run_params, dict) or _gauntlet_configuration(cls, run_params) != wanted:
            other_params += 1
        elif bar_size and run_bar_size != bar_size:
            other_bar += 1
        elif run_params.get('_execution_mode') not in ('live', 'pyramid_fixed'):
            other_execution += 1
        else:
            matching.append({'run_id': run_id, 'bar_size': run_bar_size,
                             'conids': json.loads(conids or '[]'),
                             'execution_mode': run_params['_execution_mode']})

    # A deployment is single-lot unless it says otherwise.
    single_lot = [run for run in matching if run['execution_mode'] == 'live']
    matching = single_lot or matching
    sizes = sorted({run['bar_size'] for run in matching})
    if len(sizes) > 1:
        return None, (f'runs of this configuration are stored at {" and ".join(sizes)}: '
                      f'say which one is deployed with --bar-size')
    if matching:
        return matching[0], ''
    left_out = [text for count, text in (
        (other_params, f'{other_params} with other parameters'),
        (other_bar, f'{other_bar} at another bar size'),
        (other_execution, f'{other_execution} not run under --live-semantics')) if count]
    return None, (f'no stored run of this configuration; {len(rows)} run(s) of this source: '
                  f'{", ".join(left_out)}. Backtest it with --live-semantics and the '
                  f'parameters to be deployed, then run the gauntlet again')


def _gauntlet_check_psr(code_hash: str, duckdb_path: str,
                        min_psr: Optional[float], class_name: str, cls=None,
                        params: Optional[Dict[str, Any]] = None,
                        bar_size: Optional[str] = None) -> Dict[str, Any]:
    """S4: PSR of the newest backtest run of this exact configuration
    (``_gauntlet_matching_run``). Record-only unless ``min_psr`` is given;
    with it, a PSR that cannot be computed fails."""
    from types import SimpleNamespace

    from trader.data.backtest_store import BacktestStore

    result: Dict[str, Any] = {'min_psr': min_psr}
    unknown = 'fail' if min_psr is not None else 'not_evaluated'
    try:
        store = BacktestStore(duckdb_path)
        run, why = _gauntlet_matching_run(store, code_hash, class_name, cls, params, bar_size)
        row = store.db.execute(
            "SELECT trades_json, equity_curve_json, bar_size FROM backtest_runs WHERE id = ?",
            [run['run_id']], fetch='one') if run else None
    except Exception as ex:
        result.update({
            'status': unknown,
            'note': f'backtest store unavailable: {type(ex).__name__}: {ex}',
        })
        return result

    if not run or not row:
        result.update({'status': unknown, 'note': why})
        return result

    record = SimpleNamespace(trades_json=row[0], equity_curve_json=row[1], bar_size=row[2])
    stats, reason = _compute_bt_stats(record)
    result.update(run)
    if stats.psr is None:
        result.update({
            'status': unknown,
            'note': reason or 'PSR not computable from the stored run',
        })
        return result

    result['psr'] = stats.psr
    if min_psr is None:
        result.update({'status': 'pass', 'note': 'record-only (no --min-psr)'})
    elif stats.psr >= min_psr:
        result['status'] = 'pass'
    else:
        result.update({
            'status': 'fail',
            'note': f'PSR {stats.psr:.4f} < required {min_psr:.4f}',
        })
    return result


def _gauntlet_check_dsr(code_hash: str, duckdb_path: str,
                        min_dsr: Optional[float], class_name: str, cls=None,
                        params: Optional[Dict[str, Any]] = None,
                        bar_size: Optional[str] = None) -> Dict[str, Any]:
    """S5: DEFLATED Sharpe - PSR re-benchmarked against the search that found it.

    PSR is not a gate and this stage exists because of it. Measured 2026-07-28
    across thirteen sweeps, PSR scored >= 0.96 on EVERY ONE - including families
    whose Probability of Backtest Overfitting was 70% and 90%. A statistic that
    has never rejected anything is not protecting anything, and
    `--min-psr` was the only statistical condition standing between a strategy
    and real money.

    The difference is that PSR asks "is this better than nothing?" while DSR
    asks "is this better than the best of N coin flips?" - where N is every
    evaluation this strategy's source has ever had. That count is the honest
    one: you do not un-search a configuration by running another sweep.

    Fails CLOSED when a threshold is set. A strategy whose trial history cannot
    be read is a strategy whose deflation cannot be computed, and admitting it
    would reproduce exactly the hole this stage closes.

    The Sharpe judged is that of the newest run of this exact configuration
    (``_gauntlet_matching_run``); the trials it is deflated by are every run
    of the class.
    """
    import math
    from types import SimpleNamespace

    import numpy as np

    from trader.data.backtest_store import BacktestStore
    from trader.simulation.selection_bias import (deflated_sharpe,
                                                  infer_periods_per_year)

    result: Dict[str, Any] = {'min_dsr': min_dsr}
    try:
        store = BacktestStore(duckdb_path)
        run, why = _gauntlet_matching_run(store, code_hash, class_name, cls, params, bar_size)
        row = store.db.execute(
            "SELECT equity_curve_json, bar_size FROM backtest_runs WHERE id = ?",
            [run['run_id']], fetch='one') if run else None
    except Exception as ex:                               # noqa: BLE001
        result.update({'status': 'fail' if min_dsr is not None else 'not_evaluated',
                       'note': f'backtest store unavailable: {ex}'})
        return result
    if not run or not row:
        result.update({'status': 'fail' if min_dsr is not None else 'not_evaluated',
                       'note': why})
        return result

    result.update(run)
    curve_json, run_bar_size = row
    # The trial family is EVERY run of this strategy class, not just this
    # sweep. Under-counting N makes the deflation too kind, which is the
    # failure mode this stage exists to prevent.
    try:
        trials = store.db.execute(
            "SELECT sharpe_ratio FROM backtest_runs WHERE class_name = ? "
            "AND sharpe_ratio IS NOT NULL", [class_name], fetch='all') or []
    except Exception:                                     # noqa: BLE001
        trials = []
    sharpes = [r[0] for r in trials
               if r[0] is not None and math.isfinite(r[0])]
    result['n_trials'] = len(sharpes)

    if not curve_json or not sharpes:
        result.update({'status': 'fail' if min_dsr is not None else 'not_evaluated',
                       'note': 'no equity curve or no trial history to deflate '
                               'against'})
        return result
    try:
        pts = json.loads(curve_json)
        vals = np.array([float(p['value']) for p in pts], dtype=float)
        if len(vals) < 4:
            raise ValueError('curve too short')
        rets = np.diff(vals) / vals[:-1]
        # Inferred from the curve, not the bar size: the blob is decimated to
        # daily on write, so a 1-min run's bar-size factor would de-annualise
        # by ~19.7x too much and make DSR far too generous.
        ppy = (infer_periods_per_year([p['timestamp'] for p in pts])
               or _bars_per_year_for(run_bar_size))
        dsr = deflated_sharpe(rets, sharpes, bars_per_year=ppy)
    except Exception as ex:                               # noqa: BLE001
        result.update({'status': 'fail' if min_dsr is not None else 'not_evaluated',
                       'note': f'DSR not computable: {ex}'})
        return result
    if dsr is None:
        result.update({'status': 'fail' if min_dsr is not None else 'not_evaluated',
                       'note': 'DSR not computable from the stored run'})
        return result

    result['dsr'] = dsr
    if min_dsr is None:
        result.update({'status': 'pass',
                       'note': f'record-only (no --min-dsr); DSR {dsr:.4f} '
                               f'deflated for {len(sharpes)} trials'})
    elif dsr >= min_dsr:
        result['status'] = 'pass'
    else:
        result.update({'status': 'fail',
                       'note': f'DSR {dsr:.4f} < required {min_dsr:.4f} '
                               f'(deflated for {len(sharpes)} trials)'})
    return result


def _gauntlet_run(module_file: Path, class_name: str, duckdb_path: str,
                  min_psr: Optional[float] = None,
                  min_dsr: Optional[float] = None,
                  bar_size: Optional[str] = None,
                  params: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    """Run all gauntlet stages against ``module_file`` and return
    ``{'code_hash', 'verdict', 'checks', 'params'}``. Does not persist — the
    caller records the result.

    ``bar_size`` (e.g. ``'1 min'``, ``'1 day'``) selects the frames S2/S3
    run on; None runs both the intraday-session and the daily families.

    ``params`` is a deployment's ``params:`` mapping. S2 and S3 then build
    the strategy with them and stamp their frames with the session they name
    (``_gauntlet_session_spec``); the effective (coerced) values come back as
    ``params`` and inside the s2/s3 checks. A parameter the class does not
    have, or a session that cannot exist, raises ``ValueError`` before either
    stage runs. None / empty: the class defaults, as always."""
    from trader.data.backtest_store import compute_strategy_hash

    _gauntlet_frame_families(bar_size)      # an unknown bar size refuses here
    code_hash = compute_strategy_hash(str(module_file))
    if not code_hash:
        raise ValueError(
            f'cannot hash strategy source {module_file} — file unreadable'
        )
    source = module_file.read_text()

    checks: Dict[str, Any] = {}
    checks['s1_imports'] = _gauntlet_scan_imports(source)
    # As given until the class has been imported and they can be coerced.
    effective: Dict[str, Any] = dict(params or {})
    cls = None

    if checks['s1_imports']['status'] != 'pass':
        skipped = {
            'status': 'not_evaluated',
            'note': 'skipped: S1 denied imports — refusing to import the module',
        }
        checks['s2_lookahead'] = dict(skipped)
        checks['s3_battery'] = dict(skipped)
    else:
        cls, err = _gauntlet_load_class(module_file, class_name, code_hash)
        if err:
            checks['s2_lookahead'] = {'status': 'fail', 'detail': err}
            checks['s3_battery'] = {'status': 'fail', 'detail': err}
        else:
            effective = _gauntlet_effective_params(cls, params)
            checks['s2_lookahead'] = _gauntlet_check_lookahead(cls, bar_size, effective or None)
            checks['s3_battery'] = _gauntlet_run_battery(cls, bar_size, effective or None)

    checks['s4_psr'] = _gauntlet_check_psr(code_hash, duckdb_path, min_psr, class_name, cls,
                                           effective, bar_size)
    checks['s5_dsr'] = _gauntlet_check_dsr(code_hash, duckdb_path, min_dsr, class_name, cls,
                                           effective, bar_size)

    # Every stage that can FAIL must be able to fail the verdict. Adding a
    # stage to `checks` without adding it here produces the worst possible
    # gate: one that prints "fail" in its own row and PASS overall. Hit
    # immediately on adding s5 - the DSR row read `fail` while the verdict read
    # `PASS`, which is precisely the shape of the ty gate reporting OK on a run
    # where the type checker never executed.
    _CAN_FAIL_VERDICT = ('s1_imports', 's2_lookahead', 's3_battery',
                         's4_psr', 's5_dsr')
    unknown = set(checks) - set(_CAN_FAIL_VERDICT)
    if unknown:
        raise AssertionError(
            f'gauntlet stage(s) {sorted(unknown)} are computed but cannot '
            f'affect the verdict; add them to _CAN_FAIL_VERDICT')
    passed = (
        checks['s1_imports']['status'] == 'pass'
        and checks['s3_battery']['status'] == 'pass'
        and checks['s2_lookahead']['status'] in ('pass', 'not_evaluable')
        and all(checks[k]['status'] != 'fail' for k in _CAN_FAIL_VERDICT)
    )
    # The verdict above is the gate and is untouched. The statistical stages
    # are record-only by default, so a PASS can carry DSR 0.09 — the edge
    # assessment says so explicitly instead of letting PASS imply an edge.
    from trader.data.gauntlet_store import assess_statistical_edge
    edge = assess_statistical_edge(checks)
    return {
        'code_hash': code_hash,
        'verdict': 'PASS' if passed else 'FAIL',
        'checks': checks,
        'edge_credible': edge['edge_credible'],
        'warnings': edge['warnings'],
        'params': effective,
    }


def _gauntlet_edge_for(module_file: Path, class_name: str) -> Optional[Dict[str, Any]]:
    """Statistical-edge assessment of the PASS record that authorizes
    ``module_file``'s CURRENT hash for ``class_name``.

    Returns ``{'edge_credible', 'warnings', 'run_id'}``, or None when there
    is no such PASS (the refusal path already reports that). Never raises:
    a store error is returned as an unknown edge with the error as the
    warning, because this only ever ADDS a warning to a path that has
    already been allowed — it must not turn into a second gate."""
    from trader.data.backtest_store import compute_strategy_hash
    from trader.data.gauntlet_store import GauntletStore
    try:
        code_hash = compute_strategy_hash(str(module_file))
        duckdb_path = _gauntlet_db_path()
        if not code_hash or not duckdb_path:
            return None
        rec = GauntletStore(duckdb_path).latest_pass_for_hash(code_hash, class_name)
    except Exception as ex:                               # noqa: BLE001
        return {'edge_credible': None, 'run_id': None,
                'warnings': [f'could not read the gauntlet record to assess the '
                             f'statistical edge: {type(ex).__name__}: {ex}']}
    if rec is None:
        return None
    return _assess_gauntlet_record(rec)


def _assess_gauntlet_record(rec) -> Dict[str, Any]:
    from trader.data.gauntlet_store import assess_statistical_edge
    edge = assess_statistical_edge(rec.checks)
    edge['run_id'] = rec.id
    return edge


def _gauntlet_edge_suffix(edge: Optional[Dict[str, Any]]) -> str:
    """Print the edge warnings (yellow, console → stderr in --json mode) and
    return a short suffix for the final status message so JSON consumers
    see it too. Empty when the edge is credible or there is no record."""
    if not edge or edge.get('edge_credible') is True:
        return ''
    run = f" (gauntlet #{edge['run_id']})" if edge.get('run_id') is not None else ''
    if edge.get('edge_credible') is False:
        console.print(f'[bold yellow]WARNING: gauntlet PASS{escape(str(run))} has NO statistically '
                      f'credible edge (edge_credible: false)[/bold yellow]')
        label = 'edge_credible: false'
    else:
        console.print(f'[yellow]WARNING: gauntlet PASS{escape(str(run))} carries no statistical '
                      f'evidence of an edge (edge_credible: null)[/yellow]')
        label = 'edge_credible: null'
    for w in edge.get('warnings') or []:
        console.print(f'[yellow]  - {escape(str(w))}[/yellow]')
    return f' — WARNING: {label}: ' + ' | '.join(str(w) for w in edge.get('warnings') or [])


def _gauntlet_pass_refusal(module_file: Path, class_name: str,
                           display_module: str) -> Optional[str]:
    """None when the file's current hash has a PASS gauntlet record; else
    the refusal message (which names the exact command to run). Any failure
    to *verify* the gate refuses too — no hash, no live."""
    from trader.data.backtest_store import compute_strategy_hash
    from trader.data.gauntlet_store import GauntletStore

    code_hash = compute_strategy_hash(str(module_file))
    if not code_hash:
        return f'cannot hash strategy source {module_file} (file unreadable)'

    duckdb_path = _gauntlet_db_path()
    if not duckdb_path:
        return ('gauntlet store unavailable (duckdb_path not configured) — '
                'no hash, no live')
    try:
        # Keyed on (hash, class): a PASS authorizes only the exact class it
        # was run against, so a second untested class in the same file does
        # not inherit the verdict.
        if GauntletStore(duckdb_path).has_pass(code_hash, class_name):
            return None
    except Exception as ex:
        return (f'gauntlet store error ({type(ex).__name__}: {ex}) — '
                f'no hash, no live')

    return (f'no PASS gauntlet record for {display_module} '
            f'(source hash {code_hash[:12]}…). Run: '
            f'mmr strategies gauntlet {display_module} --class {class_name}')


def _gauntlet_enable_refusal(name: str) -> Optional[str]:
    """Gate for `strategies enable`: the named strategy's current source
    hash must hold a PASS gauntlet record. Returns the refusal message or
    None. Anything unverifiable (missing YAML entry, missing module file)
    refuses — enabling a strategy we can't hash is exactly the hole the
    gauntlet closes."""
    import yaml

    config_path = _strategy_config_path()
    if not config_path.exists():
        return (f'enable refused: no strategy_runtime.yaml at {config_path} — '
                f'cannot verify gauntlet status for {name!r}')
    with open(config_path, 'r') as f:
        config = yaml.safe_load(f) or {}
    entry = next(
        (s for s in config.get('strategies', []) if s.get('name') == name), None)
    if entry is None:
        return (f'enable refused: strategy {name!r} not found in {config_path} — '
                f'cannot verify gauntlet status')

    module_path = entry.get('module') or f'strategies/{name}.py'
    class_name = entry.get('class_name') or ''.join(
        word.capitalize() for word in name.split('_'))
    resolved = Path(_resolve_strategy_path(module_path))
    if not resolved.exists():
        return f'enable refused: strategy module not found: {module_path}'

    refusal = _gauntlet_pass_refusal(resolved, class_name, module_path)
    if not refusal:
        return None

    # Scope the REQUIREMENT to strategies that can actually place orders.
    # A signal-only strategy (auto_execute:false) cannot trade, so a missing
    # PASS is advisory friction with no safety benefit — enable it, but emit
    # the gauntlet status as a warning so it's still visible.
    if not bool(entry.get('auto_execute', False)):
        print_status(f'gauntlet advisory (auto_execute:false, cannot place '
                     f'orders): {refusal}', success=False)
        return None

    return f'enable refused: {refusal}'


def _gauntlet_edge_for_name(name: str) -> Optional[Dict[str, Any]]:
    return _gauntlet_edges_for_names([name])[name]


def _gauntlet_edges_for_names(names: List[str], strategies=None) -> Dict[str, Optional[Dict[str, Any]]]:
    """Read the roster and its PASS records once per listing. Never cache a grant."""
    import yaml
    from trader.data.backtest_store import compute_strategy_hash
    from trader.data.gauntlet_store import GauntletStore

    def unknown(message):
        return {'edge_credible': None, 'run_id': None, 'warnings': [message]}

    edges: Dict[str, Optional[Dict[str, Any]]] = dict.fromkeys(names)
    try:
        if strategies is None:
            config_path = _strategy_config_path()
            if not config_path.exists():
                return edges
            with open(config_path, 'r') as f:
                strategies = (yaml.safe_load(f) or {}).get('strategies', [])
        entries = {}
        for entry in strategies:
            entries.setdefault(entry.get('name'), entry)
    except Exception as ex:
        return {n: unknown(f'could not resolve {n!r} to assess its gauntlet edge: {type(ex).__name__}: {ex}')
                for n in names}

    keys = {}
    hashes = {}
    for name in edges:
        entry = entries.get(name)
        if entry is None:
            continue
        try:
            path = Path(_resolve_strategy_path(entry.get('module') or f'strategies/{name}.py'))
            if not path.exists():
                continue
            if path not in hashes:
                hashes[path] = compute_strategy_hash(str(path))
            if hashes[path]:
                class_name = entry.get('class_name') or ''.join(word.capitalize() for word in name.split('_'))
                if not isinstance(class_name, str):
                    raise ValueError('class_name must be a string')
                keys[name] = (hashes[path], class_name)
        except Exception as ex:
            edges[name] = unknown(f'could not resolve {name!r} to assess its gauntlet edge: {type(ex).__name__}: {ex}')
    if not keys:
        return edges
    try:
        duckdb_path = _gauntlet_db_path()
        if not duckdb_path:
            return edges
        records = GauntletStore(duckdb_path, report=True).latest_passes_for_hashes(list(keys.values()))
    except Exception as ex:
        for name in keys:
            edges[name] = unknown(f'could not read the gauntlet record to assess the statistical edge: '
                                  f'{type(ex).__name__}: {ex}')
        return edges
    for name, key in keys.items():
        if key in records:
            edges[name] = _assess_gauntlet_record(records[key])
    return edges


def _handle_strategies_gauntlet(args: argparse.Namespace):
    """Run the gauntlet stages, persist the verdict keyed by source hash,
    and render the per-stage results."""
    from trader.data.gauntlet_store import GauntletRecord, GauntletStore

    resolved = Path(_resolve_strategy_path(args.module_path))
    if not resolved.exists():
        print_status(f'strategy module not found: {args.module_path}', success=False)
        return

    duckdb_path = _gauntlet_db_path()
    if not duckdb_path:
        print_status('duckdb_path not configured — cannot record gauntlet runs',
                     success=False)
        return

    try:
        # The backtest's own parsing: --params JSON merged with --param K=V.
        params = _parse_backtest_param_args(getattr(args, 'params', None),
                                            getattr(args, 'param', None) or [])
        result = _gauntlet_run(resolved, args.class_name, duckdb_path,
                               min_psr=getattr(args, 'min_psr', None),
                               min_dsr=getattr(args, 'min_dsr', None),
                               bar_size=getattr(args, 'bar_size', None),
                               params=params or None)
    except ValueError as ex:
        print_status(str(ex), success=False)
        return

    notes = list(result.get('warnings') or [])
    if result.get('params'):
        notes.insert(0, 'params: ' + json.dumps(result['params'], sort_keys=True, default=str))
    store = GauntletStore(duckdb_path)
    run_id = store.record(GauntletRecord(
        strategy_name=getattr(args, 'name', None) or args.class_name,
        module_path=str(resolved),
        class_name=args.class_name,
        code_hash=result['code_hash'],
        verdict=result['verdict'],
        checks=result['checks'],
        notes='; '.join(notes),
    ))

    if _json_mode:
        print(_json_dumps({
            'data': {
                'run_id': run_id,
                'verdict': result['verdict'],
                'edge_credible': result.get('edge_credible'),
                'warnings': result.get('warnings') or [],
                'code_hash': result['code_hash'],
                'params': result.get('params') or {},
                'checks': result['checks'],
            },
            'title': 'Strategy Gauntlet',
        }))
        return

    from rich.table import Table as _RTable
    tbl = _RTable(title=f'Gauntlet #{run_id} — {args.class_name} '
                        f'({result["code_hash"][:12]}…)')
    tbl.add_column('stage', style='bold', no_wrap=True)
    tbl.add_column('status', no_wrap=True)
    tbl.add_column('detail', overflow='fold')
    _status_style = {
        'pass': '[green]pass[/green]',
        'fail': '[red]fail[/red]',
        'not_evaluable': '[yellow]not_evaluable[/yellow]',
        'not_evaluated': '[yellow]not_evaluated[/yellow]',
    }
    below_stages = {w.split(':', 1)[0] for w in (result.get('warnings') or [])
                    if w.startswith(('s4_psr:', 's5_dsr:'))}
    for stage, check in result['checks'].items():
        status = check.get('status', '?')
        detail_parts = []
        for key in ('detail', 'note'):
            if check.get(key):
                detail_parts.append(str(check[key]))
        if stage == 's1_imports':
            for d in check.get('denied', []):
                detail_parts.append(f"denied: {d['module']} (line {d['line']})")
            for w in check.get('warnings', []):
                detail_parts.append(f"unknown import: {w['module']} (line {w['line']})")
        if stage == 's3_battery' and 'frames' in check:
            for fname, fres in check['frames'].items():
                if fres.get('status') == 'fail':
                    detail_parts.append(f"{fname}: {fres.get('detail', '')}")
        if stage == 's4_psr' and check.get('psr') is not None:
            detail_parts.append(f"psr={check['psr']:.4f}")
        if check.get('run_id') is not None:
            detail_parts.append(f"run #{check['run_id']}: conIds {check.get('conids')}, "
                                f"{check.get('bar_size')}, {check.get('execution_mode')}")
        status_cell = _status_style.get(status, escape(str(status)))
        if stage in below_stages and status == 'pass':
            # record-only stage that computed a value under its bar: the row
            # must not read as a clean green pass.
            status_cell = '[yellow]pass (record-only, below bar)[/yellow]'
        tbl.add_row(_cell(stage), status_cell, _cell('; '.join(detail_parts) or '—'))
    console.print(tbl)
    if result.get('params'):
        session = (result['checks'].get('s3_battery') or {}).get('session')
        console.print('[dim]run with params: '
                      + escape(json.dumps(result['params'], sort_keys=True, default=str))
                      + (f' — session frames {escape(_gauntlet_session_label(session))}'
                         if session else '') + '[/dim]')
    edge_credible = result.get('edge_credible')
    warnings = result.get('warnings') or []
    if warnings:
        from rich.panel import Panel as _RPanel
        head = ('Statistical edge NOT credible (edge_credible: false)'
                if edge_credible is False else
                'Statistical edge not evaluated (edge_credible: null)')
        body = '\n'.join(f'- {escape(str(w))}' for w in warnings)
        console.print(_RPanel(body, title=f'[bold yellow]{head}[/bold yellow]',
                              border_style='yellow', expand=False))
    if result['verdict'] == 'PASS':
        if edge_credible is True:
            print_status(f'Gauntlet PASS — hash {result["code_hash"][:12]}… may now be '
                         f'deployed/enabled')
        else:
            console.print(
                f'[bold yellow]Gauntlet PASS (safety stages only) — hash '
                f'{escape(str(result["code_hash"][:12]))}… may now be deployed/enabled, but '
                f'it has {"NO credible" if edge_credible is False else "no evaluated"} '
                f'statistical edge[/bold yellow]')
    else:
        print_status('Gauntlet FAIL — this source hash cannot be deployed or enabled',
                     success=False)


def _strategy_config_path():
    """Use the same deployment file as the selected runtime configuration."""
    from trader.container import Container
    configured = Container.instance().config().get('strategy_config_file')
    return Path(configured or '~/.config/mmr/strategy_runtime.yaml').expanduser()


def _strategy_file_with_its_comments(text: str, config: dict) -> Optional[str]:
    """``text`` changed to say ``config`` in the entries that differ and nowhere else.

    `strategies deploy` wrote the whole file from the parsed document, and every
    comment in it was gone: what each strategy is for, and why another is not
    there. An entry that did not change keeps its lines, a new one is added at the
    end, one that is removed takes its own lines with it. None when that cannot be
    done, or when the text made this way does not read as exactly ``config``.
    """
    import yaml
    try:
        old = yaml.safe_load(text)
        root = yaml.compose(text)
        listed = next(value for key, value in root.value if key.value == 'strategies')
        entries, wanted = old['strategies'], {entry['name']: entry for entry in config['strategies']}
        if listed.flow_style or not entries or len(wanted) != len(config['strategies']):
            return None
        lines = text.splitlines(keepends=True)
        if not lines[-1].endswith('\n'):
            lines[-1] += '\n'
        indent = ' ' * (listed.value[0].start_mark.column - 2)

        def drawn(entry) -> list:
            dumped = yaml.safe_dump([entry], default_flow_style=False, sort_keys=False)
            return [indent + line for line in dumped.splitlines(keepends=True)]

        made, at, last = [], 0, 0
        for entry, node in zip(entries, listed.value):
            begins, ends = node.start_mark.line, node.end_mark.line
            while not lines[ends - 1].strip() or lines[ends - 1].lstrip().startswith('#'):
                ends -= 1                      # what follows an entry is not part of it
            made += lines[at:begins]
            kept = wanted.pop(entry['name'], None)
            if kept is not None:
                made += lines[begins:ends] if kept == entry else drawn(kept)
                last = len(made)
            elif len(made) > last and not made[-1].strip():
                made.pop()                     # the empty line above it goes with it
            at = ends
        added = [line for entry in config['strategies'] if entry['name'] in wanted for line in ['\n', *drawn(entry)]]
        made += lines[at:]
        result = ''.join(made[:last] + added + made[last:])
        return result if last and yaml.safe_load(result) == config else None
    except Exception as ex:
        logging.debug('strategy_runtime.yaml: its comments could not be kept (%s: %s)', type(ex).__name__, ex)
        return None


def _write_strategy_config(config_path, config):
    """Readers see a complete old or new generation, never half a YAML file."""
    import os
    import tempfile
    import yaml
    temporary = None
    kept = _strategy_file_with_its_comments(config_path.read_text(), config) if config_path.exists() else None
    try:
        with tempfile.NamedTemporaryFile(mode='w', dir=config_path.parent,
                                         prefix='.strategy-', suffix='.yaml', delete=False) as file:
            temporary = file.name
            if kept is None:
                yaml.safe_dump(config, file, default_flow_style=False, sort_keys=False)
            else:
                file.write(kept)
            file.flush()
            os.fsync(file.fileno())
        os.replace(temporary, config_path)
        temporary = None
    finally:
        if temporary is not None:
            os.unlink(temporary)


def _say_refused_entry(name, reason) -> None:
    """One entry of strategy_runtime.yaml the runtime refused while it applied
    the rest: a warning, not this command's failure. With ``--json`` it goes to
    stderr, so that stdout stays the one document the command answers with."""
    line = (f'Warning: strategy_runtime.yaml entry {name} is REFUSED by the runtime ({reason}); '
            f'its deployment is retired and every other entry was applied')
    if _json_mode:
        print(line, file=sys.stderr)
    else:
        _print_words(line, 'yellow')


def _ack_strategy_config(mmr, name, present, expected=None, source_hash=None):
    if mmr is None:
        print_status(f'Configuration saved for {name}; runtime application pending', success=False)
        return False
    try:
        result = mmr.reload_strategies()
        if not result.is_success():
            raise RuntimeError(result.error)
        # A successful reload can name entries the runtime REFUSED while it
        # applied the rest (owner decision 22). This acknowledgment judges its
        # own entry: another entry's refusal is said and does not make this
        # one unconfirmed; its own is the failure, with the runtime's reason.
        from trader.trading.strategy import not_loaded_in, refused_entries_in
        refused = refused_entries_in(getattr(result, 'warnings', None))
        for other, reason in refused.items():
            if other != name:
                _say_refused_entry(other, reason)
        if name in refused:
            raise RuntimeError(f'the runtime REFUSED the entry and retired its deployment: {refused[name]}')
        strategies = result.obj
        if not isinstance(strategies, list):
            raise RuntimeError('runtime did not return an applied deployment snapshot')
        deployed = next((s for s in strategies if s.name == name), None)
        if present:
            not_loaded = not_loaded_in(getattr(result, 'warnings', None))
            if deployed is None and name in not_loaded:
                raise RuntimeError(f'the strategy did not load and is not running: {not_loaded[name]}')
            if deployed is None or not getattr(deployed, 'deployment_generation', ''):
                raise RuntimeError('runtime did not acknowledge a loaded generation')
            if expected is not None:
                from trader.objects import BarSize
                fields = dict(class_name=expected['class_name'],
                              bar_size=BarSize.parse_str(expected['bar_size']),
                              conids=expected.get('conids', []),
                              universe=expected.get('universe'),
                              historical_days_prior=expected['historical_days_prior'],
                              auto_execute=expected.get('auto_execute', False),
                              paper_only=expected.get('paper_only', False),
                              requested_params=expected.get('params', {}),
                              source_hash=source_hash)
                mismatched = [key for key, value in fields.items()
                              if getattr(deployed, key, None) != value]
                if mismatched:
                    raise RuntimeError(f'applied deployment differs in {", ".join(mismatched)}')
                if not getattr(deployed, 'effective_config_hash', ''):
                    raise RuntimeError('runtime did not report its effective configuration hash')
        elif deployed is not None:
            raise RuntimeError('runtime still reports the removed deployment')
        return True
    except Exception as ex:
        print_status(f'Configuration saved for {name}, but runtime application is unconfirmed: {ex}', success=False)
        return False


def _say_what_it_still_holds(mmr: Any, name: str) -> None:
    """Switched off or removed, a strategy sells nothing by that alone, and the
    command said nothing of the shares it had. A report: it never fails."""
    if _json_mode or mmr is None:
        return
    try:
        for row in mmr.strategy_holdings():
            quantity = float(row.get('quantity') or 0)
            if row.get('strategy') != name or not quantity:
                continue
            stop = row.get('protective_order_id')
            _print_words(f'It still holds {figure_in_full(quantity)} of conId {row["conid"]}: '
                         + (f'its protective stop (order {stop}) stays' if stop else 'it has NO protective stop')
                         + ', and so does a timed exit if it has one. `mmr close` with the ticker sells them now.', 'yellow')
    except Exception as ex:
        logging.debug('what %s still holds could not be read: %s', name, ex)


def universe_an_instrument_is_registered_in(definition: Any) -> str:
    """The universe an instrument is registered in when a strategy is deployed on
    it or its bars are downloaded. The nightly refresh of `downloads` asks a vendor of US listings: one ASX
    stock in it made the whole job fail, every night. `asx` is what the template's
    ASX jobs refresh; no job touches `strategies`."""
    if str(getattr(definition, 'currency', '') or '') == 'USD':
        return 'downloads'
    venue = str(getattr(definition, 'primaryExchange', '') or getattr(definition, 'exchange', '') or '')
    return 'asx' if venue == 'ASX' else 'strategies'


def _handle_strategy_deploy(args: argparse.Namespace, mmr=None):
    """Deploy a strategy to strategy_runtime.yaml.

    Writes to ``~/.config/mmr/strategy_runtime.yaml`` (the runtime's actual
    config path inside the container). Writing to ``config_defaults/strategy_runtime.yaml``
    in the project tree is a no-op — that's only the bundled default
    template, copied to the real config dir once at first run.
    """
    import yaml

    name = args.name
    config_path = _strategy_config_path()

    if not config_path.exists():
        config_path.parent.mkdir(parents=True, exist_ok=True)
        config = {'strategies': []}
    else:
        with open(config_path, 'r') as f:
            # safe_load refuses Python-object tags — YAML-injection hardening.
            config = yaml.safe_load(f) or {'strategies': []}

    strategies = config.get('strategies', [])

    # Check for duplicates
    for s in strategies:
        if s.get('name') == name:
            print_status(f'Strategy "{name}" already deployed. Undeploy first.', success=False)
            return

    # Module path: override via --module, or infer from name.
    # Override is essential for sweep winners — e.g. deploying the same
    # OpeningRangeBreakout under 3 names (orb_gld / orb_googl / orb_xlk),
    # all pointing at the single source file.
    module_path = getattr(args, 'module', None) or f'strategies/{name}.py'

    # The module file must exist and contain the class. A YAML entry
    # pointing at a missing file (or a mistyped class) loads nothing and
    # the strategy sits silently dead — refuse at deploy time instead.
    import ast
    strategy_file = Path(_resolve_strategy_path(module_path))
    if not strategy_file.exists():
        print_status(f'strategy module not found: {module_path} — deploy refused',
                     success=False)
        return
    try:
        tree = ast.parse(strategy_file.read_text())
    except SyntaxError as ex:
        print_status(f'strategy module {module_path} does not parse '
                     f'(line {ex.lineno}: {ex.msg}) — deploy refused', success=False)
        return
    class_defs = {node.name for node in ast.walk(tree) if isinstance(node, ast.ClassDef)}

    # Class name: use --class if given, else parse the module for the
    # first Strategy subclass, else CamelCase the name as last resort.
    class_name = getattr(args, 'class_name', None)
    if not class_name:
        for node in ast.walk(tree):
            if isinstance(node, ast.ClassDef):
                for base in node.bases:
                    base_name = base.id if isinstance(base, ast.Name) else (
                        base.attr if isinstance(base, ast.Attribute) else ''
                    )
                    if base_name == 'Strategy':
                        class_name = node.name
                        break
                if class_name:
                    break
    if not class_name:
        class_name = ''.join(word.capitalize() for word in name.split('_'))
    if class_name not in class_defs:
        print_status(f'class {class_name!r} not found in {module_path} — deploy refused',
                     success=False)
        return

    # "No hash, no live": the current source hash must hold a PASS gauntlet
    # record — but only for strategies that can actually trade. An
    # auto_execute strategy without a PASS is refused (no override flag —
    # run the gauntlet instead); a signal-only strategy deploys with an
    # advisory, since it cannot place any order.
    auto_execute = bool(getattr(args, 'auto_execute', False))
    # A strategy named like the operator (global, proposal, manual, operator)
    # is never armed: its orders would be grouped with the operator's own and
    # each could cancel the other's stops (BUG-254). The loader's own rule -
    # it would load this entry DISARMED - asked before the gauntlet, so that
    # the operator is not sent to run a gauntlet that cannot help. Without
    # --auto-execute such a name deploys as before.
    if auto_execute:
        from trader.strategy.strategy_runtime import named_like_the_operator, operator_name_reason
        if named_like_the_operator(name):
            print_status(f'deploy refused: {operator_name_reason(name)}', success=False)
            return
    refusal = _gauntlet_pass_refusal(strategy_file, class_name, module_path)
    if refusal:
        if auto_execute:
            print_status(f'deploy refused: {refusal}', success=False)
            return
        print_status(f'gauntlet advisory (auto_execute:false, cannot place '
                     f'orders): {refusal}', success=False)

    # Params override: parse JSON, land in the YAML ``params:`` field.
    # strategy_runtime.py:387 already reads ``params=strategy_config.get('params', {})``
    # — this field's been supported since day one, just not exposed by the CLI.
    params_raw = getattr(args, 'params', None)
    params_dict = None
    if params_raw:
        try:
            params_dict = json.loads(params_raw)
        except json.JSONDecodeError as ex:
            print_status(f'--params is not valid JSON: {ex}', success=False)
            return
        if not isinstance(params_dict, dict):
            print_status('--params must be a JSON object', success=False)
            return

    entry = {
        'name': name,
        'module': module_path,
        'class_name': class_name,
        'bar_size': getattr(args, 'bar_size', '1 min'),
        'historical_days_prior': args.days,
    }
    if getattr(args, 'paper_only', False):
        entry['paper_only'] = True
    if auto_execute:
        entry['auto_execute'] = True

    if args.conids:
        entry['conids'] = args.conids
    if args.universe:
        entry['universe'] = args.universe
    if params_dict:
        entry['params'] = params_dict

    # Auto-register conids in the ``downloads`` universe so
    # strategy_runtime's local resolve_symbol(conid=...) succeeds at load
    # time. Without this, deploying with --conids X for a symbol that's
    # not in any universe causes strategy_runtime to log "could not find
    # security definition for conId X" and DISABLE the strategy. We
    # learned this the hard way with orb_gld (conid 51529211) and
    # vwap_reclaim_cat (conid 5437) — both silently sat disabled because
    # the prior `strategies deploy` calls hadn't added them to a
    # universe. The resolve goes through trader_service → IB; if either
    # is unreachable we proceed with a warning rather than blocking the
    # deploy (the strategy_service's 30s reconcile will still load the
    # strategy once the universe is populated).
    if args.conids:
        try:
            from trader.container import Container
            from trader.data.universe import UniverseAccessor, Universe
            container_cfg = Container.instance().config()
            duckdb_path = container_cfg.get('duckdb_path', '')
            accessor = UniverseAccessor(
                duckdb_path,
                container_cfg.get('universe_library', 'Universes'),
            )
            # Which conids aren't already in a universe that LASTS? `portfolio`
            # is emptied at every start of trader_service and filled with what is
            # held then: a strategy whose instrument stood there alone went on
            # RUNNING without a bar after the next restart.
            unregistered = []
            for cid in args.conids:
                found = False
                try:
                    # Iterate all universes to check membership
                    for u_name in accessor.list_universes():
                        if u_name == 'portfolio':
                            continue
                        u = accessor.get(u_name)
                        if u and any(sd.conId == int(cid) for sd in u.security_definitions):
                            found = True
                            break
                except Exception:
                    pass
                if not found:
                    unregistered.append(int(cid))
            if unregistered:
                # Resolve each via trader_service (it knows how to ask IB).
                from trader.sdk import MMR as _MMR
                rpc_mmr = _MMR(
                    rpc_address=container_cfg.get('zmq_rpc_server_address'),
                    rpc_port=container_cfg.get('zmq_rpc_server_port'),
                    timeout=5,
                )
                try:
                    rpc_mmr.connect()
                    # Resolve each conid via IB. SDK.resolve(int) is
                    # local-DB-only by design — we have to go through
                    # resolve_contract (live IB reqContractDetails) for
                    # genuinely-new conids.
                    from ib_async import Contract
                    new_defs = []
                    for cid in unregistered:
                        try:
                            resolved = rpc_mmr._rpc.rpc().resolve_contract(
                                Contract(conId=int(cid))
                            )
                            if resolved:
                                new_defs.append(resolved[0])
                        except Exception as ex:
                            if not _json_mode:
                                console.print(f'[yellow]  could not resolve conId {escape(str(cid))}: {escape(str(ex))}[/yellow]')
                    for target_universe in sorted({universe_an_instrument_is_registered_in(sd) for sd in new_defs}):
                        mine = [sd for sd in new_defs if universe_an_instrument_is_registered_in(sd) == target_universe]
                        # Not wrapped: get() returns an EMPTY universe for a name
                        # that does not exist, so it only raises when the stored
                        # one could not be read — and replacing a universe that
                        # could not be read with a new one-member universe is how
                        # `downloads` would be lost. The outer handler reports it.
                        u = accessor.get(target_universe)
                        if u is None:
                            u = Universe(name=target_universe, security_definitions=list(mine))
                        else:
                            existing_ids = {sd.conId for sd in u.security_definitions}
                            for sd in mine:
                                if sd.conId not in existing_ids:
                                    u.security_definitions.append(sd)
                        accessor.update(u)
                        if not _json_mode:
                            for sd in mine:
                                console.print(f'[dim]  registered {escape(str(sd.symbol))} (conId {escape(str(sd.conId))}) in universe {escape(repr(target_universe))}[/dim]')
                finally:
                    try: rpc_mmr.close()
                    except Exception: pass
        except Exception as ex:
            if not _json_mode:
                console.print(
                    f'[yellow]  auto-register skipped ({escape(str(type(ex).__name__))}: {escape(str(ex))}) — '
                    f'strategy_service may report "could not find security definition" '
                    f'until the conid is added to a universe manually.[/yellow]'
                )

    strategies.append(entry)
    config['strategies'] = strategies

    _write_strategy_config(config_path, config)
    import hashlib
    if not _ack_strategy_config(mmr, name, present=True, expected=entry,
                                source_hash=hashlib.sha256(strategy_file.read_bytes()).hexdigest()):
        return

    param_note = f' with params={params_dict}' if params_dict else ''
    # The PASS that let this deploy through may have been earned on the
    # safety stages alone — say so (record-only S4/S5 below their bars).
    edge_note = _gauntlet_edge_suffix(_gauntlet_edge_for(strategy_file, class_name))
    print_status(
        f'Deployed strategy: {name} -> {module_path}::{class_name}{param_note}{edge_note}'
    )


def _handle_strategy_undeploy(args: argparse.Namespace, mmr=None):
    """Remove a strategy from strategy_runtime.yaml."""
    import yaml

    name = args.name
    config_path = _strategy_config_path()

    if not config_path.exists():
        print_status(f'No strategy_runtime.yaml found', success=False)
        return

    with open(config_path, 'r') as f:
        # safe_load refuses Python-object tags — YAML-injection hardening.
        config = yaml.safe_load(f) or {'strategies': []}

    strategies = config.get('strategies', [])
    original_count = len(strategies)
    strategies = [s for s in strategies if s.get('name') != name]

    if len(strategies) == original_count:
        print_status(f'Strategy "{name}" not found in config', success=False)
        return

    config['strategies'] = strategies

    _write_strategy_config(config_path, config)
    if not _ack_strategy_config(mmr, name, present=False):
        return

    print_status(f'Undeployed strategy: {name}')
    _say_what_it_still_holds(mmr, name)


def _executor_account_check(runtime_status: Optional[dict]) -> Optional[tuple]:
    """('FAIL', detail) while the executor is frozen because its holdings were
    written under another account than the one the trader is on (owner
    decision 2, BUG-63); None otherwise - a healthy stack has no such row."""
    block = (runtime_status or {}).get('executor_account')
    if not isinstance(block, dict) or block.get('state') != 'frozen':
        return None
    holdings = '; '.join(str(item) for item in block.get('holdings') or []) or 'nothing listed'
    return ('FAIL', f"the executor's holdings were written under account {block.get('marker')} and the trader "
                    f"is on account {block.get('stated')}: the executor acts on none of them ({holdings}). "
                    f"Start the stack on {block.get('marker')}, or close there what is listed")


#: Work that has waited this long for the executor's thread: strategy exits, time
#: exits and stop repair are all behind it.
_EXECUTOR_QUEUE_AGE_FAIL_S = 120


def _executor_health_check(runtime_status: Optional[dict]) -> Optional[tuple]:
    """(status, detail) when the strategy service counts something that is wrong
    with its executor; None otherwise - a healthy stack has no such row.

    WARN for all of it but one: a holding without a stop can be the operator's
    choice (MMR_PROTECTIVE_STOP_PCT=0) or an order MMR did not place holding the
    shares. FAIL when work has waited two minutes for the executor's thread."""
    from trader.strategy.strategy_runtime import danger_signs
    signs = danger_signs(runtime_status or {})
    if not signs:
        return None
    held = ((runtime_status or {}).get('execution') or {}).get('managed_positions')
    says = {
        'exec_queue_age': "work has waited {}s for the executor's thread (strategy exits, time exits and stop repair "
                          "wait behind it): read the strategy service's log",
        'unprotected': '{} of ' + f'{held}' + ' holding(s) have no protective stop on record: `mmr orders` '
                       '(expected with MMR_PROTECTIVE_STOP_PCT=0, or while other orders hold the shares)',
        'unknown_intents': '{} intent(s) being sent or with an unknown outcome: `mmr strategies intents`',
        'emergency_exits': '{} exit(s) sent while the intent journal could not be written: `mmr strategies intents`',
        'stops_not_reported': '{} stop(s) counted from the journal alone, not reported by the broker: '
                              '`mmr strategies intents`',
        'backfill_failed': 'the history of conId {} could not be loaded (given up until the service restarts): '
                           'its strategies see its bars without that history',
        'audit_overflow': '{} signal(s) could not be written to the audit trail',
    }
    order = sorted(signs, key=lambda word: word != 'exec_queue_age')
    detail = '; '.join(says[word].format(', '.join(map(str, value)) if isinstance(value, list) else value)
                       for word, value in ((word, signs[word]) for word in order))
    return ('FAIL' if signs.get('exec_queue_age', 0) >= _EXECUTOR_QUEUE_AGE_FAIL_S else 'WARN', detail)


def _verify_roster_check(yaml_armed: list, runtime_status: dict,
                         expect_running: Optional[int] = None) -> tuple:
    """Pure roster assertion: (status, detail) for the armed-strategy check.

    WARN (not FAIL) on individual armed-in-YAML strategies that aren't
    RUNNING — enabled-state persists in the DB across restarts, so a
    deliberately disabled strategy still carries auto_execute: true in the
    YAML. FAIL only when nothing is running (or --expect-running mismatches).
    """
    states = runtime_status.get('strategies', {})
    running = [n for n in yaml_armed if states.get(n, {}).get('state_name') == 'RUNNING']
    missing = [n for n in yaml_armed if n not in states]
    stopped = [n for n in yaml_armed
               if n in states and states.get(n, {}).get('state_name') != 'RUNNING']

    if expect_running is not None:
        actual = runtime_status.get('strategies_running', 0)
        if actual != expect_running:
            return ('FAIL', f'expected {expect_running} RUNNING strategies, got {actual}')
    if not running:
        detail = f'none of the {len(yaml_armed)} armed strategies is RUNNING'
        if missing:
            detail += f' (not loaded: {", ".join(missing)})'
        return ('FAIL', detail)
    if missing or stopped:
        detail = f'{len(running)}/{len(yaml_armed)} armed strategies RUNNING'
        if missing:
            detail += f'; not loaded: {", ".join(missing)}'
        if stopped:
            detail += f'; not running: {", ".join(stopped)}'
        return ('WARN', detail + ' (deliberate disables also show up here)')
    return ('PASS', f'all {len(yaml_armed)} armed strategies RUNNING')


def gateway_recovery_status_lines(block: Any) -> List[str]:
    """What `mmr status` adds about the gateway recovery (Rich markup): the
    row's text when it is a WARN, and the watchdog's last restart when it is
    under a day old - the line to read before approving an IBKR Mobile login
    request nobody expected."""
    lines: List[str] = []
    verdict, text = gateway_recovery_row(block)
    if verdict == 'WARN':
        lines.append(f'\n[bold yellow]Gateway recovery:[/bold yellow] {escape(text)}')
    last = block.get('last_restart') if isinstance(block, dict) else None
    if (isinstance(last, dict) and isinstance(last.get('age_s'), (int, float)) and last['age_s'] < 86400
            and isinstance(last.get('at'), (int, float))):
        import datetime as _dt
        when = _dt.datetime.fromtimestamp(last['at'], _dt.timezone.utc).strftime('%Y-%m-%d %H:%M:%S UTC')
        cause = {'upstream': 'the IBKR session was lost with the API port up',
                 'api-port': 'the native API port was closed on three checks'}.get(last.get('cause'), last.get('cause'))
        lines.append(f'[dim]last watchdog restart: {when} ({escape(str(cause))})[/dim]')
    return lines


_WATCHDOG_CANNOT_USE = {
    'stale': 'the two clocks differ by more than 120 s, or trader_service has stopped writing it',
    'foreign': 'the trading modes differ (trader_service and the gateway must both be paper or both live)',
    'invalid': 'it cannot read the file as a statement (check the permissions of .mmr-recovery/upstream_state)',
    'clock': "the gateway container's clock cannot be read",
}
# What the watchdog met at its last check that stops it acting on ANY statement,
# and that nothing but an operator ends. (The verdicts that end by themselves -
# a cooldown, a login server that is out of reach or has only just come back -
# are in the trader's `prospect` while a loss stands, and in the PASS row's
# parentheses otherwise.) The two about the cooldown stamp stop the API-port
# trigger as well, and the monitor publishes them when it is THAT trigger the
# block declined: with the port closed this row is where the operator reads it.
_WATCHDOG_COULD_NOT_ACT = {
    'reach-unknown': "it cannot tell whether IBKR's login server is reachable from the gateway container (no usable "
                     "Peer in the gateway's jts.ini, or its probe cannot run), so it restarts nothing for a lost "
                     'IBKR session',
    'bad-restart-state': '.mmr-recovery/last_restart is not a valid cooldown stamp, so neither of its triggers '
                         'restarts the gateway until that file is repaired or removed',
    'restart-state-unavailable': 'it cannot write its cooldown stamp in .mmr-recovery, so neither of its triggers '
                                 'restarts the gateway until it can',
    'probe-unavailable': 'its probe of the API port cannot run, so neither of its triggers can act',
}


def gateway_recovery_row(block: Any) -> Tuple[str, str]:
    """``('PASS' | 'WARN', text)`` for the ``gateway_recovery`` block of the
    trader_service status: will a gateway that is logged out of IBKR with its
    API port up (2026-12-10: 1 h 45 min, every other flag healthy) be
    restarted, and if not, why not. Pure; the first row that matches wins.

    Never a FAIL: the stack trades without it. What it says is whether the
    recovery for that one state is in place - the trader stating what it
    hears, a watchdog in the gateway container reading it, and a policy that
    lets it act (paper restarts; a live gateway only reports until
    MMR_GATEWAY_UPSTREAM_RECOVERY_LIVE=1 arms it).
    """
    if not isinstance(block, dict):
        return ('WARN', 'not assessed: gateway_lost_after_s is 0, or this trader_service predates the '
                        'IBKR-session recovery')
    statement = block.get('statement')
    if statement != 'written':
        return ('WARN', f'the statement for the gateway watchdog is not being written ({statement}): a gateway '
                        'logged out of IBKR will not be restarted')
    watchdog = block.get('watchdog')
    age, interval = (watchdog.get('age_s'), watchdog.get('interval')) if isinstance(watchdog, dict) else (None, None)
    numbers = all(isinstance(n, (int, float)) and not isinstance(n, bool) and n == n for n in (age, interval))
    # `at=0` is not a time: it is what the monitor writes when it cannot read
    # the gateway container's clock. By `age_s` its line is then 56 years old
    # - and it is a monitor's own word for why it does nothing, not the
    # absence of one to be loaded by restarting the gateway container (a
    # phone login on live). While a loss stands the trader's `prospect` says
    # it; otherwise the row below does.
    no_clock = isinstance(watchdog, dict) and type(watchdog.get('at')) is int and watchdog['at'] == 0
    if not isinstance(watchdog, dict) or not numbers or (age > 3 * interval + 60 and not no_clock):
        return ('WARN', 'no gateway watchdog is reading the statement: `docker restart` the ib-gateway container '
                        'to load the new monitor (on live that is a full login)')
    state = block.get('state')
    if state in ('lost', 'partial'):
        return ('WARN', f'IB reported the IBKR session lost ({state}, {block.get("held_s")}s): '
                        f'{block.get("prospect")}')
    if no_clock:
        return ('WARN', "the gateway watchdog has no clock (the gateway container's `date` failed, or did not "
                        'answer with a time, when it last wrote its state): neither of its triggers restarts the '
                        'gateway until it has one')
    verdict, policy, reason = watchdog.get('verdict'), watchdog.get('policy'), watchdog.get('reason')
    if verdict in _WATCHDOG_CANNOT_USE:
        return ('WARN', f'the gateway watchdog cannot use this statement (it reads it as {verdict}): '
                        f'{_WATCHDOG_CANNOT_USE[verdict]}')
    if verdict in _WATCHDOG_COULD_NOT_ACT:
        return ('WARN', f'the gateway watchdog could not act at its last check ({verdict}): '
                        f'{_WATCHDOG_COULD_NOT_ACT[verdict]}')
    if interval != 300:
        return ('WARN', f'DRILL: the gateway watchdog checks every {int(interval)}s '
                        '(MMR_GATEWAY_RECOVERY_DRILL_INTERVAL is set)')
    if block.get('hold'):
        return ('WARN', 'an operator hold file is in place: the gateway is not restarted for a lost IBKR session '
                        'until it is removed')
    if policy == 'restart':
        last = block.get('last_restart')
        if (isinstance(last, dict) and last.get('cause') == 'upstream'
                and isinstance(last.get('age_s'), (int, float)) and last['age_s'] < 86400):
            return ('WARN', f'armed; the watchdog restarted the gateway {int(last["age_s"])}s ago for a lost IBKR '
                            'session - read .mmr-recovery/restart_log')
        return ('PASS', f'armed on this {watchdog.get("gateway")} gateway; watchdog checked {int(age)}s ago '
                        f'({verdict})')
    if reason in ('set-report', 'set-off'):
        return ('PASS', f"{policy} by MMR_GATEWAY_UPSTREAM_RECOVERY (the operator's choice): the gateway is not "
                        'restarted for a lost IBKR session')
    if reason == 'live-not-armed':
        return ('WARN', 'REPORT ONLY on this live gateway: it is not restarted for a lost IBKR session. '
                        'MMR_GATEWAY_UPSTREAM_RECOVERY_LIVE=1 arms it; MMR_GATEWAY_UPSTREAM_RECOVERY=report states '
                        'the choice')
    return ('WARN', f"the gateway watchdog's IBKR-session recovery is {policy} ({reason})")


def execution_journal_row(block: Any) -> Optional[Tuple[str, str]]:
    """``('PASS' | 'WARN' | 'FAIL', text)`` for the ``execution_journal`` block
    of the trader_service status, or None when the service states none (an
    older trader_service). Pure.

    While the journal is not healthy trader_service refuses every opening and
    serves exits. FAIL when it says why (``error``): a restart on a journal
    that holds one order as two rows refuses openings for good, and until this
    row the only sign was replay_required=True in the pulse. WARN while only a
    replay of the broker's executions is owed - the ordinary state for the
    first seconds after a connect - or submissions wait to be recorded."""
    if not isinstance(block, dict):
        return None
    if block.get('healthy') is True:
        return ('PASS', 'healthy')
    served = 'the stack cannot open a position (exits and cancels are served)'
    error = block.get('error')
    if isinstance(error, str) and error:
        if block.get('replay_cannot_clear') is True:
            return ('FAIL', f'not healthy: {error} - {served}; a replay of the broker\'s executions cannot '
                            'clear this, the stored rows have to be reconciled')
        return ('FAIL', f'not healthy: {error} - {served}')
    if block.get('replay_required') is True:
        return ('WARN', "the replay of the broker's executions is not confirmed yet: openings are refused "
                        'until it is (trader_service retries it every 30 s; exits and cancels are served)')
    return ('WARN', 'not healthy: order submissions are waiting to be recorded; openings are refused until '
                    'they are (exits and cancels are served)')


def execution_journal_status_lines(block: Any) -> list:
    """What `mmr status` prints under its table when the trader_service's
    execution journal is not healthy. Nothing for a healthy one or a service
    that states none."""
    row = execution_journal_row(block)
    if row is None or row[0] == 'PASS':
        return []
    colour = 'red' if row[0] == 'FAIL' else 'yellow'
    return [f'\n[bold {colour}]Execution journal:[/bold {colour}] {escape(row[1])}']


def trading_filter_row(block: Any) -> Optional[Tuple[str, str]]:
    """``('FAIL' | 'WARN', text)`` for the ``trading_filter`` block of the
    trader_service status, or None when the service states none - which is
    what a gate with its filter attached, that never judged an opening without
    one, states. Pure.

    A risk gate with no trading-filter object approves every instrument: the
    deny / allow lists are not applied. Nothing is refused for it (whether it
    should be is owner decision 195); this row is where it shows. FAIL while
    no filter is attached, WARN when one is attached again and openings were
    judged without it before."""
    if not isinstance(block, dict):
        return None
    counted = block.get('openings_judged_without')
    judged = counted if isinstance(counted, int) and not isinstance(counted, bool) and counted > 0 else 0
    if block.get('attached') is False:
        return ('FAIL', 'the risk gate has NO trading filter attached: the deny / allow lists are not being applied '
                        f'to any order ({judged} opening(s) judged without them since this start). Restart '
                        'trader_service')
    if judged:
        return ('WARN', f'{judged} opening(s) were judged while the risk gate had no trading filter attached '
                        '(one is attached now): the deny / allow lists were not applied to them')
    return None


def configuration_in_force(raw: Any) -> dict:
    """The blocks of the trader_service status that state the configuration in
    force, each as `mmr status` shows it (the JSON view carries them under the
    same names). ``{}`` for a service that states none, or an answer that is
    not a status. Pure.

    ``config_findings``: what the trader.yaml the service started with states
    that nothing understands - a mistyped name or an unusable value under
    ``risk_limits`` among them (the default limit is in force for it). While
    one stands the service sends no opening.

    ``risk_limits_changed``: the limits that were changed on the running
    service (`mmr risk --max-...`, or the call behind it) and are not the ones
    its trader.yaml gave: ``{limit: {configured, running}}``.

    ``policy_files``: the full path of the trader configuration, the trading
    filter and the position-sizing file the service has in force, and
    ``one_directory`` - False when they are not in one directory (a service
    started with ``--config``: its filter and its sizing rules still come
    from the configuration directory).

    ``trading_filter``: stated only when the risk gate has no trading-filter
    object, or judged an opening without one (``trading_filter_row``)."""
    if not isinstance(raw, dict):
        return {}
    stated: dict = {}
    findings = raw.get('config_findings')
    if isinstance(findings, (list, tuple)) and findings:
        stated['config_findings'] = [str(finding) for finding in findings]
    changed = raw.get('risk_limits_changed')
    if isinstance(changed, dict) and changed:
        stated['risk_limits_changed'] = {
            str(key): dict(entry) for key, entry in changed.items() if isinstance(entry, dict)}
    files = raw.get('policy_files')
    if isinstance(files, dict) and files:
        stated['policy_files'] = dict(files)
    gate_filter = raw.get('trading_filter')
    if trading_filter_row(gate_filter) is not None:
        stated['trading_filter'] = dict(gate_filter)
    return stated


def configuration_status_lines(stated: Any) -> list:
    """What `mmr status` prints under its table about the configuration in
    force (``configuration_in_force``). Nothing when nothing is stated."""
    if not isinstance(stated, dict):
        return []
    lines = []
    findings = stated.get('config_findings')
    if findings:
        said = f'trader.yaml is not understood ({len(findings)} finding(s): ' + '; '.join(findings) + (
            '): the stack cannot open a position (exits are served) until trader_service is restarted on a '
            'corrected file')
        lines.append(f'\n[bold red]Configuration:[/bold red] {escape(said)}')
    changed = stated.get('risk_limits_changed')
    if changed:
        each = []
        for key in sorted(changed):
            entry = changed[key]
            each.append(f'{key} is {entry.get("running")!r}, the configuration gave {entry.get("configured")!r}')
        said = (f'{len(each)} limit(s) changed on the running service and not in trader.yaml: ' + '; '.join(each)
                + ". They last until trader_service restarts; the file's values apply again then")
        lines.append(f'\n[bold yellow]Risk limits:[/bold yellow] {escape(said)}')
    files = stated.get('policy_files')
    if files:
        said = '; '.join(f'{label} {files.get(key) or "(not stated)"}' for key, label in (
            ('trader_config', 'trader configuration'), ('trading_filter', 'trading filter'),
            ('position_sizing', 'position sizing')))
        lines.append(f'\n[dim]Policy files in force: {escape(said)}[/dim]')
        if files.get('one_directory') is False:
            lines.append('[bold yellow]Policy files:[/bold yellow] ' + escape(
                'they are not in one directory. The trading filter and the sizing rules are read from the '
                'configuration directory whatever trader.yaml the service was started with: a '
                'trading_filters.yaml or position_sizing.yaml beside that trader.yaml is NOT in force'))
    filter_row = trading_filter_row(stated.get('trading_filter'))
    if filter_row is not None:
        colour = 'red' if filter_row[0] == 'FAIL' else 'yellow'
        lines.append(f'\n[bold {colour}]Trading filter:[/bold {colour}] {escape(filter_row[1])}')
    return lines


def login_account_stated(raw: Any) -> dict:
    """``{'ib_account_managed': False, 'ib_managed_accounts': [...]}`` when the
    trader_service status ``raw`` states that the login of its IB session does
    not manage the account it is configured for (owner decision 66), and ``{}``
    otherwise. The flag counts only when it is the boolean False: a service
    that does not send it states nothing. Pure."""
    if not isinstance(raw, dict) or raw.get('ib_account_managed') is not False:
        return {}
    managed = raw.get('ib_managed_accounts')
    return {'ib_account_managed': False,
            'ib_managed_accounts': [str(name) for name in managed] if isinstance(managed, (list, tuple)) else []}


def login_account_row(raw: Any) -> Optional[tuple]:
    """The `mmr verify` row for ``login_account_stated``: a FAIL while the
    login does not manage the account, no row otherwise. Pure."""
    stated = login_account_stated(raw)
    if not stated:
        return None
    managed = ', '.join(stated['ib_managed_accounts']) or 'none that it stated'
    return ('FAIL', f'the IB login of the gateway session does not manage the account trader_service is '
                    f'configured for (it manages {managed}): the stack cannot open a position, and the account '
                    'reads as flat (exits are served; stops working at IBKR are untouched). Check which user '
                    'the gateway is logged in as')


def blind_strategies_words(runtime_status: Any) -> Optional[str]:
    """What `mmr verify` says while a loaded strategy declares an instrument the
    catalogue has no row for: it is RUNNING and receives no bars. None when there
    is none, and for a service that does not say. Pure."""
    stated = runtime_status.get('unanswered_conids') if isinstance(runtime_status, dict) else None
    if not isinstance(stated, dict) or not stated:
        return None
    return ('; '.join(f'{name}: conId {", ".join(str(conid) for conid in conids)}' for name, conids in sorted(stated.items()))
            + ' - no row in the local catalogue, so the strategy receives NO bars for it whatever its state says. '
              '`mmr universe add downloads TICKER --exchange X --currency Y` brings it back within 30 s')


def daily_loss_line(raw: Any) -> Optional[str]:
    """What `mmr status` and `mmr verify` say while the daily-loss check
    refuses every opening of the account; None otherwise, and for a service
    that states nothing. Pure."""
    stated = raw.get('daily_loss_refuses_openings') if isinstance(raw, dict) else None
    try:
        figure, limit = float(stated['daily_pnl']), float(stated['max_daily_loss'])     # type: ignore[index]
    except (TypeError, KeyError, ValueError):
        return None
    return (f'every new position is refused: IB puts the account at {figure:,.2f} for the day, past max_daily_loss '
            f'{limit:,.0f} (account base currency). Exits still go out. A currency trade of today counts as '
            f'a loss of about its whole amount')


def failed_self_checks_in(raw: Any) -> dict:
    """``{'failed_self_checks': block}`` when the trader_service status ``raw``
    states that a self-check of the order path failed while an order was being
    placed - ``block`` is ``{'count', 'checks': [{'check', 'rule', 'kind',
    'count', 'last_at', 'last_where', 'last_intent'}]}`` as the service sends
    it - and ``{}`` for a service that states none, or an answer that is not a
    status. Pure."""
    block = raw.get('failed_self_checks') if isinstance(raw, dict) else None
    if not isinstance(block, dict) or not isinstance(block.get('checks'), (list, tuple)) or not block['checks']:
        return {}
    return {'failed_self_checks': dict(block)}


def failed_self_check_lines(block: Any) -> list:
    """What `mmr status` prints under its table for the ``failed_self_checks``
    block (``failed_self_checks_in``). Nothing when there is none.

    A self-check is one of the code's own runtime contracts on a decision an
    order passes through. A placement that meets a failed one is answered as
    a failure - an exit as well as an opening - so each one is worth a look:
    the trader log has an ERROR `SELF-CHECK FAILED` with the values for each.

    The exception is a GUARDED check (the owner's answer of 2026-12-16: the
    one form in which a self-check may sit where an exit passes): its failure
    is counted here like any other and did NOT stop its order. The service
    marks such an entry ``went_on``; it is printed as "the order went on",
    and the closing sentence says which kind the list holds."""
    if not isinstance(block, dict):
        return []
    checks = [entry for entry in (block.get('checks') or ()) if isinstance(entry, dict)]
    if not checks:
        return []
    each = '; '.join(
        f'{entry.get("check")} - {entry.get("rule")} (x{entry.get("count")}, last {entry.get("last_at")}, '
        f'{entry.get("last_where")}' + (f', intent {entry.get("last_intent")}' if entry.get('last_intent') else '')
        + ('; guarded: the order went on' if entry.get('went_on') is True else '')
        + ')' for entry in checks)
    guarded = [entry for entry in checks if entry.get('went_on') is True]
    stopped = ('The order that met one was answered as a failure, an exit included: see `SELF-CHECK FAILED` in the '
               'trader log, then `mmr orders` and `mmr portfolio`')
    went_on = ('stopped no order: the check is guarded, and the order that met it went on without it. See '
               '`SELF-CHECK FAILED` in the trader log')
    if not guarded:
        closing = stopped
    elif len(guarded) == len(checks):
        closing = ('Each ' if len(checks) > 1 else 'It ') + went_on
    else:
        closing = f'One marked "guarded" {went_on}. Of the others: {stopped[0].lower()}{stopped[1:]}'
    said = (f'{block.get("count")} self-check failure(s) on the order path since trader_service started: {each}. '
            f'{closing}')
    return [f'\n[bold red]Self-checks:[/bold red] {escape(said)}']


def _scheduler_job_checks(path: Path, now=None) -> list:
    """Report last job outcomes independently of scheduler reachability.

    Do not print process output or arguments. Jobs have different schedules,
    so show age without inferring failure from a weekend or holiday.
    """
    import datetime as dt
    now = now or dt.datetime.now(dt.timezone.utc)
    try:
        jobs = json.loads(path.read_text())['jobs']
        if not isinstance(jobs, dict):
            raise ValueError('missing jobs')
    except FileNotFoundError:
        return []
    except (ValueError, KeyError, OSError, TypeError):
        return [('pycron_jobs', 'WARN', 'Cannot read the scheduler job status file')]
    rows = []
    for name, job in sorted(jobs.items()):
        if not isinstance(job, dict) or not job.get('last_outcome'):
            continue
        outcome = job['last_outcome']
        if outcome == 'success' and name != 'sleeve_upkeep':
            continue
        age = 'age unknown'
        try:
            end = dt.datetime.fromisoformat(job['last_end'])
            minutes = max(0, int((now - end).total_seconds() // 60))
            age = f'{minutes // 60}h {minutes % 60}m ago'
        except (KeyError, TypeError, ValueError):
            pass
        rows.append((f'pycron/{name}', 'PASS' if outcome == 'success' else 'WARN',
                     f'Last run {outcome}, {age}. See pycron_status.json for details.'))
    return rows


_DISK_FREE_WARN_GB = 50
_DISK_FREE_FAIL_GB = 10


def _disk_space_check(directory) -> Optional[tuple]:
    """(status, detail) when the disk that holds the logs is short of space;
    None otherwise - a healthy stack has no such row. The backups, the job
    status file and the gateway's recovery directory are on the same disk, the
    host's; the databases, in the container, are not."""
    import shutil
    directory = Path(directory)
    while not directory.exists() and directory != directory.parent:
        directory = directory.parent
    try:
        free = shutil.disk_usage(directory).free / 1e9
    except OSError as ex:
        return ('WARN', f'the free space at {directory} could not be read ({type(ex).__name__})')
    if free >= _DISK_FREE_WARN_GB:
        return None
    return ('FAIL' if free < _DISK_FREE_FAIL_GB else 'WARN',
            f'{free:.1f} GB free at {directory}: when it is full the logs, the backups and the job status stop together. '
            f'Named snapshots in ~/.local/share/mmr/backups are never removed by a job')


def _collect_stack_checks(exchanges: str = 'NYSE,ASX',
                          expect_running: Optional[int] = None) -> list:
    """The stack trade-readiness checks shared by `mmr verify` (full table,
    post-restart) and `mmr preflight` (one-line OK/FAIL, cron pre-open):
    trader/strategy RPC reachability, a LIVE IB round-trip (get_status's
    flags can freeze true on a half-open socket — AUDIT_ROADMAP G3, the
    10.5h invisible outage), the armed roster loaded + RUNNING, and tick
    flow whenever a watched market is open (auto-SKIPs when closed, so
    pre-open preflights aren't penalized for a quiet feed)."""
    import socket as _socket
    import yaml as _yaml
    from trader.sdk import MMR as _MMR

    checks: list = []

    def record(name: str, status: str, detail: str):
        checks.append({'check': name, 'status': status, 'detail': detail})

    # -- trader_service + IB (own short-timeout client: the shared one uses
    #    a 30s timeout, which turns a dead service into a 30s hang per call) --
    vmmr = None
    service_status = None
    try:
        vmmr = _MMR(timeout=8).connect()
        service_status = vmmr.get_service_status()
        record('trader_service', 'PASS', 'RPC responsive')
    except Exception as ex:
        record('trader_service', 'FAIL', f'RPC unreachable: {ex}')

    if service_status is not None:
        ib_ping_ok = False
        try:
            pong = vmmr.ping_ib()
            if pong.get('ok'):
                ib_ping_ok = True
                record('ib_socket', 'PASS',
                       f'live round-trip OK (IB time {pong.get("ib_server_time")})')
            else:
                record('ib_socket', 'FAIL',
                       f'round-trip failed: {pong.get("error")} — gateway hung or socket '
                       'half-open (status flags may still read true)')
        except Exception as ex:
            record('ib_socket', 'FAIL',
                   f'ping_ib RPC failed: {ex} (a service predating `mmr verify` '
                   'needs a restart on current code)')
        if not service_status.get('ib_upstream_connected'):
            record('ib_upstream', 'FAIL',
                   f'upstream down: {service_status.get("ib_upstream_error", "?")}')
        elif not ib_ping_ok:
            record('ib_upstream', 'FAIL',
                   'upstream unverified: live IB round-trip failed')
        elif service_status.get('ib_farms_down'):
            # Not a FAIL: one farm hiccuping is routine. Every farm at once is
            # the gateway cut off from IBKR, which IB itself reports (1100) a
            # minute later at best and only once the network returns at worst.
            record('ib_upstream', 'WARN',
                   'gateway reports upstream connected, with data farms broken: '
                   + ', '.join(str(name) for name in service_status['ib_farms_down']))
        else:
            record('ib_upstream', 'PASS', 'gateway reports upstream connected')
        # Would a gateway logged out of IBKR with its API port up be restarted?
        # PASS or WARN, never FAIL (see gateway_recovery_row).
        record('gateway_recovery', *gateway_recovery_row(service_status.get('gateway_recovery')))
        # A trader.yaml the service does not understand: it is up, serves every
        # exit and sends no opening until it is restarted on a corrected file.
        _findings = service_status.get('config_findings')
        if isinstance(_findings, (list, tuple)) and _findings:
            _said = [str(finding) for finding in _findings]
            record('configuration', 'FAIL',
                   f'trader.yaml is not understood ({len(_said)} finding(s): ' + '; '.join(_said)
                   + '): the stack cannot open a position (exits are served) until trader_service '
                     'is restarted on a corrected file')
        # The gateway came back on a login that does not manage the account:
        # the service is up, serves every exit and sends no opening until a
        # connection whose login manages it. No row otherwise.
        _daily_loss = daily_loss_line(service_status)
        if _daily_loss is not None:
            record('daily_loss', 'WARN', _daily_loss)
        _login_row = login_account_row(service_status)
        if _login_row is not None:
            record('ib_account', *_login_row)
        # A risk gate with no trading-filter object: the deny / allow lists
        # are not being applied. No row for a service that does not state it.
        _filter_row = trading_filter_row(service_status.get('trading_filter'))
        if _filter_row is not None:
            record('trading_filter', *_filter_row)
        # The execution journal as trader_service's order tracker sees it:
        # while it is not healthy every opening is refused, and this is where
        # it says why. No row for a service that does not state it.
        _journal_row = execution_journal_row(service_status.get('execution_journal'))
        if _journal_row is not None:
            record('execution_journal', *_journal_row)
        if not service_status.get('storage_connected', True):
            record('storage', 'FAIL', 'DuckDB storage not connected')
    else:
        record('ib_socket', 'SKIP', 'trader_service unreachable')
        record('ib_upstream', 'SKIP', 'trader_service unreachable')
        record('gateway_recovery', 'SKIP', 'trader_service unreachable')

    # -- strategy_service (direct on 42005 — must work when trader is down) --
    runtime_status = None
    try:
        from trader.container import Container
        from trader.messaging.clientserver import RPCClient
        cfg = Container.instance().config()
        sc = RPCClient(
            zmq_server_address=cfg.get('zmq_strategy_rpc_server_address', 'tcp://127.0.0.1'),
            zmq_server_port=int(cfg.get('zmq_strategy_rpc_server_port', 42005)),
            timeout=8,
        )
        asyncio.run(sc.connect())
        runtime_status = sc.rpc(return_type=dict).runtime_status()
        record('strategy_service', 'PASS',
               f'RPC responsive ({runtime_status.get("strategies_running", 0)}/'
               f'{runtime_status.get("strategies_total", 0)} strategies RUNNING, '
               f'{runtime_status.get("auto_exec_open", 0)} auto-exec positions open)')
    except Exception as ex:
        record('strategy_service', 'FAIL', f'RPC unreachable or runtime_status failed: {ex}')

    # -- armed roster: YAML auto_execute:true names must be loaded + RUNNING --
    yaml_armed: list = []
    config_path = _strategy_config_path()
    if config_path.exists():
        try:
            with open(config_path) as f:
                ycfg = _yaml.safe_load(f) or {}
            yaml_armed = [s.get('name', '?') for s in (ycfg.get('strategies') or [])
                          if s.get('auto_execute')]
        except Exception as ex:
            record('strategy_roster', 'WARN', f'could not parse strategy_runtime.yaml: {ex}')
    if runtime_status is not None and yaml_armed:
        status, detail = _verify_roster_check(yaml_armed, runtime_status, expect_running)
        record('strategy_roster', status, detail)
    elif runtime_status is not None:
        record('strategy_roster', 'SKIP', 'no auto_execute strategies in strategy_runtime.yaml')
    else:
        record('strategy_roster', 'SKIP', 'strategy_service unreachable')
    _blind = blind_strategies_words(runtime_status)
    if _blind is not None:
        record('strategy_instruments', 'FAIL', _blind)

    # -- the executor's holdings belong to another account than the trader's (decision 2) --
    frozen = _executor_account_check(runtime_status)
    if frozen is not None:
        record('executor_account', *frozen)
    executor = _executor_health_check(runtime_status)
    if executor is not None:
        record('executor', *executor)

    # -- early close: strategies carry their own session close (AUDIT B3.5) --
    early = _early_close_check(exchanges, _armed_intraday_strategies(config_path))
    if early is not None:
        record('session_calendar', *early)

    # -- tick flow: mandatory while a watched market is open --
    if runtime_status is not None:
        wanted = {e.strip().upper() for e in (exchanges or '').split(',') if e.strip()}
        try:
            mh = (vmmr or _MMR()).market_hours()
            open_names = [m['exchange'] for m in mh
                          if m['status'] == 'OPEN' and m['exchange'].upper() in wanted]
        except Exception as ex:
            record('tick_flow', 'WARN', f'could not determine market hours: {ex}')
            open_names = None
        if open_names is not None:
            ticks = runtime_status.get('ticks_60s', {})
            total = sum(ticks.values())
            if not open_names:
                record('tick_flow', 'SKIP',
                       f'no watched market ({exchanges}) is open — 0 ticks expected')
            elif runtime_status.get('strategies_running', 0) == 0:
                record('tick_flow', 'SKIP', 'no RUNNING strategies to receive ticks')
            elif total > 0:
                live = sum(1 for v in ticks.values() if v)
                record('tick_flow', 'PASS',
                       f'{total} ticks in last 60s across {live} instruments '
                       f'({", ".join(open_names)} open)')
            else:
                record('tick_flow', 'FAIL',
                       f'0 ticks in 60s while {", ".join(open_names)} open — feed dead? '
                       '(if the stack just started, wait ~60s and re-run)')

    # -- pycron cron scheduler (WARN-only: absent by design outside the container) --
    try:
        from trader.container import Container as _Container
        pycron_port = int(_Container.instance().config().get('pycron_server_port', 7425))
    except Exception:
        pycron_port = 7425
    try:
        with _socket.create_connection(('127.0.0.1', pycron_port), timeout=2):
            record('pycron', 'PASS', f'cron health port {pycron_port} responding')
    except Exception:
        record('pycron', 'WARN',
               f'port {pycron_port} not responding — nightly db_backup/data_refresh jobs are '
               'not scheduled (expected when running outside the container)')

    log_dir = Path(os.environ.get('MMR_LOG_DIR') or '~/.local/share/mmr/logs').expanduser()
    for job in _scheduler_job_checks(log_dir / 'pycron_status.json'):
        record(*job)
    disk = _disk_space_check(log_dir)
    if disk is not None:
        record('disk', *disk)
    return checks


_DAILY_OR_SLOWER = frozenset({'1 day', '1 week', '1 month'})


def _armed_intraday_strategies(config_path) -> list:
    """Names of `auto_execute: true` strategies on an intraday bar size, from
    strategy_runtime.yaml. An unreadable file is no strategies: the roster
    check beside this one already reports that."""
    import yaml as _yaml
    try:
        with open(config_path) as handle:
            config = _yaml.safe_load(handle) or {}
    except Exception:
        return []
    return [str(entry.get('name', '?')) for entry in (config.get('strategies') or [])
            if isinstance(entry, dict) and entry.get('auto_execute')
            and str(entry.get('bar_size', '')).strip().lower() not in _DAILY_OR_SLOWER]


def _early_close_check(exchanges: str, armed_intraday, today=None):
    """``(status, detail)`` when a watched venue closes EARLY today, else None.

    Always a WARN: the day announces itself, and the stack is trade-ready on
    it. The executor judges every open on the venue's regular session (an
    entry after a 13:00 close is refused, not sent to wait for the next
    session) and moves ``close_by_time`` exits earlier by as much as the close
    is (``market_session.bar_open_refusal`` / ``close_by_on``). Until
    2026-11-15 neither existed — strategies carry their own 16:00 close and
    nothing else knew — and this row was a FAIL with an armed intraday
    strategy (docs/AUDIT_2026-11-14.md B1.11 / B3.5).

    What is still worth knowing on the day, and why the row stays: a SELL the
    STRATEGY signals after the early close goes out and waits at IB for the
    next open, like any after-hours exit. A calendar that cannot be read is a
    WARN, never silence. ``today`` is for tests: a date applied to every venue.
    """
    import pandas as _pd
    from trader.data.market_session import _calendar, calendar_name_for, early_close

    closing, unreadable = [], []
    for exchange in sorted({e.strip().upper() for e in (exchanges or '').split(',') if e.strip()}):
        name = calendar_name_for(exchange)
        if name is None:
            continue
        try:
            zone = _calendar(name).tz
            day = today or _pd.Timestamp.now(tz=zone).date()
            close = early_close(name, day)
        except Exception as ex:
            unreadable.append(f'{exchange} ({type(ex).__name__}: {ex})')
            continue
        if close is not None:
            closing.append(f'{exchange} closes early today at {close.tz_convert(zone):%H:%M} {zone}')
    armed = list(armed_intraday or [])
    if closing and armed:
        return ('WARN', '; '.join(closing) + '. The executor refuses entries after the early close and '
                'moves close_by_time exits earlier by as much ('
                + f'{len(armed)} intraday auto_execute strateg' + ('y' if len(armed) == 1 else 'ies')
                + f': {", ".join(armed)}). A SELL a strategy signals after the early close still waits '
                  'at IB for the next session')
    if closing:
        return ('WARN', '; '.join(closing) + '. No intraday strategy is armed')
    if unreadable:
        return ('WARN', 'could not read the session calendar for ' + ', '.join(unreadable)
                + ' — an early close today would go unreported')
    return None


def _handle_verify(args: argparse.Namespace) -> bool:
    """Scripted post-restart verification (the Monday checklist as one
    command). Full check table + non-zero exit on FAIL in one-shot mode so
    cron / scripts / an LLM monitor can gate on it."""
    checks = _collect_stack_checks(args.exchanges, args.expect_running)
    failed = [c for c in checks if c['status'] == 'FAIL']
    warned = [c for c in checks if c['status'] == 'WARN']
    ok = not failed

    if _json_mode:
        print_dict({'ok': ok, 'checks': checks}, title='Verify')
    else:
        # A dedicated table: the generic print_df gave every column equal
        # weight, and at 80 columns the long detail text squeezed the STATUS
        # column to zero width — the one column this table exists to show.
        from rich.table import Table as _RTable
        table = _RTable(title='Stack verification')
        table.add_column('check', no_wrap=True, style='bold')
        table.add_column('status', no_wrap=True, min_width=4)
        table.add_column('detail', overflow='fold', ratio=1)
        colour = {'PASS': 'green', 'FAIL': 'bold red', 'WARN': 'yellow', 'SKIP': 'dim'}
        for c in checks:
            st = str(c.get('status', ''))
            table.add_row(_cell(str(c.get('check', ''))), f'[{colour.get(st, "white")}]{escape(str(st))}[/]',
                          _cell(str(c.get('detail', ''))))
        console.print(table)
        if ok and not warned:
            print_status('VERIFY PASS — stack is trade-ready', success=True)
        elif ok:
            print_status(f'VERIFY PASS with {len(warned)} warning(s)', success=True)
        else:
            print_status(
                'VERIFY FAIL: ' + '; '.join(f'{c["check"]}: {c["detail"]}' for c in failed),
                success=False)

    # One-shot mode (mmr verify from a shell/cron): non-zero exit on FAIL.
    # In the REPL (bare argv) sys.exit would kill the session — skip it there.
    if failed and len(sys.argv) > 1:
        sys.exit(1)
    return True


PREFLIGHT_LOG = Path('~/.local/share/mmr/logs/preflight.log').expanduser()


def _preflight_summary(checks: list) -> tuple:
    """(ok, one-line summary) for a check list. Pure — unit-testable."""
    failed = [c for c in checks if c['status'] == 'FAIL']
    warned = [c for c in checks if c['status'] == 'WARN']
    if failed:
        return False, ('PREFLIGHT FAIL: '
                       + '; '.join(f'{c["check"]}: {c["detail"]}' for c in failed))
    passed = sum(1 for c in checks if c['status'] == 'PASS')
    line = f'PREFLIGHT OK — {passed} checks pass'
    if warned:
        line += f' ({len(warned)} warn: ' + ', '.join(c['check'] for c in warned) + ')'
    return True, line


def _handle_preflight(args: argparse.Namespace) -> bool:
    """Pre-open readiness one-shot (cron-driven ~30 min before each session
    open). Same checks as `mmr verify` — including the live ping_ib
    round-trip rather than the G3-frozen status flags — but the output is a
    single greppable line, appended to preflight.log so a hung gateway or a
    missing roster is caught BEFORE the open instead of by missing trades
    after it. Read-only: it reports; remediation is the operator's job."""
    import datetime as dt

    checks = _collect_stack_checks(args.exchanges, args.expect_running)
    ok, line = _preflight_summary(checks)

    stamped = f'{dt.datetime.now().strftime("%Y-%m-%d %H:%M:%S")} {line}'
    try:
        PREFLIGHT_LOG.parent.mkdir(parents=True, exist_ok=True)
        with open(PREFLIGHT_LOG, 'a') as f:
            f.write(stamped + '\n')
    except OSError as ex:
        # The log is the monitor's surface — losing it silently would defeat
        # the point, so surface the write failure in the output itself.
        line += f' [preflight.log write failed: {ex}]'

    if _json_mode:
        print_dict({'ok': ok, 'summary': line, 'checks': checks}, title='Preflight')
    else:
        print(stamped)
    if not ok and len(sys.argv) > 1:
        sys.exit(1)
    return True


def _handle_strategy_pnl(args: argparse.Namespace):
    """Per-strategy PnL from attributed fills (the live-vs-backtest ledger).

    Realized numbers come purely from the event store (no service needed):
    ORDER_FILLED events tagged with the strategy name via orderRef, paired
    long-only. Missing fill prices leave affected PnL unavailable. Unrealized
    marks also need trader_service and every open lot's price and cost basis.

    ``trades`` counts exit ORDERS (an exit filled in three partials is one
    trade). Every figure is GROSS: fill events record no commission, and the
    output says so (``pnl_basis`` / ``commissions`` in JSON, the table title
    and a note otherwise) instead of leaving the numbers to be read as net.

    Every figure is per (strategy, CURRENCY): one row for each, and no rate
    is applied anywhere (2026-12, BUG-58; a strategy with a +100 USD and a
    +100 AUD round trip used to show 200.00). A fill's currency is the one
    recorded with it (every fill from 2026-12); an older fill takes the
    catalogue's currency for its conId when the universes give exactly one,
    and is ``unknown`` - a currency of its own - otherwise. A row states its
    ``currency`` unless its strategy's fills are all ``unknown``: that row
    has the keys it always had.
    """
    import pandas as pd
    from trader.container import Container
    from trader.data.currency_totals import UNKNOWN
    from trader.data.event_store import EventStore, fill_price_or_none

    cfg = Container.instance().config()
    duckdb_path = cfg.get('duckdb_path', '')
    if not duckdb_path:
        print_status('duckdb_path not configured', success=False)
        return

    # The catalogue's word on a conId whose fills recorded no currency: read
    # once, and only if such a fill exists. A conId the universes hold in two
    # currencies, or not at all, has no answer here ('').
    catalogue: dict = {}

    def _catalogue_currency(conid) -> str:
        if 'read' not in catalogue:
            catalogue['read'] = {}        # a catalogue that cannot be read answers nothing, once
            from trader.data.universe import UniverseAccessor
            accessor = UniverseAccessor(duckdb_path, cfg.get('universe_library', 'Universes'))
            listed: dict = {}
            for universe in accessor.get_all():
                for definition in universe.security_definitions:
                    currency = str(getattr(definition, 'currency', '') or '').strip().upper()
                    if currency:
                        listed.setdefault(int(definition.conId), set()).add(currency)
            catalogue['read'] = listed
        try:
            found = catalogue['read'].get(int(conid), set())
        except (TypeError, ValueError):
            return ''
        return next(iter(found)) if len(found) == 1 else ''

    store = EventStore(duckdb_path)
    report = store.realized_pnl_by_strategy(currency_of=_catalogue_currency)
    strategies = report['strategies']
    if not getattr(args, 'all', False):
        strategies = {k: v for k, v in strategies.items()
                      if k not in EventStore.NON_STRATEGY_TAGS}

    if not strategies:
        print_status(
            'No strategy-attributed fills yet. Fills are tagged from the first '
            'auto-executed trade after fill-tagging shipped; older fills carry '
            "'proposal' (view with --all).", success=True)
        return

    # Best-effort unrealized mark: current prices from the live portfolio.
    # return_type is required — PortfolioItem is a NamedTuple, which msgpack
    # flattens to a plain list on the wire; without reconstruction the
    # attribute reads below silently yield nothing.
    prices: dict = {}
    rpc_error: Optional[Exception] = None
    try:
        from ib_async.objects import PortfolioItem
        from trader.sdk import MMR as _MMR
        pmmr = _MMR(timeout=6).connect()
        items = pmmr._rpc.rpc(return_type=list[PortfolioItem]).get_portfolio()
        for item in (items or []):
            contract = getattr(item, 'contract', None)
            conid = int(getattr(contract, 'conId', 0) or 0)
            if conid:
                prices[conid] = fill_price_or_none(getattr(item, 'marketPrice', None))
    except Exception as e:
        rpc_error = e  # service down — the realized ledger is still available

    # One row per (strategy, currency): a strategy that traded two currencies
    # has two rows and no figure that adds them.
    per_currency = []
    for name in sorted(strategies):
        entry = strategies[name]
        if entry.get('mixed_currencies'):
            per_currency.extend((name, currency, bucket)
                                for currency, bucket in entry['by_currency'].items())
        else:
            per_currency.append((name, entry.get('currency'), entry))      # None: nothing known

    rows = []
    for name, currency, s in per_currency:
        open_qty = sum(lot['quantity'] for lot in s['open_lots'])
        unrealized = None
        if s['open_lots'] and prices:
            unrealized = 0.0
            for lot in s['open_lots']:
                mkt = prices.get(lot['conid'])
                basis = fill_price_or_none(lot['entry_price'])
                if mkt is None or basis is None:
                    unrealized = None
                    break
                unrealized += (mkt - basis) * lot['quantity']
        closed = s['closed_trades']
        rows.append({
            'strategy': name,
            **({} if currency is None else {'currency': currency}),
            'realized_today': (round(s['realized_today'], 2)
                               if s['realized_today'] is not None else None),
            'realized_total': (round(s['realized_total'], 2)
                               if s['realized_total'] is not None else None),
            'trades': closed,
            'win_rate': (f"{s['wins'] / closed:.0%}"
                         if closed and s['wins'] is not None else None),
            'unevaluable_trades': s.get('unevaluable_trades', 0),
            'open_qty': open_qty,
            'unrealized': round(unrealized, 2) if unrealized is not None else None,
        })

    # The ledger is price x quantity over fill events, and those events carry
    # no commission. Say so next to the numbers; the keys keep their names.
    commissions_note = ('not recorded in fill events — realized and unrealized '
                        'figures are gross (before commissions)')
    if _json_mode:
        print_dict({'strategies': strategies,
                    'unmatched_sells': report['unmatched_sells'],
                    'unevaluable_trades': report.get('unevaluable_trades', 0),
                    'pnl_basis': report.get('pnl_basis', 'gross'),
                    'commissions_included': report.get('commissions_included', False),
                    'commissions': commissions_note,
                    'rows': rows}, title='Strategy PnL')
        return
    display_rows = [{k: '-' if v is None else v for k, v in row.items()} for row in rows]
    # The currency column is shown as soon as one row has a currency to state.
    stated = any('currency' in row for row in rows)
    if stated:
        display_rows = [{'strategy': row['strategy'], 'currency': row.get('currency', UNKNOWN),
                         **{k: v for k, v in row.items() if k not in ('strategy', 'currency')}}
                        for row in display_rows]
    print_df(pd.DataFrame(display_rows),
             title='Per-strategy PnL (attributed fills; gross, before commissions; per currency)')
    console.print(f'[dim]commissions: {commissions_note}. '
                  "'trades' counts exit orders, not partial fills.[/dim]")
    if stated:
        console.print('[dim]every figure is in the currency of its row; nothing is converted or '
                      'added across currencies.[/dim]')
    if any(row.get('currency', UNKNOWN) == UNKNOWN for row in rows):
        console.print(f"[dim]currency {escape(str(UNKNOWN))} for {'some' if stated else 'these'} fills: recorded "
                      'before 2026-12 with a conId that is in no universe, or in universes of two '
                      "currencies. Their figures are in the instruments' own currencies, "
                      'unconverted.[/dim]')
    if report.get('unevaluable_trades'):
        console.print(f"[dim]{escape(str(report['unevaluable_trades']))} matched close(s) lack "
                      'a usable fill price or cost basis — affected PnL and '
                      'win rates are unavailable. Quantities remain matched.[/dim]')
    if report['unmatched_sells']:
        console.print(f"[dim]{escape(str(report['unmatched_sells']))} SELL fill(s) had no matching "
                      'attributed BUY (manual interleaving or pre-tagging fills) — '
                      'excluded from PnL.[/dim]')
    if report.get('excluded_fills'):
        console.print(f"[dim]{escape(str(report['excluded_fills']))} fill(s) annotated excluded "
                      "(see 'strategies fills') — not counted above.[/dim]")
    if rpc_error is not None:
        console.print(f'[dim]trader_service unreachable ({escape(str(rpc_error))}) — unrealized '
                      'marks unavailable; the realized ledger needs no service.[/dim]')
    elif not prices:
        console.print('[dim]no live portfolio positions to mark against — '
                      'unrealized shows "-".[/dim]')


def _handle_strategy_fills(args: argparse.Namespace):
    """List ORDER_FILLED events with ids — the handles for exclude-fill."""
    import pandas as pd
    from trader.container import Container
    from trader.data.event_store import EventStore, fill_price_or_none

    cfg = Container.instance().config()
    duckdb_path = cfg.get('duckdb_path', '')
    if not duckdb_path:
        print_status('duckdb_path not configured', success=False)
        return

    store = EventStore(duckdb_path)
    fills = store.list_fills(strategy=args.strategy, limit=args.limit)
    rows = [{
        'id': e.id,
        'time': str(e.timestamp)[:19],
        'strategy': e.strategy_name,
        'symbol': e.symbol,
        'action': e.action,
        'qty': e.quantity,
        'price': fill_price_or_none(
            e.price, price_evaluable=e.metadata.get('price_evaluable', True)),
        'excluded': bool(e.metadata.get('excluded')),
        'reason': e.metadata.get('exclude_reason', ''),
    } for e in fills]
    if _json_mode:
        print_dict({'fills': rows}, title='Fills')
        return
    display_rows = [{k: '-' if v is None else v for k, v in row.items()} for row in rows]
    print_df(pd.DataFrame(display_rows), title='Attributed fills (newest first)')


def _handle_fill_exclusion(args: argparse.Namespace, excluded: bool):
    from trader.container import Container
    from trader.data.event_store import EventStore

    cfg = Container.instance().config()
    duckdb_path = cfg.get('duckdb_path', '')
    if not duckdb_path:
        print_status('duckdb_path not configured', success=False)
        return

    store = EventStore(duckdb_path)
    reason = getattr(args, 'reason', '') or ''
    try:
        n = store.set_fill_exclusion(args.ids, excluded, reason)
    except ValueError as ex:
        print_status(str(ex), success=False)
        return
    verb = 'excluded from' if excluded else 'restored to'
    print_status(f'{n} fill(s) {verb} the PnL ledger', success=True)


def _configured_strategy_names() -> Optional[List[str]]:
    """The names in strategy_runtime.yaml; None when it cannot be read."""
    import yaml
    try:
        with open(_strategy_config_path(), 'r') as handle:
            entries = (yaml.safe_load(handle) or {}).get('strategies') or []
        return [str(entry['name']) for entry in entries]
    except Exception:
        return None


def _handle_strategy_signals(args: argparse.Namespace):
    """View recent signals from the event store."""
    import pandas as pd
    from trader.container import Container
    from trader.data.event_store import EventStore

    container = Container.instance()
    cfg = container.config()
    duckdb_path = cfg.get('duckdb_path', '')

    if not duckdb_path:
        print_status('duckdb_path not configured', success=False)
        return

    store = EventStore(duckdb_path)
    events = store.query_by_strategy(args.name, limit=args.limit)

    if not events:
        known = _configured_strategy_names()
        if known is not None and args.name not in known:
            print_status(f'No strategy named {args.name!r} is configured and no signal of one is recorded. '
                         f'Configured: {", ".join(known) or "none"}', success=False)
            return
        print_df(pd.DataFrame(), title=f'Signals: {args.name}')
        return

    rows = []
    for e in events:
        rows.append({
            'time': str(e.timestamp)[:19],
            'type': e.event_type.value,
            'conid': e.conid,
            'symbol': e.symbol,
            'action': e.action,
            'quantity': e.quantity,
            'price': e.price,
            'probability': e.signal_probability,
            'risk': e.signal_risk,
        })
    print_df(pd.DataFrame(rows), title=f'Signals: {args.name}')


def _handle_strategy_backtest(args: argparse.Namespace):
    """Backtest a deployed strategy by looking up its config."""
    import yaml

    name = args.name
    config_path = _strategy_config_path()

    if not config_path.exists():
        print_status(f'No strategy_runtime.yaml found', success=False)
        return

    with open(config_path, 'r') as f:
        # safe_load refuses Python-object tags — YAML-injection hardening.
        config = yaml.safe_load(f) or {}

    strategies = config.get('strategies', [])
    found = None
    for s in strategies:
        if s.get('name') == name:
            found = s
            break

    if not found:
        print_status(f'Strategy "{name}" not found in config', success=False)
        return

    # Build synthetic args for _handle_backtest
    bt_args = argparse.Namespace(
        strategy=found.get('module', f'strategies/{name}.py'),
        class_name=found.get('class_name', ''.join(w.capitalize() for w in name.split('_'))),
        conids=found.get('conids'),
        universe=found.get('universe'),
        days=args.days,
        capital=args.capital,
        bar_size=getattr(args, 'bar_size', None) or found.get('bar_size', '1 min'),
    )
    _handle_backtest(bt_args)


# ------------------------------------------------------------------
# Backtest handler (local-only, no service needed)
# ------------------------------------------------------------------

def _handle_backtests(args: argparse.Namespace):
    """List / show / compare / delete past backtest runs from the store."""
    import pandas as pd
    from trader.container import Container
    from trader.data.backtest_store import BacktestStore

    container = Container.instance()
    cfg = container.config()
    duckdb_path = cfg.get('duckdb_path', '')
    if not duckdb_path:
        print_status('duckdb_path not configured', success=False)
        return
    store = BacktestStore(duckdb_path)

    action = getattr(args, 'bts_action', None)

    if action in (None, 'list'):
        # For top-level `backtests` the filter args hang off args directly;
        # for `backtests list <flags>` they hang off the subparser. Prefer
        # whichever is set.
        strategy = getattr(args, 'strategy', None)
        limit = getattr(args, 'limit', 25)
        # argparse stores --sort-by as sort_by on the namespace
        sort_alias = getattr(args, 'sort_by', 'score') or 'score'
        descending = not getattr(args, 'asc', False)
        sort_column = _BTS_SORT_ALIASES.get(sort_alias, sort_alias)
        include_archived = getattr(args, 'include_archived', False)
        archived_only = getattr(args, 'archived_only', False)
        sweep_id = getattr(args, 'sweep_id', None)
        symbol_filter = getattr(args, 'symbol', None)
        if symbol_filter:
            symbol_filter = symbol_filter.upper()

        # --limit 0 or negative means "no cap" — pass None through to the
        # store so the SQL LIMIT clause is dropped entirely.
        effective_limit: Optional[int] = None if limit <= 0 else limit

        # When a symbol filter is active, the post-filter step would otherwise
        # discard most of the pool — pull everything and apply limit AFTER
        # filter+sort. UniverseAccessor lookup is cheap (<1ms per conId) so
        # the unbounded scan is fine even on 5k+ runs.
        store_limit: Optional[int] = None if symbol_filter else effective_limit

        try:
            if sort_column == _BTS_SCORE_SENTINEL:
                # Composite score is computed in Python (not a DB column), so
                # every run is ranked and the list is cut afterwards. A pool
                # of the newest runs left the best run of a 495-cell sweep out
                # of its own leaderboard when it had finished early.
                records = store.list(
                    strategy_class=strategy,
                    limit=None,
                    sort_by='created_at',
                    descending=True,
                    include_archived=include_archived,
                    archived_only=archived_only,
                    sweep_id=sweep_id,
                    with_detail=False,
                )
                records.sort(
                    key=_bt_composite_score,
                    reverse=descending,
                )
                # If symbol_filter is set we'll truncate after filtering;
                # otherwise truncate now.
                if not symbol_filter and effective_limit is not None:
                    records = records[:effective_limit]
            else:
                records = store.list(
                    strategy_class=strategy,
                    limit=store_limit,
                    sort_by=sort_column,
                    descending=descending,
                    include_archived=include_archived,
                    archived_only=archived_only,
                    sweep_id=sweep_id,
                    with_detail=False,
                )
        except ValueError as ex:
            print_status(str(ex), success=False)
            return

        if symbol_filter:
            # Build a conid -> symbol map ONCE by walking every universe
            # and indexing its security_definitions. This is O(universes ×
            # symbols) but uses N+1 DuckDB queries instead of one per
            # record × conid (which on a 5000-row history times out the
            # CLI). Map is case-insensitive on the value side.
            conid_to_symbol: Dict[int, str] = {}
            try:
                from trader.container import Container
                from trader.data.universe import UniverseAccessor
                _cfg = Container.instance().config()
                _accessor = UniverseAccessor(
                    _cfg.get('duckdb_path', ''),
                    _cfg.get('universe_library', 'Universes'),
                )
                for _uni_name in _accessor.list_universes():
                    try:
                        _uni = _accessor.get(_uni_name)
                        for _sd in (_uni.security_definitions or []):
                            try:
                                conid_to_symbol[int(_sd.conId)] = (_sd.symbol or '').upper()
                            except (TypeError, ValueError):
                                continue
                    except Exception:
                        continue
            except Exception:
                conid_to_symbol = {}

            def _record_has_symbol(rec) -> bool:
                for cid in (rec.conids or []):
                    try:
                        if conid_to_symbol.get(int(cid)) == symbol_filter:
                            return True
                    except (TypeError, ValueError):
                        continue
                return False

            records = [r for r in records if _record_has_symbol(r)]
            # Now apply the user-requested limit on the filtered set.
            if effective_limit is not None:
                records = records[:effective_limit]

        if _json_mode:
            # Reuse the conid->symbol map already built for symbol_filter when
            # present; otherwise build it on demand for output enrichment.
            # Falling back to None keeps payload size bounded if the universe
            # DB is unreachable.
            _payload_conid_map = locals().get('conid_to_symbol') or {}
            if not _payload_conid_map:
                try:
                    from trader.container import Container
                    from trader.data.universe import UniverseAccessor
                    _cfg2 = Container.instance().config()
                    _ua = UniverseAccessor(
                        _cfg2.get('duckdb_path', ''),
                        _cfg2.get('universe_library', 'Universes'),
                    )
                    for _u in _ua.list_universes():
                        try:
                            for _sd in (_ua.get(_u).security_definitions or []):
                                try:
                                    _payload_conid_map[int(_sd.conId)] = (_sd.symbol or '').upper()
                                except (TypeError, ValueError):
                                    pass
                        except Exception:
                            pass
                except Exception:
                    pass

            def _syms_for(rec) -> List[str]:
                out: List[str] = []
                for cid in (rec.conids or []):
                    try:
                        s = _payload_conid_map.get(int(cid))
                    except (TypeError, ValueError):
                        s = None
                    out.append(s or f'?({cid})')
                return out

            print(_json_dumps({
                'data': [
                    {
                        'id': r.id,
                        'class_name': r.class_name,
                        'bar_size': r.bar_size,
                        'start_date': str(r.start_date),
                        'end_date': str(r.end_date),
                        'conids': r.conids,
                        # `symbols`: stable list of resolved tickers in the
                        # same order as conids. Lets agents filter / search
                        # without a second lookup.
                        'symbols': _syms_for(r),
                        'params': r.params or {},
                        'total_trades': r.total_trades,
                        'total_return': r.total_return,
                        'sharpe_ratio': r.sharpe_ratio,
                        'max_drawdown': r.max_drawdown,
                        'win_rate': r.win_rate,
                        'final_equity': r.final_equity,
                        'note': r.note,
                        'archived': r.archived,
                        'sweep_id': r.sweep_id,
                    }
                    for r in records
                ],
                'title': 'Backtest History',
            }))
            return

        if not records:
            print_status('No backtest runs recorded yet — run `backtest ...` first.', success=False)
            return

        # Card view: one Panel per run with colored metric lines.
        if getattr(args, 'card', False):
            _print_backtest_cards(
                records, sort_column=sort_column, descending=descending,
                include_archived=include_archived, archived_only=archived_only,
            )
            return

        # Rich-rendered table with per-cell coloring. Green = strong signal
        # by industry heuristic; yellow = marginal; red = bad; default =
        # neutral / not applicable.
        from rich.table import Table
        from rich.text import Text

        title = _bt_history_title(
            sort_column, descending,
            include_archived=include_archived,
            archived_only=archived_only,
        )
        # Compact view — drop period (shown in `backtests show`) and
        # win_rate (ambiguous on its own; shown in `show` paired with pf).
        # Explicit narrow widths so nothing gets aggressively truncated.
        table = Table(title=title, show_lines=False, pad_edge=False)
        table.add_column('id',      justify='right', no_wrap=True, width=4)
        table.add_column('class',   no_wrap=True, width=16)
        table.add_column('trades',  justify='right', no_wrap=True, width=6)
        table.add_column('return',  justify='right', no_wrap=True, width=7)
        table.add_column('sharpe',  justify='right', no_wrap=True, width=6)
        table.add_column('sortino', justify='right', no_wrap=True, width=7)
        table.add_column('calmar',  justify='right', no_wrap=True, width=6)
        table.add_column('max_dd',  justify='right', no_wrap=True, width=7)
        table.add_column('pf',      justify='right', no_wrap=True, width=5)
        table.add_column('exp_bps', justify='right', no_wrap=True, width=8)
        table.add_column('t_in_mkt', justify='right', no_wrap=True, width=5)
        table.add_column('note',    overflow='ellipsis', width=22)

        def _metric_cell(value, classifier, formatter):
            return Text(formatter(value), style=_bt_style(classifier, value))

        for r in records:
            pf = r.profit_factor
            pf_display = '∞' if pf > 1e15 else f'{pf:.2f}'
            strong = _bt_row_is_strong(r)
            archived = getattr(r, 'archived', False)
            id_text = Text(str(r.id), style=('bold green' if strong else ''))
            class_display = r.class_name
            if strong:
                class_display = f'✓ {class_display}'
            if archived:
                # Archived takes visual priority over the strong checkmark —
                # a row the user has explicitly hidden should read as
                # suppressed, not as a candidate.
                class_display = f'⊘ {class_display}'

            class_style = 'dim' if archived else ('bold green' if strong else '')
            table.add_row(
                id_text,
                Text(class_display, style=class_style),
                _metric_cell(r.total_trades, _bt_class_trades, lambda v: f'{v}'),
                _metric_cell(r.total_return, _bt_class_return, lambda v: f'{v:+.2%}'),
                _metric_cell(r.sharpe_ratio, _bt_class_sharpe, lambda v: f'{v:+.2f}'),
                _metric_cell(r.sortino_ratio, _bt_class_sortino, lambda v: f'{v:+.2f}'),
                _metric_cell(r.calmar_ratio, _bt_class_calmar, lambda v: f'{v:.2f}'),
                _metric_cell(r.max_drawdown, _bt_class_max_dd, lambda v: f'{v:.2%}'),
                Text(pf_display, style=_bt_style(_bt_class_pf, pf)),
                _metric_cell(r.expectancy_bps, _bt_class_exp_bps, lambda v: f'{v:+.1f}'),
                Text(f'{r.time_in_market_pct:.0%}',
                     style=_bt_style(_bt_class_tim, r.time_in_market_pct)),
                Text((r.note or '')[:20]),
            )
        console.print(table)
        console.print(
            '[dim]Colors: [bold green]green[/] = strong by practitioner '
            'threshold, [yellow]yellow[/] = marginal, [red]red[/] = weak. '
            'Trade count [red]red[/] when < 20 (other metrics unreliable at '
            'that sample size). [bold green]✓ bold-green row[/] = 4+ quality '
            'metrics strong AND ≥ 30 trades — candidate worth investigating.[/]'
        )
        return

    if action == 'show':
        r = store.get(args.run_id)
        if not r:
            print_status(f'Backtest run #{args.run_id} not found', success=False)
            return

        pf = r.profit_factor
        pf_display = '∞' if pf > 1e15 else f'{pf:.2f}'
        wr_display = f'{r.win_rate:.2%}' if r.total_trades > 0 else 'n/a (no trades)'

        if _json_mode:
            detail = {
                'id':                   r.id,
                'created_at':           str(r.created_at)[:19],
                'class_name':           r.class_name,
                'strategy_path':        r.strategy_path,
                'code_hash':            (r.code_hash or '')[:16],
                'conids':               r.conids,
                'symbols':              _format_conids_with_symbols(r.conids),
                'universe':             r.universe or '',
                'bar_size':             r.bar_size,
                'period':               f'{str(r.start_date)[:10]} → {str(r.end_date)[:10]}',
                'initial_capital':      r.initial_capital,
                'fill_policy':          r.fill_policy,
                'slippage_bps':         r.slippage_bps,
                'commission_per_share': r.commission_per_share,
                'commission':           _bt_commission_shown(r),
                'params':               r.params or {},
                'total_trades':         r.total_trades,
                'total_return':         r.total_return,
                'sharpe_ratio':         r.sharpe_ratio,
                'sortino_ratio':        r.sortino_ratio,
                'calmar_ratio':         r.calmar_ratio,
                'max_drawdown':         r.max_drawdown,
                'profit_factor':        'inf' if pf > 1e15 else r.profit_factor,
                'expectancy_bps':       r.expectancy_bps,
                'win_rate':             r.win_rate if r.total_trades > 0 else None,
                'time_in_market_pct':   r.time_in_market_pct,
                'final_equity':         r.final_equity,
                'trades_stored':        bool(r.trades_json),
                'note':                 r.note or '',
                'archived':             bool(getattr(r, 'archived', False)),
                'sweep_id':             getattr(r, 'sweep_id', None),
            }
            stats, stats_reason = _compute_bt_stats(r)
            stats_data = {
                # n_trades / n_round_trips / n_exits / n_lots / n_fills /
                # trade_unit: the run's total_trades counts every fill incl.
                # pyramid adds; the tests below are per EXIT.
                **_bt_trade_count_fields(stats),
                'n_bar_returns':         stats.n_bar_returns,
                'probabilistic_sharpe':  stats.psr,
                't_stat':                stats.t_stat,
                'p_value':               stats.p_value,
                # Self-describing names are preferred. The bare aliases
                # stay for back-compat (see backtests confidence handler
                # for the matching change).
                'mean_trade_pnl_ci_lo_dollars': stats.return_ci_lo,
                'mean_trade_pnl_ci_hi_dollars': stats.return_ci_hi,
                'return_ci_lo':          stats.return_ci_lo,    # deprecated alias
                'return_ci_hi':          stats.return_ci_hi,    # deprecated alias
                'sharpe_ratio_ci_lo_annualized': stats.sharpe_ci_lo,
                'sharpe_ratio_ci_hi_annualized': stats.sharpe_ci_hi,
                'sharpe_ci_lo':          stats.sharpe_ci_lo,    # deprecated alias
                'sharpe_ci_hi':          stats.sharpe_ci_hi,    # deprecated alias
                'pnl_skew':              stats.pnl_skew,
                'pnl_excess_kurtosis':   stats.pnl_excess_kurtosis,
                'losing_streak_actual':  stats.losing_streak_actual,
                'losing_streak_mc_95':   stats.losing_streak_mc_95,
                'unavailable_reason':    stats_reason,
            }
            payload = {
                **detail,
                'statistical_confidence': stats_data,
            }
            # Raw arrays can be MB-scale on 1-min × 365d runs. Most
            # callers never need them (the persisted DB row is the
            # source of truth); include only on explicit --include-raw.
            if getattr(args, 'include_raw', False):
                payload['trades_json'] = r.trades_json
                payload['equity_curve_json'] = r.equity_curve_json
            print(_json_dumps({'data': payload}))
            return

        # Rich detail — colored metric values matching the list view's
        # classifiers, plus a static "inputs" section and a "results"
        # section with the heuristic-colored numbers.
        from rich.table import Table
        from rich.text import Text as _Text

        strong = _bt_row_is_strong(r)
        header_style = 'bold green' if strong else 'bold'
        from rich import box as _box
        tbl = Table(
            title=_Text(f'Backtest Run #{r.id}{"  ✓" if strong else ""}',
                        style=header_style),
            show_header=False, box=_box.ROUNDED, pad_edge=False,
        )
        tbl.add_column('field', style='dim', no_wrap=True, width=22)
        tbl.add_column('value')

        def add(label, value, style=None):
            tbl.add_row(_cell(label), _Text(str(value), style=style or ''))

        def add_metric(label, value, classifier, formatter):
            try:
                style = _STYLE_FOR_CLASS.get(classifier(float(value)), '')
            except (TypeError, ValueError):
                style = ''
            tbl.add_row(_cell(label), _Text(formatter(value), style=style))

        # --- Inputs ---
        add('id',                   r.id)
        add('created_at',           str(r.created_at)[:19])
        add('class_name',           r.class_name, 'bold')
        add('strategy_path',        r.strategy_path)
        add('code_hash',            (r.code_hash or '')[:16])
        add('conids',               _format_conids_with_symbols(r.conids))
        add('universe',             r.universe or '—')
        add('bar_size',             r.bar_size)
        add('period',               f'{str(r.start_date)[:10]} → {str(r.end_date)[:10]}')
        add('initial_capital',      f'{r.initial_capital:,.2f}')
        add('fill_policy',          r.fill_policy)
        add('slippage_bps',         r.slippage_bps)
        add('commission',           _bt_commission_shown(r))
        # Render param overrides as "K=V, K=V" on a single line when there
        # are any — the full dict form is visually noisy and most runs
        # have only 2-3 overrides. Empty params stay as "—" for scanning.
        if r.params:
            params_line = ', '.join(f'{k}={v}' for k, v in sorted(r.params.items()))
            add('params', params_line)
        else:
            add('params', '—')

        # --- Separator ---
        tbl.add_row(_Text('── results ──', style='bold cyan'), '')

        # --- Results with classifier-driven color ---
        add_metric('total_trades',    r.total_trades,     _bt_class_trades,   lambda v: f'{int(v)}')
        add_metric('total_return',    r.total_return,     _bt_class_return,   lambda v: f'{v:+.2%}')
        add_metric('sharpe_ratio',    r.sharpe_ratio,     _bt_class_sharpe,   lambda v: f'{v:+.2f}')
        add_metric('sortino_ratio',   r.sortino_ratio,    _bt_class_sortino,  lambda v: f'{v:+.2f}')
        add_metric('calmar_ratio',    r.calmar_ratio,     _bt_class_calmar,   lambda v: f'{v:.2f}')
        add_metric('max_drawdown',    r.max_drawdown,     _bt_class_max_dd,   lambda v: f'{v:.2%}')
        # profit_factor special-case for ∞
        pf_style = _bt_style(_bt_class_pf, pf)
        tbl.add_row('profit_factor', _Text(pf_display, style=pf_style))
        add_metric('expectancy_bps', r.expectancy_bps,   _bt_class_exp_bps,  lambda v: f'{v:+.1f} bps')
        add('win_rate',              wr_display)  # ambiguous alone — no color
        add_metric('time_in_market', r.time_in_market_pct, _bt_class_tim,    lambda v: f'{v:.1%}')
        add('final_equity',          f'{r.final_equity:,.2f}')
        add('trades_stored',         bool(r.trades_json))
        add('note',                  r.note or '—')
        if getattr(r, 'archived', False):
            add('status', '⊘ archived (hidden from default list)', style='dim')

        # --- Statistical confidence section ---
        _append_stat_confidence_rows(tbl, r, add)

        console.print(tbl)
        if strong:
            console.print(
                '[dim]✓ This run has 4+ quality metrics in the green threshold '
                'and ≥ 30 trades — a real candidate.[/]'
            )
        return

    if action == 'confidence':
        # Compact bulk read of the stat-confidence block across N runs.
        # Designed for LLMs post-sweep: full `show` payloads include the
        # multi-MB trades_json blob per run — a 10-run batch of `show`
        # is ~170 MB of text that the caller only uses the 500-byte
        # confidence block from. This endpoint delivers just that block
        # (plus minimal identifying fields) for bulk decision-making.
        rows: List[Dict[str, Any]] = []
        for rid in args.run_ids:
            rec = store.get(rid)
            if rec is None:
                rows.append({'run_id': rid, 'error': 'not found'})
                continue
            stats, reason = _compute_bt_stats(rec)
            pf = rec.profit_factor
            rows.append({
                'run_id': rec.id,
                'sweep_id': rec.sweep_id,
                'class_name': rec.class_name,
                'symbols': _format_conids_with_symbols(rec.conids),
                'params': rec.params or {},
                'period': f'{str(rec.start_date)[:10]} → {str(rec.end_date)[:10]}',
                'summary': {
                    'total_trades': rec.total_trades,
                    'total_return': rec.total_return,
                    'sharpe_ratio': rec.sharpe_ratio,
                    'sortino_ratio': rec.sortino_ratio,
                    'profit_factor': (
                        'inf' if pf > 1e15 else rec.profit_factor
                    ),
                    'expectancy_bps': rec.expectancy_bps,
                    'max_drawdown': rec.max_drawdown,
                },
                'statistical_confidence': {
                    **_bt_trade_count_fields(stats),
                    'n_bar_returns': stats.n_bar_returns,
                    'probabilistic_sharpe': stats.psr,
                    't_stat': stats.t_stat,
                    'p_value': stats.p_value,
                    # Bootstrap 95% CI on **mean per-trade P&L in $**.
                    # The new self-describing field names are preferred —
                    # the bare ``return_ci_*`` aliases stay for back-compat
                    # with prior consumers but are deprecated.
                    'mean_trade_pnl_ci_lo_dollars': stats.return_ci_lo,
                    'mean_trade_pnl_ci_hi_dollars': stats.return_ci_hi,
                    'return_ci_lo': stats.return_ci_lo,           # deprecated alias
                    'return_ci_hi': stats.return_ci_hi,           # deprecated alias
                    # Bootstrap 95% CI on **annualized Sharpe ratio** —
                    # multiplied by sqrt(bars_per_year) to match the run\'s
                    # headline ``summary.sharpe_ratio``. CI should bracket
                    # the point estimate; if it doesn\'t there\'s a data
                    # issue (e.g. equity curve mostly zeroes from rare-trade
                    # strategy or insufficient n_bar_returns < 30).
                    'sharpe_ratio_ci_lo_annualized': stats.sharpe_ci_lo,
                    'sharpe_ratio_ci_hi_annualized': stats.sharpe_ci_hi,
                    'sharpe_ci_lo': stats.sharpe_ci_lo,           # deprecated alias
                    'sharpe_ci_hi': stats.sharpe_ci_hi,           # deprecated alias
                    'pnl_skew': stats.pnl_skew,
                    'pnl_excess_kurtosis': stats.pnl_excess_kurtosis,
                    'losing_streak_actual': stats.losing_streak_actual,
                    'losing_streak_mc_95': stats.losing_streak_mc_95,
                    'unavailable_reason': reason,
                },
            })
        if any('error' in row for row in rows):
            _set_exit_code(1)
        if _json_mode:
            print(_json_dumps(
                {'data': rows, 'title': 'Backtest Confidence Batch'}))
            return
        # Rich output for humans: one row per run, colored by PSR band.
        from rich.table import Table
        from rich.text import Text as _Text
        from rich import box as _box
        tbl = Table(
            title=f'Confidence — {len(rows)} run(s)',
            box=_box.ROUNDED, pad_edge=False, show_lines=False,
        )
        tbl.add_column('id', justify='right', width=5)
        tbl.add_column('class', no_wrap=True, width=20)
        tbl.add_column('params', overflow='ellipsis', width=28)
        tbl.add_column('PSR', justify='right', width=7)
        tbl.add_column('p_val', justify='right', width=7)
        tbl.add_column('return CI', justify='right', width=18)
        tbl.add_column('skew', justify='right', width=6)
        tbl.add_column('kurt', justify='right', width=6)
        shared = _settings_all_runs_share([row['params'] for row in rows if 'error' not in row])
        for row in rows:
            if 'error' in row:
                tbl.add_row(_cell(str(row['run_id'])), _Text('not found', style='red'),
                             '', '', '', '', '', '')
                continue
            sc = row['statistical_confidence']
            p_str = ', '.join(f'{k}={v}' for k, v in sorted((row['params'] or {}).items()) if k not in shared)
            psr = sc['probabilistic_sharpe']
            if psr is None:
                psr_cell = _Text('—', style='dim')
            else:
                style = (
                    'bold green' if psr >= 0.95
                    else 'green' if psr >= 0.80
                    else 'yellow' if psr >= 0.50
                    else 'red'
                )
                psr_cell = _Text(f'{psr:.1%}', style=style)
            p_val = sc['p_value']
            p_cell = _Text('—' if p_val is None else f'{p_val:.4f}',
                            style=('green' if p_val is not None and p_val < 0.05 else 'yellow' if p_val is not None and p_val < 0.10 else 'red') if p_val is not None else 'dim')
            ci_lo, ci_hi = sc['return_ci_lo'], sc['return_ci_hi']
            if ci_lo is None:
                ci_cell = _Text('—', style='dim')
            else:
                ci_style = (
                    'green' if ci_lo > 0
                    else 'red' if ci_hi < 0
                    else 'yellow'
                )
                ci_cell = _Text(f'[{ci_lo:+.2f}, {ci_hi:+.2f}]', style=ci_style)
            skew = sc['pnl_skew']
            kurt = sc['pnl_excess_kurtosis']
            tbl.add_row(
                _cell(str(row['run_id'])), _cell(row['class_name']), _cell(p_str),
                psr_cell, p_cell, ci_cell,
                f'{skew:+.2f}' if skew is not None else '—',
                f'{kurt:+.2f}' if kurt is not None else '—',
            )
        console.print(tbl)
        _say_what_every_run_shares(shared)
        return

    if action == 'compare':
        records = [store.get(rid) for rid in args.run_ids]
        missing = [rid for rid, rec in zip(args.run_ids, records) if rec is None]
        if missing:
            print_status(f'Run(s) not found: {missing}', success=False)
            return
        rows = []
        for r in records:
            pf = r.profit_factor
            pf_display = '∞' if pf > 1e15 else f'{pf:.2f}'
            wr_display = f'{r.win_rate:.2%}' if r.total_trades > 0 else 'n/a'
            rows.append({
                'id': r.id,
                'class': r.class_name,
                'symbols': _format_conids_with_symbols(r.conids),
                'period': f'{str(r.start_date)[:10]}→{str(r.end_date)[:10]}',
                'trades': r.total_trades,
                'return': f'{r.total_return:+.2%}',
                'sharpe': f'{r.sharpe_ratio:.2f}',
                'sortino': f'{r.sortino_ratio:.2f}',
                'calmar': f'{r.calmar_ratio:.2f}',
                'max_dd': f'{r.max_drawdown:.2%}',
                'pf': pf_display,
                'exp_bps': f'{r.expectancy_bps:+.1f}',
                'win': wr_display,
                't_in_mkt': f'{r.time_in_market_pct:.0%}',
                'code': (r.code_hash or '')[:8],
                'note': (r.note or '')[:20],
            })
        if _json_mode:
            print(_json_dumps({'data': rows, 'title': 'Backtest Comparison'}))
            return
        # A column per run and a row per figure: sixteen columns side by side
        # left the run's own number blank on a terminal of 150.
        print_df(pd.DataFrame([{'run': figure, **{f"#{row['id']}": str(row[figure]) for row in rows}}
                               for figure in rows[0] if figure != 'id' and any(str(row[figure]) for row in rows)]),
                 title='Backtest Comparison')
        return

    if action == 'delete':
        ok = store.delete(args.run_id)
        if ok:
            print_status(f'Deleted backtest run #{args.run_id}')
        else:
            print_status(f'Run #{args.run_id} not found', success=False)
        return

    if action in ('archive', 'unarchive'):
        archive = action == 'archive'
        ids = args.run_ids
        affected = store.set_archived(ids, archived=archive)
        verb = 'Archived' if archive else 'Unarchived'
        if affected == len(ids):
            print_status(f'{verb} {affected} run(s): {ids}')
        elif affected == 0:
            print_status(f'No runs updated — ids {ids} either not found '
                          f'or already in target state', success=False)
        else:
            # Partial success — surface which ids were already in target state.
            print_status(
                f'{verb} {affected} of {len(ids)} run(s); the rest were '
                f'already {"archived" if archive else "active"}',
            )
        return

    if action in ('help', 'metrics'):
        _print_backtest_metrics_help()
        return

    print_status(f'Unknown backtests action: {action}', success=False)


# --- backtests list: per-metric quality classification -----------------
# Each classifier returns 'good' (green), 'ok' (yellow), 'bad' (red), or
# 'neutral' (default). Thresholds come from practitioner heuristics —
# documented in _BACKTEST_METRIC_HELP — and are conservative (a green
# label means the number is a real positive signal, not "the best I've
# seen today").

def _bt_class_return(v):    return 'good' if v > 0.05 else ('ok' if v > 0 else 'bad')
def _bt_class_sharpe(v):    return 'good' if v > 2.0 else ('ok' if v > 1.0 else ('bad' if v < 0 else 'neutral'))
def _bt_class_sortino(v):   return 'good' if v > 2.5 else ('ok' if v > 1.5 else ('bad' if v < 0 else 'neutral'))
def _bt_class_calmar(v):
    # Calmar is 0 on zero-drawdown runs — that's neutral, not bad.
    if v == 0: return 'neutral'
    return 'good' if v > 1.5 else ('ok' if v > 0.5 else 'bad')
def _bt_class_max_dd(v):
    # More negative = worse. 0 is neutral (could mean "no drawdown" or "no trades").
    if v == 0: return 'neutral'
    return 'good' if v > -0.03 else ('ok' if v > -0.10 else 'bad')
def _bt_class_pf(v):
    # ∞ is stored as 1e18 sentinel — all-winners, but a small sample gets
    # here too, so only label "good" if paired with other signals.
    if v > 1e15: return 'ok'
    if v == 0:  return 'neutral'
    return 'good' if v > 2.0 else ('ok' if v > 1.2 else 'bad')
def _bt_class_exp_bps(v):   return 'good' if v > 5 else ('bad' if v < -5 else 'ok')
def _bt_class_trades(n):
    # Statistical reliability heuristic — below ~30 round-trips most other
    # metrics are noise. Color the trade count so users see immediately
    # when a run is too small to trust.
    if n >= 50: return 'good'
    if n >= 20: return 'ok'
    return 'bad'
def _bt_class_tim(v):
    # Selective 20–70% in-market is typical for good systematic strategies.
    if 0.20 <= v <= 0.70: return 'good'
    if 0.10 <= v <= 0.90: return 'ok'
    return 'neutral'

_STYLE_FOR_CLASS = {
    'good':    'bold green',
    'ok':      'yellow',
    'bad':     'red',
    'neutral': '',
}


def _bt_style(classifier, value):
    """Return a Rich style string for the given value + classifier."""
    try:
        cls = classifier(float(value))
    except (TypeError, ValueError):
        return ''
    return _STYLE_FOR_CLASS.get(cls, '')


def _bt_row_is_strong(r):
    """A backtest is 'strong' if 4+ quality metrics are green AND the
    trade count is statistically reliable. Used to bold the row ID."""
    trades_ok = r.total_trades >= 30
    if not trades_ok:
        return False
    quality_classes = [
        _bt_class_sharpe(r.sharpe_ratio),
        _bt_class_sortino(r.sortino_ratio),
        _bt_class_calmar(r.calmar_ratio),
        _bt_class_pf(r.profit_factor),
        _bt_class_exp_bps(r.expectancy_bps),
        _bt_class_return(r.total_return),
    ]
    return sum(1 for c in quality_classes if c == 'good') >= 4


def _bt_composite_score(r) -> float:
    """Single-number quality ranking for a backtest, used only to order the
    history list so the most promising runs float to the top.

    Weighted blend of sortino, profit_factor, expectancy_bps, total_return,
    and max_drawdown, each clipped to a sensible band so no single metric
    dominates. The whole thing is then multiplied by a *reliability* factor
    that penalises low trade counts — a 5-trade run with sharpe 10 is luck,
    not edge, and shouldn't outrank a 300-trade run with sharpe 3.

    Not a decision metric. Use the individual numbers (and `backtests show`)
    when judging whether to paper-trade a strategy.
    """
    trades = r.total_trades or 0
    if trades < 10:
        reliability = 0.2
    elif trades < 30:
        reliability = 0.6
    elif trades < 100:
        reliability = 0.9
    else:
        reliability = 1.0

    def _clip(x, lo, hi):
        return max(lo, min(hi, x))

    sortino = r.sortino_ratio or 0.0
    pf = r.profit_factor or 0.0
    # Treat infinity (no losers) as "just good, not exceptional" — often a
    # tiny sample. Cap at 3.0 so one lucky outlier can't dominate.
    pf_eff = 2.0 if pf > 1e15 else _clip(pf, 0.0, 3.0)
    exp_bps = r.expectancy_bps or 0.0
    ret = r.total_return or 0.0
    dd = r.max_drawdown or 0.0

    score = (
        0.30 * _clip(sortino / 3.0, -2.0, 2.0)
        + 0.20 * (pf_eff - 1.0)
        + 0.20 * _clip(exp_bps / 30.0, -2.0, 2.0)
        + 0.15 * _clip(ret / 0.10, -2.0, 2.0)
        + 0.15 * _clip(1.0 - abs(dd) / 0.15, -1.0, 1.0)
    )
    return score * reliability


# Sentinel returned by _BTS_SORT_ALIASES for the composite-score sort. The
# score isn't a column in the DB — we fetch rows ordered by created_at and
# re-sort in Python.
_BTS_SCORE_SENTINEL = '__score__'


def _parse_backtest_param_args(
    params_json: Optional[str],
    param_kv: List[str],
) -> Dict[str, Any]:
    """Merge ``--params '{...}'`` JSON and repeated ``--param KEY=VALUE``
    flags into a single dict. ``--param`` entries take precedence so users
    can override a single key without rewriting the whole JSON.

    Values from KEY=VALUE are returned as strings — the backtester's
    ``_coerce_param`` converts them to the class-attr type at apply time.
    Raises ``ValueError`` with a clear message on malformed input so the
    failure happens before a 3-minute backtest runs.
    """
    merged: Dict[str, Any] = {}
    if params_json:
        try:
            decoded = json.loads(params_json)
        except json.JSONDecodeError as ex:
            raise ValueError(f"--params is not valid JSON: {ex}")
        if not isinstance(decoded, dict):
            raise ValueError(
                f"--params must be a JSON object, got {type(decoded).__name__}"
            )
        merged.update(decoded)
    for entry in param_kv:
        if '=' not in entry:
            raise ValueError(
                f"--param expects KEY=VALUE, got {entry!r}"
            )
        key, _, value = entry.partition('=')
        key = key.strip()
        if not key:
            raise ValueError(f"--param has empty key: {entry!r}")
        merged[key] = value
    return merged


def _curve_periods_per_year(curve) -> Optional[float]:
    """Periods/year implied by a stored equity curve's timestamp spacing.

    Median spacing of ~a day or more => daily points (252/yr). Finer spacing
    => None (the caller keeps the bar-size annualisation). Unreadable => None.
    """
    import pandas as pd
    try:
        ts = pd.to_datetime([p['timestamp'] for p in curve], utc=True, errors='coerce')
    except (KeyError, TypeError):
        return None
    ts = ts.dropna()
    if len(ts) < 3:
        return None
    deltas = pd.Series(ts).diff().dt.total_seconds().dropna()
    deltas = deltas[deltas > 0]
    if deltas.empty:
        return None
    if float(deltas.median()) >= 20 * 3600:
        return 252.0
    return None


def _bt_trade_count_fields(stats) -> Dict[str, Any]:
    """The trade counts of a statistical-confidence block, each by name.

    Three different things are called "trades" (audit 2026-11-14, B4.5):
    FILLS (the run's ``total_trades``: every BUY and SELL, a pyramid add
    included), FIFO LOTS, and EXITS (closing orders). The per-trade tests
    (t-test, bootstrap CI on mean P&L, skew/kurtosis, losing streak) are per
    EXIT — lots closed by one exit are not independent samples — so
    ``n_trades`` and its older alias ``n_round_trips`` are the exit count.
    Both keys are kept for existing consumers.
    """
    return {
        'n_trades':      stats.n_trades,
        'n_round_trips': stats.n_trades,
        'n_exits':       stats.n_exits,
        'n_lots':        stats.n_lots,
        'n_fills':       stats.n_fills,
        'trade_unit':    'exit',
    }


def _bt_result_count_fields(result) -> Dict[str, int]:
    """``n_fills`` / ``n_exits`` / ``n_lots`` of a just-finished backtest.

    Reported beside ``total_trades`` (which is the fill count for a
    per-instrument run) so a reader does not have to know which of the three
    a number called "trades" is.
    """
    from trader.simulation.backtest_stats import trade_counts
    counts = trade_counts([{
        'timestamp': str(t.timestamp), 'conid': t.conid, 'action': str(t.action),
        'quantity': t.quantity, 'price': t.price, 'commission': t.commission,
    } for t in (result.trades or [])])
    return {'n_fills': counts.n_fills, 'n_exits': counts.n_exits, 'n_lots': counts.n_lots}


def _market_session_label(phase: str) -> str:
    """The `market-hours` Session column: what is trading besides the regular
    session, which the Status column already states."""
    return {'regular': 'regular', 'extended': '[yellow]pre/post-market[/yellow]',
            'overnight': '[yellow]overnight[/yellow]', 'closed': 'closed'}.get(phase, '')


def _bt_commission_shown(record) -> str:
    """The commission rule a stored run was charged; a run without the stamp
    is from before there was one, and says so."""
    return (record.params or {}).get('_commission') or (
        f'{record.commission_per_share:g}/share, no minimum per order '
        f'(a run from before minimums were charged)')


def _bt_session_bar_fields(result) -> Dict[str, int]:
    """``session_bars_not_replayed``: stored bars a run left out because the
    live runtime never shows them to a strategy (the US overnight session, the
    ASX opening-auction minute). Absent when there were none, so a run on a
    store without such bars reads exactly as before."""
    dropped = (getattr(result, 'diagnostics', None) or {}).get('session_bars_dropped') or {}
    total = sum(int(count) for count in dropped.values())
    return {'session_bars_not_replayed': total} if total else {}


def _compute_bt_stats(record):
    """Compute the statistical-confidence bundle for a stored backtest
    run. Returns ``(stats, reason)`` where ``stats`` is the
    :class:`BacktestStats` dataclass (may contain Nones), and ``reason``
    is either ``None`` or a short human string explaining why key fields
    are missing (e.g. "run without --save-trades").
    """
    import numpy as np
    from trader.simulation.backtest_stats import compute_all
    from trader.simulation.backtester import Backtester

    # Parse persisted JSON blobs, tolerating empty strings.
    trades = None
    if record.trades_json:
        try:
            trades = json.loads(record.trades_json)
        except (ValueError, TypeError):
            trades = None

    bar_returns = None
    curve_periods_per_year = None
    if record.equity_curve_json:
        try:
            curve = json.loads(record.equity_curve_json)
            values = np.array([float(p['value']) for p in curve], dtype=float)
            if len(values) >= 2:
                bar_returns = np.diff(values) / values[:-1]
            curve_periods_per_year = _curve_periods_per_year(curve)
        except (ValueError, TypeError, KeyError):
            bar_returns = None

    # Annualisation factor — mirrors Backtester._bars_per_year so the
    # Sharpe bootstrap CI is on the same scale as the stored sharpe_ratio.
    try:
        from trader.objects import BarSize
        # bar_size is persisted as the display string ('1 min', '1 day'). BarSize
        # is an IntEnum, so BarSize('1 min') ALWAYS raises — the annualisation was
        # silently pinned to 252 for every run. parse_str is the correct decoder.
        bar_size_enum = BarSize.parse_str(record.bar_size) if record.bar_size else BarSize.Days1
        bars_per_year = Backtester._bars_per_year(bar_size_enum)
    except Exception:
        bars_per_year = 252.0
    # The stored equity curve is usually DECIMATED (equity_decimation: daily),
    # so its returns are per-day even for a 1-min run. Annualising daily
    # returns by sqrt(1-min bars/yr) inflated the Sharpe CI ~20x
    # (run 2946: [-9.8, 62.4] around a 1.39 headline). Use the curve's own
    # spacing when it can be read.
    if curve_periods_per_year is not None:
        bars_per_year = curve_periods_per_year

    stats = compute_all(trades, bar_returns, bars_per_year=bars_per_year)

    reason = None
    if not record.trades_json and not record.equity_curve_json:
        reason = 'run without --save-trades — re-run to enable statistical tests'
    elif stats.n_trades == 0 and stats.n_bar_returns == 0:
        reason = 'no usable trade or equity data in saved run'

    return stats, reason


def _append_stat_confidence_rows(tbl, record, add) -> None:
    """Append the "── statistical confidence ──" section to the rich
    detail table for ``backtests show``. Pulls stats via
    :func:`_compute_bt_stats` and colors each row by its practitioner
    threshold so readers can scan for green/yellow/red at a glance.
    """
    from rich.text import Text as _Text

    stats, reason = _compute_bt_stats(record)
    tbl.add_row(_Text('── confidence ──', style='bold cyan'), '')

    if reason:
        tbl.add_row('', _Text(reason, style='dim italic'))
        return

    # PSR — single highest-signal "is it real?" metric.
    if stats.psr is not None:
        if stats.psr >= 0.95:
            style = 'bold green'
        elif stats.psr >= 0.80:
            style = 'green'
        elif stats.psr >= 0.50:
            style = 'yellow'
        else:
            style = 'red'
        tbl.add_row(
            'prob_sharpe > 0',
            _Text(
                f'{stats.psr:.1%}  (n={stats.n_bar_returns} bar returns)',
                style=style,
            ),
        )
    else:
        tbl.add_row('prob_sharpe > 0', _Text('insufficient bar data', style='dim'))

    # t-test
    if stats.p_value is not None:
        if stats.p_value < 0.01:
            style = 'bold green'
        elif stats.p_value < 0.05:
            style = 'green'
        elif stats.p_value < 0.10:
            style = 'yellow'
        else:
            style = 'red'
        t_display = f't={stats.t_stat:+.2f}   p={stats.p_value:.4f}'
        tbl.add_row('t-test (mean pnl)', _Text(t_display, style=style))
    else:
        tbl.add_row('t-test (mean pnl)', _Text('insufficient trades', style='dim'))

    # Bootstrap CI on mean per-trade P&L (dollar units)
    if stats.return_ci_lo is not None:
        if stats.return_ci_lo > 0:
            style = 'green'
        elif stats.return_ci_hi < 0:
            style = 'red'
        else:
            style = 'yellow'  # CI straddles zero → edge not statistically distinguishable
        tbl.add_row(
            'return 95% CI',
            _Text(
                f'[${stats.return_ci_lo:+,.2f}, ${stats.return_ci_hi:+,.2f}] per trade',
                style=style,
            ),
        )
    else:
        tbl.add_row('return 95% CI', _Text('need ≥ 10 trades', style='dim'))

    # Bootstrap CI on annualised Sharpe
    if stats.sharpe_ci_lo is not None:
        if stats.sharpe_ci_lo > 1.0:
            style = 'green'
        elif stats.sharpe_ci_lo > 0.0:
            style = 'yellow'
        else:
            style = 'red'
        tbl.add_row(
            'sharpe 95% CI',
            _Text(
                f'[{stats.sharpe_ci_lo:+.2f}, {stats.sharpe_ci_hi:+.2f}]',
                style=style,
            ),
        )
    else:
        tbl.add_row('sharpe 95% CI', _Text('need ≥ 30 bar returns', style='dim'))

    # Distribution shape (skew + excess kurt)
    if stats.pnl_skew is not None:
        # Negative skew + high kurt is the blow-up signature.
        skew_bad = stats.pnl_skew < -0.5
        kurt_bad = (stats.pnl_excess_kurtosis or 0) > 5.0
        if skew_bad and kurt_bad:
            style = 'bold red'
            tag = '⚠ negative skew + fat tails: blow-up risk'
        elif skew_bad:
            style = 'red'
            tag = 'negative skew: occasional large losers'
        elif kurt_bad:
            style = 'yellow'
            tag = 'fat tails: outsized single-trade moves'
        elif stats.pnl_skew > 0.2:
            style = 'green'
            tag = 'positive skew: winners run, losers cut'
        else:
            style = ''
            tag = 'roughly symmetric'
        tbl.add_row(
            'pnl distribution',
            _Text(
                f'skew={stats.pnl_skew:+.2f}  excess_kurt={stats.pnl_excess_kurtosis:+.2f}  — {tag}',
                style=style,
            ),
        )
    else:
        tbl.add_row('pnl distribution', _Text('need ≥ 3 trades', style='dim'))

    # Losing streak vs MC
    if stats.losing_streak_actual is not None:
        actual = stats.losing_streak_actual
        mc95 = stats.losing_streak_mc_95 or 0
        if actual > mc95:
            style = 'red'
            tag = f'worse than random (MC 95th pct = {mc95:.0f})'
        elif actual > 0.75 * mc95:
            style = 'yellow'
            tag = f'near the MC 95th pct ({mc95:.0f}) — losses cluster a bit'
        else:
            style = 'green'
            tag = f'within random expectation (MC 95th pct = {mc95:.0f})'
        tbl.add_row(
            'losing streak',
            _Text(f'{actual} trades — {tag}', style=style),
        )
    else:
        tbl.add_row('losing streak', _Text('need ≥ 5 trades', style='dim'))


def _format_conids_with_symbols(conids) -> str:
    """Render a list of conIds as ``SYMBOL (conId)`` using the local universe
    DB, falling back to a bare conId when the symbol isn't resolvable locally.

    Used by ``backtests show`` / ``compare`` so the user sees *which
    instruments* a run was executed on, not just opaque integers. If the
    universe DB isn't available at all (fresh install, no data_service run
    yet) this degrades gracefully to the raw list.
    """
    if not conids:
        return '—'
    try:
        from trader.container import Container
        from trader.data.universe import UniverseAccessor
        cfg = Container.instance().config()
        accessor = UniverseAccessor(
            cfg.get('duckdb_path', ''),
            cfg.get('universe_library', 'Universes'),
        )
    except Exception:
        return str(list(conids))

    parts = []
    for cid in conids:
        try:
            matches = accessor.resolve_universe(int(cid), first_only=True)
            if matches:
                _, sd = matches[0]
                parts.append(f'{sd.symbol} ({cid})')
                continue
        except Exception:
            pass
        parts.append(f'? ({cid})')
    return ', '.join(parts)


def _bt_history_title(
    sort_column: str,
    descending: bool,
    include_archived: bool = False,
    archived_only: bool = False,
) -> str:
    """Build the `backtests` list/card header line — wording matches the
    sort mode so we don't claim "best first" when it's actually
    chronological, and signals the archive filter so the user isn't
    confused about missing rows."""
    if sort_column == _BTS_SCORE_SENTINEL:
        base = (
            'Backtest History — ranked by quality score '
            f'({"best first" if descending else "worst first"})'
        )
    elif sort_column == 'created_at':
        base = (
            f'Backtest History — sorted by {sort_column} '
            f'({"newest first" if descending else "oldest first"})'
        )
    else:
        base = (
            f'Backtest History — sorted by {sort_column} '
            f'({"high→low" if descending else "low→high"})'
        )
    if archived_only:
        return f'{base}  [archived only]'
    if include_archived:
        return f'{base}  [incl. archived]'
    return base

# --- backtests list: sort-column aliases --------------------------------
# User-friendly alias → actual backtest_runs column name (or the score
# sentinel). Accepted as ``--sort-by`` choices on ``backtests list``.
_BTS_SORT_ALIASES = {
    'score': _BTS_SCORE_SENTINEL, 'quality': _BTS_SCORE_SENTINEL,
    'best': _BTS_SCORE_SENTINEL,
    'time': 'created_at', 'created': 'created_at', 'created_at': 'created_at',
    'return': 'total_return', 'total_return': 'total_return',
    'sharpe': 'sharpe_ratio', 'sharpe_ratio': 'sharpe_ratio',
    'sortino': 'sortino_ratio', 'sortino_ratio': 'sortino_ratio',
    'calmar': 'calmar_ratio', 'calmar_ratio': 'calmar_ratio',
    'pf': 'profit_factor', 'profit_factor': 'profit_factor',
    'expectancy': 'expectancy_bps', 'expectancy_bps': 'expectancy_bps', 'exp': 'expectancy_bps',
    'win': 'win_rate', 'win_rate': 'win_rate',
    'max_dd': 'max_drawdown', 'max_drawdown': 'max_drawdown', 'drawdown': 'max_drawdown',
    'trades': 'total_trades', 'total_trades': 'total_trades',
    'time_in_market': 'time_in_market_pct', 'tim': 'time_in_market_pct',
}


# --- Metric reference ---------------------------------------------------

_BACKTEST_METRIC_HELP = [
    # (name, what it measures, good threshold, when it lies)
    (
        'total_return',
        'Cumulative return over the backtest period: (final_equity / initial_capital) - 1.',
        'Positive is a necessary but nowhere-near-sufficient signal. Compare to buy-and-hold.',
        'Dominated by one big winning day on short windows. Annualization would distort it.',
    ),
    (
        'sharpe_ratio',
        'Annualized return divided by annualized standard deviation of returns. Classic risk-adjusted metric.',
        '> 1.0 decent, > 2.0 good, > 3.0 suspicious or exceptional.',
        'Treats upside volatility as bad (dumb for asymmetric strategies). Meaningless on < ~30 bars. Ignores tail risk.',
    ),
    (
        'sortino_ratio',
        'Like Sharpe but the denominator is downside-only std — only losses count as "bad volatility". Better for asymmetric P&L.',
        '> 1.5 decent, > 2.5 good. Roughly Sharpe × 1.4 on symmetric returns.',
        'Same short-window noise problem as Sharpe. Can look great when there are few losing days even if wins are tiny.',
    ),
    (
        'calmar_ratio',
        'total_return / |max_drawdown|. "Dollars of edge per dollar of worst drawdown." Raw form — NOT annualized, so comparable across window lengths.',
        '> 1.0 means you earned more than your worst loss. > 3.0 is notably good.',
        'A backtest with no drawdown reports 0 or ∞. Short windows often have no meaningful drawdown yet.',
    ),
    (
        'max_drawdown',
        'Worst peak-to-trough percentage decline in equity. Always ≤ 0.',
        'Better than −10% for long-horizon equity strategies. > −20% means you\'ll be tempted to turn it off at the wrong moment.',
        'A short backtest may not have seen a real drawdown yet. Doesn\'t reflect recovery time.',
    ),
    (
        'profit_factor',
        'Gross wins / |gross losses|, summed across round-trip P&Ls. The single number most practitioners read first.',
        '> 1 profitable, > 1.5 decent, > 2 robust edge, > 3 rare.',
        'A few huge winners inflate it. Watch trade count — 10-trade samples aren\'t reliable.',
    ),
    (
        'expectancy_bps',
        'Average round-trip P&L as basis points of entry notional. What the strategy has to survive against real-world frictions.',
        'Needs to clear your round-trip slippage + commissions with margin. +3 bps is OK, +10 bps is good, +30 bps+ is great.',
        'Very high expectancy on low-turnover is fine; very high expectancy on high-turnover means you probably optimized against the backtester\'s fill model.',
    ),
    (
        'win_rate',
        'Fraction of closed round-trips that finished positive. Rendered "n/a" when there are no trades.',
        'Meaningless alone. A 40% win rate is great if payoff is 3:1; a 70% win rate is terrible if payoff is 1:3.',
        'Looks good on strategies that cut winners early and let losers run. Always pair with profit_factor.',
    ),
    (
        'time_in_market_pct',
        'Fraction of bars during which at least one position was open.',
        'Tells you whether edge comes from being always-on (boring, probably index-like) or selective (more interesting). 20–60% is typical for systematic strategies.',
        'Not a quality metric by itself — context only. A 100% time-in-market strategy with Sharpe 2 is basically long-only.',
    ),
    (
        'total_trades',
        'Count of BUY and SELL fills — so a full round-trip is 2 trades.',
        'Low trade counts (< 30) mean most other metrics are statistical noise.',
        'High turnover amplifies slippage/commission exposure — always cross-check with expectancy_bps.',
    ),
    (
        'final_equity',
        'Cash + mark-to-market positions at the end of the backtest.',
        'Just your starting capital × (1 + total_return).',
        'Nothing hidden here; listed for at-a-glance readability in `backtests show`.',
    ),
]


def _print_backtest_cards(
    records,
    sort_column: str,
    descending: bool,
    include_archived: bool = False,
    archived_only: bool = False,
) -> None:
    """Render a list of BacktestRecords as card panels — one panel per run
    with colored metric lines, border color reflecting overall strength.
    Mirrors the portfolio card view in spirit: dense, scannable, readable
    in narrow terminals.
    """
    from rich.columns import Columns
    from rich.console import Group
    from rich.panel import Panel
    from rich.text import Text

    title = Text(
        _bt_history_title(
            sort_column, descending,
            include_archived=include_archived,
            archived_only=archived_only,
        ),
        style='bold',
    )

    def _fmt(value, classifier, fmt):
        """Styled Text for a metric value."""
        try:
            style = _STYLE_FOR_CLASS.get(classifier(float(value)), '')
        except (TypeError, ValueError):
            style = ''
        return Text(fmt(value), style=style)

    panels = []
    for r in records:
        pf = r.profit_factor
        pf_display = '∞' if pf > 1e15 else f'{pf:.2f}'
        strong = _bt_row_is_strong(r)
        archived = getattr(r, 'archived', False)

        # Border color: archived dominates — a soft-deleted run should read
        # as suppressed regardless of whether the metrics look good. Otherwise:
        # green when strong, red if clearly bad, yellow for marginal.
        if archived:
            border = 'grey50'
        elif strong:
            border = 'green'
        elif r.total_return < 0 or r.sharpe_ratio < 0:
            border = 'red'
        else:
            border = 'yellow'

        body = Text()

        # Fixed column widths so right-hand label always starts at the same
        # column regardless of left-hand value length. Without this, shorter
        # values (e.g. `1.75`) pull the right label leftward while longer
        # ones (`+1.98%`) push it right, producing a jagged card.
        LEFT_VAL_W = 8

        def _pad_to(text_obj: Text, width: int) -> Text:
            gap = width - len(text_obj.plain)
            if gap > 0:
                text_obj.append(' ' * gap)
            return text_obj

        def row(label, value_text, extra_label=None, extra_value=None):
            body.append(f'  {label:<9} ', style='dim')
            vt = value_text if isinstance(value_text, Text) else Text(str(value_text))
            if extra_label is not None:
                body.append_text(_pad_to(vt.copy(), LEFT_VAL_W))
                body.append(f'  {extra_label:<9} ', style='dim')
                body.append_text(
                    extra_value if isinstance(extra_value, Text)
                    else Text(str(extra_value)))
            else:
                body.append_text(vt)
            body.append('\n')

        # Row 1: period (alone — 21 chars won't fit alongside a second column
        # inside the 44-wide panel, so it gets its own line).
        period = f'{str(r.start_date)[:10]}→{str(r.end_date)[:10]}'
        row('period', period)

        # Row 2: trades (alone — sample-size deserves prominence; a small
        # trade count red-flags the whole row).
        row('trades', _fmt(r.total_trades, _bt_class_trades, lambda v: f'{v}'))

        # Row 3: return + time_in_market
        row('return',
            _fmt(r.total_return, _bt_class_return, lambda v: f'{v:+.2%}'),
            't_in_mkt',
            _fmt(r.time_in_market_pct, _bt_class_tim, lambda v: f'{v:.0%}'))

        # Row 3: sharpe + sortino
        row('sharpe',
            _fmt(r.sharpe_ratio, _bt_class_sharpe, lambda v: f'{v:+.2f}'),
            'sortino',
            _fmt(r.sortino_ratio, _bt_class_sortino, lambda v: f'{v:+.2f}'))

        # Row 4: calmar + max_dd
        row('calmar',
            _fmt(r.calmar_ratio, _bt_class_calmar, lambda v: f'{v:.2f}'),
            'max_dd',
            _fmt(r.max_drawdown, _bt_class_max_dd, lambda v: f'{v:.2%}'))

        # Row 5: profit_factor + expectancy_bps
        pf_text = Text(pf_display, style=_bt_style(_bt_class_pf, pf))
        row('pf', pf_text,
            'exp_bps',
            _fmt(r.expectancy_bps, _bt_class_exp_bps, lambda v: f'{v:+.1f}'))

        # Row 6: note + code_hash (dim)
        if r.note:
            body.append(f'  note      ', style='dim')
            body.append(r.note[:30], style='italic')
            body.append('\n')
        if r.code_hash:
            body.append(f'  code      ', style='dim')
            body.append(r.code_hash[:10], style='dim')

        if archived:
            # Leading ⊘ means "hidden from default list" — reads consistently
            # with the table view's marker.
            panel_title = (
                f'[dim]#{escape(str(r.id))} ⊘ {escape(str(r.class_name))}  {escape(str(r.bar_size))}[/]'
            )
        else:
            strong_mark = '✓ ' if strong else ''
            panel_title = (
                f'[bold]#{escape(str(r.id))}[/] {strong_mark}[bold]{escape(str(r.class_name))}[/]  '
                f'[dim]{escape(str(r.bar_size))}[/]'
            )
        panels.append(Panel(body, title=panel_title, border_style=border, width=44))

    console.print(Group(
        Text(''),
        title,
        Text(''),
        Columns(panels, padding=(0, 1)),
    ))


def _print_backtest_metrics_help():
    """Render the backtest metric reference as a Rich table."""
    from rich.table import Table

    if _json_mode:
        print(_json_dumps({
            'data': [
                {'metric': name, 'what': what, 'good': good, 'watch_out': watch}
                for name, what, good, watch in _BACKTEST_METRIC_HELP
            ],
            'title': 'Backtest Metrics Reference',
        }))
        return

    table = Table(title='Backtest Metrics Reference — what each number tells you', show_lines=True)
    table.add_column('metric', style='bold cyan', no_wrap=True)
    table.add_column('what it measures', style='white')
    table.add_column('good', style='green')
    table.add_column('where it lies', style='yellow')
    for name, what, good, watch in _BACKTEST_METRIC_HELP:
        table.add_row(_cell(name), _cell(what), _cell(good), _cell(watch))
    console.print(table)
    console.print(
        "\n[dim]Heuristic: a strategy worth paper-trading usually has "
        "profit_factor > 1.5, sortino > 1.5, and expectancy_bps that "
        "comfortably clears your real-world round-trip costs. "
        "Sharpe alone is the worst single metric to optimize — too easy to game.[/dim]"
    )


def _handle_sweep(args: argparse.Namespace):
    """Top-level dispatcher for `mmr sweep {run,list,show,watch}`."""
    action = getattr(args, 'sweep_action', None)
    if action == 'run':
        _handle_sweep_run(args)
    elif action == 'list':
        _handle_sweep_list(args)
    elif action == 'show':
        _handle_sweep_show(args)
    elif action == 'overfit':
        _handle_sweep_overfit(args)
    elif action == 'watch':
        _handle_sweep_watch(args)
    else:
        print_status(
            'Usage: sweep run <manifest.yaml> | sweep list | sweep show <id> | sweep watch <id>',
            success=False,
        )


def _resolve_sym_to_conid(accessor, symbol: str) -> Optional[int]:
    """Resolve a ticker to its local-DB conId via UniverseAccessor.
    Returns None if unresolvable — caller decides whether that's fatal."""
    try:
        matches = accessor.resolve_universe(symbol, first_only=True)
    except Exception:
        return None
    if not matches:
        return None
    _universe, sd = matches[0]
    return int(sd.conId)


def _freshness_check(
    conids: List[int], max_staleness_days: int = 3,
) -> List[Dict[str, Any]]:
    """Return a list of ``{conid, last_bar}`` entries for conids whose
    most-recent bar in the local DuckDB is older than ``max_staleness_days``.

    Empty list means "everything is fresh enough". We check the `1 day`
    bar series only — even for 1-min sweeps, having yesterday's daily
    bar means the 1-min feed is probably also caught up.

    Only a row with a close is a bar. The IB worker also stores an all-NULL
    "the source had nothing for this day" marker per empty day, and the
    newest of those used to be read as the series' last bar: a conid whose
    real bars ended weeks ago passed as current.
    """
    from trader.container import Container
    from trader.data.bar_staleness import sessions_behind
    from trader.data.data_access import TickStorage
    from trader.objects import BarSize

    cfg = Container.instance().config()
    storage = TickStorage(cfg.get('history_duckdb_path', ''))
    tick = storage.get_tickdata(BarSize.Days1)

    stale = []
    for cid in conids:
        try:
            df = tick.read(int(cid))
        except Exception as ex:
            stale.append({'conid': int(cid), 'last_bar': None,
                           'reason': f'read error: {ex}'})
            continue
        markers = 0
        if df is not None and len(df) and 'close' in df.columns:
            rows = len(df)
            df = df[df['close'].notna()]
            markers = rows - len(df)
        if df is None or len(df) == 0:
            stale.append({'conid': int(cid), 'last_bar': None,
                           'reason': (f'no data ({markers} no-data marker row(s), no bar)'
                                      if markers else 'no data')})
            continue
        last_ts = df.index.max()
        # Weekday sessions behind, via the same helper `data status` uses. The
        # old comparison dropped the bar's timezone (keeping the wall clock,
        # moving the instant) and counted calendar days, so a series current
        # through Friday looked three days stale on a Monday and could refuse
        # a sweep on perfectly good data.
        behind = sessions_behind(last_ts)
        if behind is None or behind > max_staleness_days:
            stale.append({
                'conid': int(cid),
                'last_bar': str(last_ts)[:10],
                'reason': (f'{behind} trading session(s) behind '
                           f'(limit {max_staleness_days})' if behind is not None
                           else 'last bar timestamp unreadable'),
            })
    return stale


def _sweep_commission(i: int, value: Any) -> Optional[str]:
    """A manifest's ``commission``, refused here rather than by every child."""
    if value is None:
        return None
    from trader.simulation.commission import parse_commission
    try:
        parse_commission(str(value))
    except ValueError as exc:
        raise ValueError(f'sweeps[{i}].commission: {exc}') from None
    return str(value)


def _sweep_manifest_validate(manifest: Any) -> List[Dict[str, Any]]:
    """Validate + canonicalise a parsed sweep-manifest YAML.

    Expected shape::

        sweeps:
          - name: <str>
            strategy: <path>
            class: <ClassName>
            # exactly one of symbols/conids/universe:
            symbols: [SPY, QQQ, ...]   |  conids: [1, 2, ...]  |  universe: portfolio
            param_grid: {KEY: [v1, v2, ...], ...}   # optional; empty = single run w/ defaults
            days: 365                                 # default 365
            bar_size: "1 min"                         # default "1 min"
            concurrency: 8                            # default auto (cpu-1)
            note: "..."                               # optional
            live_semantics: true                      # optional; AutoExecutor semantics
            commission: "0.005:1:1%"                  # optional; as `backtest --commission`

    Returns the list of *validated* sweep dicts. Raises ValueError with
    the offending sweep + field on any problem."""
    if not isinstance(manifest, dict) or 'sweeps' not in manifest:
        raise ValueError("manifest must be a YAML dict with top-level 'sweeps' list")
    sweeps = manifest['sweeps']
    if not isinstance(sweeps, list) or not sweeps:
        raise ValueError("'sweeps' must be a non-empty list")

    cleaned: List[Dict[str, Any]] = []
    for i, raw in enumerate(sweeps):
        if not isinstance(raw, dict):
            raise ValueError(f"sweeps[{i}] must be a dict, got {type(raw).__name__}")
        for required in ('name', 'strategy', 'class'):
            if not raw.get(required):
                raise ValueError(f"sweeps[{i}] missing required field {required!r}")
        # Exactly one symbol source.
        sources = sum(1 for k in ('symbols', 'conids', 'universe') if raw.get(k))
        if sources != 1:
            raise ValueError(
                f"sweeps[{i}] must have exactly one of "
                f"'symbols', 'conids', or 'universe' "
                f"(got {sources})"
            )
        pg = raw.get('param_grid') or {}
        if pg and not isinstance(pg, dict):
            raise ValueError(f"sweeps[{i}].param_grid must be a dict")
        for k, v in pg.items():
            if not isinstance(v, list) or not v:
                raise ValueError(
                    f"sweeps[{i}].param_grid[{k}] must be a non-empty list"
                )
        cleaned.append({
            'name': raw['name'],
            'strategy': raw['strategy'],
            'class': raw['class'],
            'symbols': raw.get('symbols'),
            'conids': raw.get('conids'),
            'universe': raw.get('universe'),
            'param_grid': pg,
            'days': int(raw.get('days', 365)),
            'bar_size': raw.get('bar_size', '1 min'),
            'concurrency': raw.get('concurrency'),  # None = auto-tune
            'note': raw.get('note', ''),
            'live_semantics': bool(raw.get('live_semantics', False)),
            'execution_mode': raw.get('execution_mode'),  # explicit mode wins
            'commission': _sweep_commission(i, raw.get('commission')),
        })
    return cleaned


def _resolve_strategy_path(raw: str) -> str:
    """Resolve a strategy path to an absolute file path.

    Sweep manifests typically use relative paths like
    ``strategies/foo.py``. The sweep parent's subprocess launches don't
    pin a cwd, so the relative resolution falls through to ``getcwd()``
    — for a containerised ``mmr`` invocation that's usually
    ``/home/trader``, NOT the mmr install root where ``strategies/``
    actually lives. The result: every child reports "strategy module
    not found", exits 0 with ``{"success": false, ...}``, and the
    sweep parent sees a JSON response with no ``run_id`` and records
    1080 silent ``persist_failed`` outcomes.

    Try, in order: as-is (works for absolute paths), cwd-relative,
    mmr-install-root-relative. Return the first that exists; otherwise
    return as-is and let the child fail loudly with a clear message.
    """
    import os
    if os.path.isabs(raw) and os.path.exists(raw):
        return raw
    cwd_try = os.path.abspath(raw)
    if os.path.exists(cwd_try):
        return cwd_try
    # mmr root = parent of the `trader/` package dir
    import trader
    mmr_root = os.path.dirname(os.path.dirname(os.path.abspath(trader.__file__)))
    install_try = os.path.join(mmr_root, raw)
    if os.path.exists(install_try):
        return install_try
    return raw


def _expand_sweep_jobs(
    sweep: Dict[str, Any], accessor,
) -> List[Dict[str, Any]]:
    """Expand a single validated sweep into concrete per-(symbol, param)
    job dicts. Resolves symbols → conids via the local universe DB; raises
    ValueError on unresolvable symbols."""
    import itertools

    if sweep.get('universe'):
        uni = accessor.get(sweep['universe'])
        if not uni:
            raise ValueError(f"universe {sweep['universe']!r} not found")
        symbol_conids = [(sd.symbol, int(sd.conId)) for sd in uni.security_definitions]
    elif sweep.get('conids'):
        symbol_conids = [(str(c), int(c)) for c in sweep['conids']]
    else:  # symbols
        resolved = []
        unresolved = []
        for sym in sweep['symbols']:
            cid = _resolve_sym_to_conid(accessor, sym)
            if cid is None:
                unresolved.append(sym)
            else:
                resolved.append((sym, cid))
        if unresolved:
            raise ValueError(
                f"sweep {sweep['name']!r}: could not resolve symbols "
                f"{unresolved} — add to a universe or pass conids directly"
            )
        symbol_conids = resolved

    grid = sweep.get('param_grid') or {}
    if grid:
        keys = list(grid.keys())
        value_lists = [grid[k] for k in keys]
        param_combos = [dict(zip(keys, combo))
                         for combo in itertools.product(*value_lists)]
    else:
        param_combos = [{}]  # single "run with defaults" job

    strategy_abs = _resolve_strategy_path(sweep['strategy'])
    jobs = []
    for symbol, cid in symbol_conids:
        for params in param_combos:
            jobs.append({
                'sweep_name': sweep['name'],
                'symbol': symbol,
                'strategy': strategy_abs,
                'class_name': sweep['class'],
                'conids': [cid],
                'days': sweep['days'],
                'bar_size': sweep['bar_size'],
                'params': params,
                'note': sweep['note'],
                'live_semantics': bool(sweep.get('live_semantics', False)),
                'execution_mode': sweep.get('execution_mode'),
                'commission': sweep.get('commission'),
            })
    return jobs


def _handle_sweep_run(args: argparse.Namespace):
    import datetime as dt
    import hashlib
    import os
    import pathlib
    from trader.container import Container
    from trader.data.backtest_store import BacktestStore, SweepRecord
    from trader.data.universe import UniverseAccessor

    manifest_path = pathlib.Path(args.manifest).expanduser()
    if not manifest_path.exists():
        print_status(f'manifest not found: {manifest_path}', success=False)
        return
    try:
        import yaml as _yaml
        manifest_yaml = manifest_path.read_text()
        manifest = _yaml.safe_load(manifest_yaml)
        sweep_specs = _sweep_manifest_validate(manifest)
    except ValueError as ex:
        print_status(f'manifest invalid: {ex}', success=False)
        return
    except Exception as ex:
        print_status(f'manifest load failed: {ex}', success=False)
        return

    # Share a single universe accessor across all sweeps in the manifest.
    cfg = Container.instance().config()
    duckdb_path = cfg.get('duckdb_path', '')
    accessor = UniverseAccessor(duckdb_path, cfg.get('universe_library', 'Universes'))
    bstore = BacktestStore(duckdb_path)

    # Expand everything up front so `--dry-run` has the full plan.
    per_sweep_plans: List[Dict[str, Any]] = []
    try:
        for spec in sweep_specs:
            jobs = _expand_sweep_jobs(spec, accessor)
            per_sweep_plans.append({'spec': spec, 'jobs': jobs})
    except ValueError as ex:
        print_status(str(ex), success=False)
        return

    # Auto-tune concurrency: cpu_count - 1 to leave room for other processes
    # (e.g. a running trader_service). Cap at 16 to avoid DuckDB write thrash.
    def _auto_concurrency(requested) -> int:
        if args.concurrency is not None:
            return max(1, int(args.concurrency))
        if requested is not None:
            return max(1, int(requested))
        cpu = os.cpu_count() or 4
        return max(1, min(16, cpu - 1))

    # Dry-run: expand + estimate, exit.
    if args.dry_run:
        total_jobs = sum(len(p['jobs']) for p in per_sweep_plans)
        # Rough estimate: 90s/job per core at 1-min/365d on a precompute
        # strategy. This is deliberately conservative for the UI.
        est_per_job_seconds = 90
        total_cpu_seconds = total_jobs * est_per_job_seconds
        # Effective wall time if you ran each sweep at its own concurrency.
        # In whole rounds: one job takes a job's time however many could run
        # beside it.
        wall_seconds = sum(
            math.ceil(len(p['jobs']) / _auto_concurrency(p['spec']['concurrency'])) * est_per_job_seconds
            for p in per_sweep_plans
        )
        plan: Dict[str, Any] = {
            'manifest': str(manifest_path),
            'total_jobs': total_jobs,
            'est_cpu_seconds': total_cpu_seconds,
            'est_wall_seconds': int(wall_seconds),
            # A path that is not there fails every one of its jobs.
            'missing_strategies': sorted({
                str(p['spec'].get('strategy')) for p in per_sweep_plans
                if not Path(_resolve_strategy_path(str(p['spec'].get('strategy')))).exists()}),
            'sweeps': [
                {
                    'name': p['spec']['name'],
                    'jobs': len(p['jobs']),
                    'concurrency': _auto_concurrency(p['spec']['concurrency']),
                }
                for p in per_sweep_plans
            ],
        }
        if _json_mode:
            print(_json_dumps({'data': plan, 'title': 'Sweep Dry-run'}))
            _set_exit_code(1 if plan['missing_strategies'] else 0)
            return
        console.print(f'[bold]Dry-run: {escape(str(manifest_path.name))}[/]')
        console.print(f'  total jobs: {total_jobs}')
        console.print(f'  est CPU-time: up to {total_cpu_seconds / 60:.1f} min '
                       f'(~{est_per_job_seconds}s/job ×{total_jobs}: a year of 1-min bars; a short window takes seconds)')
        console.print(f'  est wall time: up to {wall_seconds / 60:.1f} min')
        for s in plan['sweeps']:
            console.print(
                f'  • {escape(str(s["name"])):<30} {escape(str(s["jobs"])):>4} jobs  '
                f'concurrency={escape(str(s["concurrency"]))}'
            )
        for path in plan['missing_strategies']:
            print_status(f'strategy module not found: {path} - every job of its sweep would fail', success=False)
        return

    # Freshness guard — check every conid touched by every sweep.
    if not args.skip_freshness:
        all_conids = sorted({
            c for p in per_sweep_plans for j in p['jobs'] for c in j['conids']
        })
        stale = _freshness_check(all_conids)
        if stale:
            summary = ', '.join(
                f'conid={s["conid"]} last={s["last_bar"]}'
                for s in stale[:5]
            )
            more = '' if len(stale) <= 5 else f' (+{len(stale)-5} more)'
            print_status(
                f'{len(stale)} conid(s) have stale data: {summary}{more}. '
                f'Refusing to run — rerun with --skip-freshness to override '
                f'or pull fresh data first.', success=False,
            )
            return

    # Execute each sweep sequentially (sweeps themselves are typically
    # small N; jobs within a sweep are what parallelize).
    import asyncio
    import signal
    previous = signal.getsignal(signal.SIGINT)
    try:
        asyncio.run(_run_sweeps_async(
            manifest_yaml, per_sweep_plans,
            bstore=bstore, auto_concurrency=_auto_concurrency,
        ))
    finally:
        # The sweep's own handler stops that sweep's children; left in place
        # it would swallow the next Ctrl-C at the prompt.
        if previous is not None and signal.getsignal(signal.SIGINT) is not previous:
            signal.signal(signal.SIGINT, previous)


async def _run_sweeps_async(
    manifest_yaml: str,
    plans: List[Dict[str, Any]],
    *,
    bstore,
    auto_concurrency,
) -> None:
    """Run every sweep in the manifest, writing a digest when done."""
    import asyncio
    import hashlib
    import os
    import signal
    import datetime as dt
    from trader.data.backtest_store import SweepRecord

    # SIGINT: let in-flight subprocess jobs finish and write what they can.
    # A second one stops them.
    cancel_requested = {'flag': False}
    running: Set[Any] = set()

    def _on_sigint(*_a):
        if cancel_requested['flag']:
            if not _json_mode:
                console.print(f'\n[yellow]SIGINT again — stopping {len(running)} '
                              f'running job(s)...[/]')
            for proc in list(running):
                try:
                    os.killpg(proc.pid, signal.SIGTERM)     # each leads its own group
                except (ProcessLookupError, PermissionError):
                    pass                    # it ended by itself in this moment
            return
        cancel_requested['flag'] = True
        if not _json_mode:
            console.print(
                '\n[yellow]SIGINT received — waiting for in-flight jobs '
                'to finish, then exiting gracefully (again to stop them)...[/]'
            )

    try:
        signal.signal(signal.SIGINT, _on_sigint)
    except (ValueError, AttributeError):
        # Not in the main thread — skip handler installation.
        pass

    for plan in plans:
        spec = plan['spec']
        jobs = plan['jobs']
        concurrency = auto_concurrency(spec['concurrency'])
        config_hash = hashlib.sha256(
            json.dumps(jobs, sort_keys=True, default=str).encode()
        ).hexdigest()[:16]

        # Record the sweep up-front so partial runs are still discoverable.
        sweep_id = bstore.create_sweep(SweepRecord(
            name=spec['name'],
            manifest_yaml=manifest_yaml,
            config_hash=config_hash,
            n_runs_planned=len(jobs),
            concurrency=concurrency,
            note=spec.get('note', ''),
        ))

        if not _json_mode:
            console.print(
                f'[bold]Sweep #{escape(str(sweep_id))}: {escape(str(spec["name"]))}[/] '
                f'— {len(jobs)} jobs at concurrency={escape(str(concurrency))}'
            )

        t0 = dt.datetime.now()
        results = await _execute_jobs_parallel(
            jobs, concurrency=concurrency, sweep_id=sweep_id,
            cancel_flag=cancel_requested, running=running,
        )
        elapsed = (dt.datetime.now() - t0).total_seconds()

        ok = sum(1 for r in results if r.get('status') == 'ok')
        fail = len(results) - ok
        status = (
            'cancelled' if cancel_requested['flag']
            else 'completed' if fail == 0
            else 'failed' if ok == 0
            else 'completed'  # partial success still counts as completed
        )
        digest_path = _write_sweep_digest(
            sweep_id=sweep_id, spec=spec, results=results,
            elapsed_s=elapsed, status=status,
        )
        bstore.finalize_sweep(
            sweep_id, status=status,
            n_runs_successful=ok, n_runs_failed=fail,
            digest_path=digest_path,
        )
        if not _json_mode:
            console.print(
                f'  → sweep #{escape(str(sweep_id))} {status}: {ok}/{len(jobs)} ok '
                f'in {elapsed/60:.1f}m  |  digest: {escape(str(digest_path))}'
            )
            said: Dict[str, int] = {}
            for result in results:
                if result.get('status') != 'ok':
                    why = _why_a_job_failed(result)
                    said[why] = said.get(why, 0) + 1
            for why, times in list(said.items())[:3]:
                _print_words(f'    {times} failed: {why}', 'yellow')

        if cancel_requested['flag']:
            break

    if _json_mode:
        # Emit a compact summary list of the sweep ids we just ran.
        ran = []
        for plan in plans:
            ran.append({'name': plan['spec']['name'],
                         'jobs': len(plan['jobs'])})
        print(_json_dumps(
            {'data': {'sweeps_run': ran, 'cancelled': cancel_requested['flag']},
             'title': 'Sweep Batch'}))


async def _execute_jobs_parallel(
    jobs: List[Dict[str, Any]],
    *,
    concurrency: int,
    sweep_id: int,
    cancel_flag: Dict[str, bool],
    running: Optional[Set[Any]] = None,
) -> List[Dict[str, Any]]:
    """Run ``jobs`` as parallel ``mmr backtest`` subprocesses, capped at
    ``concurrency``. Each child writes its own BacktestRecord with the
    parent ``sweep_id`` stamped on it.

    Skips any pending launches after ``cancel_flag['flag']`` is set, but
    does NOT kill subprocesses already running — a sweep that's 90% done
    and gets interrupted still persists the 90%. ``running`` holds the
    processes in flight, for a caller that does want to stop them.
    """
    import asyncio
    import sys

    sem = asyncio.Semaphore(concurrency)
    in_flight: Set[Any] = running if running is not None else set()
    mmr_py = sys.executable

    async def _one(job: Dict[str, Any]) -> Dict[str, Any]:
        if cancel_flag.get('flag'):
            return {'status': 'cancelled', 'job': job}
        async with sem:
            if cancel_flag.get('flag'):
                return {'status': 'cancelled', 'job': job}
            cmd = [
                mmr_py, '-m', 'trader.mmr_cli', '--json', 'backtest',
                '-s', job['strategy'],
                '--class', job['class_name'],
                '--conids', *[str(c) for c in job['conids']],
                '--days', str(job['days']),
                '--bar-size', job['bar_size'],
                '--summary-only',
                '--sweep-id', str(sweep_id),
            ]
            if job.get('params'):
                cmd.extend(['--params', json.dumps(job['params'])])
            if job.get('note'):
                cmd.extend(['--note', job['note']])
            if job.get('execution_mode'):
                cmd.extend(['--execution-mode', job['execution_mode']])
            elif job.get('live_semantics'):
                cmd.append('--live-semantics')
            if job.get('commission'):
                cmd.extend(['--commission', job['commission']])
            proc = await asyncio.create_subprocess_exec(
                *cmd,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
                # Its own process group: a terminal's Ctrl-C goes to every
                # process of the foreground group, and it is this command's
                # to answer, not each child's.
                process_group=0,
            )
            in_flight.add(proc)
            try:
                stdout, stderr = await asyncio.wait_for(
                    proc.communicate(), timeout=900,
                )
            except asyncio.TimeoutError:
                proc.kill()
                await proc.wait()
                return {'status': 'timeout', 'job': job}
            finally:
                in_flight.discard(proc)
            if proc.returncode != 0:
                # Keep enough stderr to surface a Python traceback — the
                # digest previously truncated at 500 chars + again at 200
                # in the markdown renderer, leaving the actual exception
                # lost. 4000 chars covers even nested tracebacks.
                err_text = stderr.decode() or stdout.decode()
                return {
                    'status': 'error', 'job': job,
                    'error': err_text[-4000:],  # tail — the useful part of a traceback
                    'returncode': proc.returncode,
                }
            try:
                parsed = json.loads(stdout.decode().strip())
                summary = parsed.get('data', {}).get('summary', {})
                # A child that ran the backtest but couldn't persist the row
                # exits 0 with summary.run_id=None. Without this guard we
                # report 180/180 successful and the digest is built on
                # nothing — caught after sweep b4v1od34x silently dropped
                # 1080 runs to a DB-lock-contention storm.
                if summary.get('run_id') is None:
                    err_tail = stderr.decode()[-2000:] if stderr else ''
                    return {
                        'status': 'persist_failed', 'job': job,
                        'error': f'child returned ok but persist failed (run_id=None). stderr tail:\n{err_tail}',
                    }
                return {'status': 'ok', 'job': job, 'summary': summary}
            except json.JSONDecodeError:
                return {
                    'status': 'error', 'job': job,
                    'error': f'non-json stdout (tail):\n{stdout.decode()[-2000:]}',
                }

    return await asyncio.gather(*(_one(j) for j in jobs))


def _write_sweep_digest(
    *, sweep_id: int, spec: Dict[str, Any], results: List[Dict[str, Any]],
    elapsed_s: float, status: str,
) -> str:
    """Write a markdown summary of a sweep to ``~/.local/share/mmr/reports/``.
    Returns the absolute path written (empty string on failure — digest
    writing never takes down a sweep)."""
    import datetime as dt
    import pathlib
    try:
        reports_dir = pathlib.Path.home() / '.local' / 'share' / 'mmr' / 'reports'
        reports_dir.mkdir(parents=True, exist_ok=True)
        ts = dt.datetime.now().strftime('%Y-%m-%d_%H%M%S')
        safe_name = ''.join(
            c if c.isalnum() or c in ('-', '_') else '_'
            for c in spec['name']
        )[:40]
        path = reports_dir / f'sweep_{sweep_id:04d}_{safe_name}_{ts}.md'

        ok = [r for r in results if r['status'] == 'ok']
        # Rank by sortino + pf − 10×|dd|, matching the rough ranking used
        # in the parallel sweep_helper. Full composite score would require
        # reloading each record; this is close enough for the digest.
        def _rough_score(r):
            s = r.get('summary', {})
            sortino = s.get('sortino_ratio') or 0.0
            pf = s.get('profit_factor')
            if pf == 'inf' or (isinstance(pf, (int, float)) and pf > 1e15):
                pf = 3.0
            elif not isinstance(pf, (int, float)):
                pf = 0.0
            dd = abs(s.get('max_drawdown') or 0.0)
            return sortino + min(pf, 3.0) - 10 * dd

        ok_sorted = sorted(ok, key=_rough_score, reverse=True)
        strong = [
            r for r in ok_sorted
            if (r['summary'].get('sharpe_ratio') or 0) > 2.0
            and (r['summary'].get('profit_factor') in ('inf',)
                  or (isinstance(r['summary'].get('profit_factor'), (int, float))
                       and r['summary'].get('profit_factor', 0) > 1.5))
        ]
        fails = [r for r in results if r['status'] != 'ok']

        lines: List[str] = []
        lines.append(f'# Sweep #{sweep_id}: {spec["name"]}')
        lines.append('')
        lines.append(f'- **Status**: {status}')
        lines.append(f'- **Duration**: {elapsed_s/60:.1f} min')
        lines.append(f'- **Results**: {len(ok)}/{len(results)} ok, {len(fails)} failed')
        lines.append(f'- **Strategy**: `{spec["class"]}` ({spec["strategy"]})')
        lines.append(f'- **Bar size**: `{spec["bar_size"]}` × {spec["days"]} days')
        if spec.get('param_grid'):
            lines.append(f'- **Param grid**: `{json.dumps(spec["param_grid"])}`')
        lines.append('')

        def _leader_table(rows: List[Dict[str, Any]], header: str) -> None:
            if not rows:
                return
            lines.append(f'## {header} ({len(rows)})')
            lines.append('')
            lines.append(
                '| rank | run_id | symbol | params | return | sharpe | sortino | pf | trades | max_dd |'
            )
            lines.append(
                '|------|--------|--------|--------|--------|--------|---------|----|---|--------|'
            )
            for rank, r in enumerate(rows[:20], 1):
                s = r['summary']
                p = json.dumps(r['job'].get('params', {}), separators=(',', '='))
                pf = s.get('profit_factor', 0)
                pf_d = '∞' if pf == 'inf' or (
                    isinstance(pf, (int, float)) and pf > 1e15
                ) else (f'{pf:.2f}' if isinstance(pf, (int, float)) else str(pf))
                lines.append(
                    f'| {rank} | {s.get("run_id", "")} | {r["job"]["symbol"]} | '
                    f'`{p}` | {(s.get("total_return") or 0):+.2%} | '
                    f'{(s.get("sharpe_ratio") or 0):+.2f} | '
                    f'{(s.get("sortino_ratio") or 0):+.2f} | {pf_d} | '
                    f'{s.get("total_trades", 0)} | '
                    f'{(s.get("max_drawdown") or 0):+.2%} |'
                )
            lines.append('')

        _leader_table(strong, 'Strong candidates')
        _leader_table(ok_sorted, 'All successful runs (ranked)')

        if fails:
            lines.append(f'## Failures ({len(fails)})')
            lines.append('')
            # Render full tracebacks. A one-line summary per failure is
            # useless for debugging — you need the last stack frames to
            # know what actually went wrong. Keep each traceback inside
            # a collapsible ``<details>`` block so the digest stays
            # scannable but the detail is one click away.
            for r in fails[:20]:
                err = r.get('error') or r['status']
                rc = r.get('returncode')
                sym = r['job'].get('symbol', '?')
                params = r['job'].get('params', {})
                header = (
                    f'### {sym}  `{r["status"]}`'
                    + (f' (exit {rc})' if rc is not None else '')
                )
                lines.append(header)
                if params:
                    lines.append(f'params: `{params}`')
                lines.append('')
                lines.append('<details><summary>traceback / stderr</summary>')
                lines.append('')
                lines.append('```')
                # Keep last ~3000 chars of the captured error so a nested
                # Python traceback fits.
                lines.append(err[-3000:] if err else '(no output captured)')
                lines.append('```')
                lines.append('</details>')
                lines.append('')

        lines.append('---')
        lines.append(f'Full run details: `mmr backtests list --sweep {sweep_id}`')
        lines.append(
            f'Per-run confidence: `mmr backtests confidence <run_ids>`  '
            f'(see `mmr sweep show {sweep_id}` for top run ids)'
        )

        path.write_text('\n'.join(lines))
        return str(path)
    except Exception as ex:
        if not _json_mode:
            console.print(f'[yellow]digest write failed: {escape(str(ex))}[/yellow]')
        return ''


def _handle_sweep_list(args: argparse.Namespace):
    from trader.container import Container
    from trader.data.backtest_store import BacktestStore
    cfg = Container.instance().config()
    bstore = BacktestStore(cfg.get('duckdb_path', ''))
    sweeps = bstore.list_sweeps(limit=args.limit)

    if _json_mode:
        data = []
        for s in sweeps:
            data.append({
                'id': s.id, 'name': s.name, 'status': s.status,
                'started_at': str(s.started_at)[:19] if s.started_at else None,
                'finished_at': str(s.finished_at)[:19] if s.finished_at else None,
                'n_runs_planned': s.n_runs_planned,
                'n_runs_successful': s.n_runs_successful,
                'n_runs_failed': s.n_runs_failed,
                'concurrency': s.concurrency,
                'digest_path': s.digest_path,
                'note': s.note,
            })
        print(_json_dumps({'data': data, 'title': 'Sweep History'}))
        return

    if not sweeps:
        print_status('No sweeps recorded yet — run `mmr sweep run <manifest.yaml>`', success=False)
        return
    from rich.table import Table
    from rich import box as _box
    tbl = Table(title=f'Sweep History — {len(sweeps)} sweeps',
                  box=_box.ROUNDED, pad_edge=False)
    tbl.add_column('id', justify='right', width=4)
    tbl.add_column('name', no_wrap=True, width=30)
    tbl.add_column('status', width=10)
    tbl.add_column('runs', justify='right', width=10)
    tbl.add_column('started', width=16)
    tbl.add_column('duration', justify='right', width=10)
    tbl.add_column('digest', overflow='ellipsis', width=40)
    for s in sweeps:
        dur = (
            f'{(s.finished_at - s.started_at).total_seconds()/60:.0f}m'
            if s.finished_at and s.started_at else '—'
        )
        status_style = {
            'completed': 'green', 'failed': 'red',
            'cancelled': 'yellow', 'running': 'cyan',
        }.get(s.status, '')
        runs = f'{s.n_runs_successful}/{s.n_runs_planned}'
        if s.n_runs_failed:
            runs += f' (-{s.n_runs_failed})'
        tbl.add_row(
            _cell(str(s.id)), _cell(s.name),
            f'[{status_style}]{escape(str(s.status))}[/]' if status_style else _cell(s.status),
            _cell(runs),
            _cell(str(s.started_at)[:16]) if s.started_at else '—',
            dur,
            _cell(s.digest_path or '—'),
        )
    console.print(tbl)


def _handle_sweep_overfit(args: argparse.Namespace):
    """Was this sweep's winner an edge, or the best of N coin flips?

    Two numbers, and they answer different questions. PBO indicts the SEARCH
    (how often does the in-sample winner land in the bottom half out of
    sample?); DSR indicts the RESULT (is the winner's Sharpe still significant
    once you account for having looked N times?). A sweep can pass one and
    fail the other, and the failure that matters more is PBO — you can re-run
    a strategy on better data, but you cannot rescue a selection procedure
    that was never informative.

    Trials are POOLED across instruments by default. That is a judgement and
    it is deliberate: the 2026-07 roster was chosen by running six strategies
    over 55 symbols and arming the handful that scored best, so the symbol
    axis was part of the search. Scoring each instrument in isolation would
    report the trial count as 9 when the operator actually looked at 495, and
    would flatter every result accordingly.
    """
    import json
    import math
    import numpy as np
    from trader.container import Container
    from trader.data.backtest_store import BacktestStore
    from trader.simulation.selection_bias import (
        align_equity_curves, deflated_sharpe, infer_periods_per_year, pbo_cscv)

    cfg = Container.instance().config()
    bstore = BacktestStore(cfg.get('duckdb_path', ''))
    swp = bstore.get_sweep(args.sweep_id)
    if not swp:
        print_status(f'sweep #{args.sweep_id} not found', success=False)
        return

    runs = [r for r in bstore.list(sweep_id=args.sweep_id, limit=None,
                                   include_archived=True)
            if r.equity_curve_json]
    if len(runs) < 2:
        print_status(
            f'sweep #{args.sweep_id} has {len(runs)} run(s) with a stored equity '
            f'curve — need at least 2. Re-run without --no-save-trades.',
            success=False)
        return

    groups: dict = {}
    for r in runs:
        # conids round-trips as a list; a list cannot key a dict.
        key = 'ALL' if not args.per_conid else str(r.conids or '?')
        groups.setdefault(key, []).append(r)

    payload = {'sweep_id': args.sweep_id, 'name': swp.name, 'groups': []}
    for key in sorted(groups):
        members = groups[key]
        if len(members) < 2:
            continue
        curves = []
        kept = []
        for r in members:
            try:
                curves.append(json.loads(r.equity_curve_json))
                kept.append(r)
            except (ValueError, TypeError):
                continue
        aligned = align_equity_curves(curves)
        n_dropped = 0
        if aligned is None:
            matrix, result = None, None
        else:
            matrix, _n_used, n_dropped = aligned
            result = pbo_cscv(matrix, n_splits=args.splits)

        sharpes = [r.sharpe_ratio for r in kept
                   if r.sharpe_ratio is not None and math.isfinite(r.sharpe_ratio)]
        winner = max(kept, key=lambda r: r.sharpe_ratio
                     if r.sharpe_ratio is not None else -1e18)
        dsr = None
        wsr = None
        if winner.equity_curve_json and sharpes:
            try:
                pts = json.loads(winner.equity_curve_json)
                vals = np.array([float(x['value']) for x in pts], dtype=float)
                if len(vals) >= 4:
                    wret = np.diff(vals) / vals[:-1]
                    # Inferred from the curve, NOT from winner.bar_size: the
                    # blob is decimated to daily on write, so a 1-min run's
                    # bar-size factor (98,280) would de-annualise the trial
                    # Sharpes by ~19.7x too much and make DSR far too kind.
                    bpy = (infer_periods_per_year([x['timestamp'] for x in pts])
                           or _bars_per_year_for(winner.bar_size))
                    dsr = deflated_sharpe(wret, sharpes, bars_per_year=bpy)
                    from trader.simulation.backtest_stats import probabilistic_sharpe
                    wsr = probabilistic_sharpe(wret)
            except (ValueError, TypeError, KeyError):
                dsr = None

        payload['groups'].append({
            'group': key,
            # Two different counts, deliberately. PBO ran on the columns that
            # could be aligned onto a common calendar; DSR deflates by every
            # trial the operator LOOKED at, including ones whose curve could
            # not join the matrix — you do not un-search a symbol by failing
            # to align it later.
            'n_trials_searched': len(kept),
            'n_trials_in_pbo': result.n_trials if result else None,
            'n_curves_dropped': n_dropped,
            'pbo': result.pbo if result else None,
            'pbo_caveat': result.caveat if result else None,
            'n_splits': result.n_splits if result else None,
            'n_combinations': result.n_combinations if result else None,
            'n_observations': result.n_observations if result else None,
            'median_oos_rank': result.median_oos_rank if result else None,
            'winner_run_id': winner.id,
            'winner_sharpe': winner.sharpe_ratio,
            'winner_psr': wsr,
            'winner_dsr': dsr,
        })

    if _json_mode:
        print_json_result(payload, title=f'overfitting: sweep #{args.sweep_id}')
        return

    console.print(f'\n[bold]sweep #{escape(str(args.sweep_id))} — {escape(str(swp.name))}[/bold]  '
                  f'({len(runs)} runs with equity curves)')
    for g in payload['groups']:
        dropped = (f", {g['n_curves_dropped']} curve(s) dropped as unalignable"
                   if g['n_curves_dropped'] else '')
        console.print(f"\n[bold cyan]{escape(str(g['group']))}[/bold cyan]  "
                      f"{escape(str(g['n_trials_searched']))} configurations searched"
                      f"{escape(str(dropped))}")
        if g['pbo'] is None:
            console.print('  PBO: [yellow]not computable[/yellow] — curves could '
                          'not be aligned onto a common index')
        else:
            colour = ('red' if g['pbo'] >= 0.5 else
                      'yellow' if g['pbo'] >= 0.2 else 'green')
            console.print(
                f"  PBO  [{colour}]{g['pbo']:.1%}[/{colour}]   "
                f"(over {escape(str(g['n_trials_in_pbo']))} aligned trials; S={escape(str(g['n_splits']))}, "
                f"{g['n_combinations']:,} splits, T={escape(str(g['n_observations']))}, "
                f"median OOS rank {g['median_oos_rank']:.2f})")
            if g['pbo_caveat']:
                console.print(f"       [dim]caveat: {escape(str(g['pbo_caveat']))}[/dim]")
        if g['winner_dsr'] is not None:
            dcol = ('green' if g['winner_dsr'] >= 0.95 else
                    'yellow' if g['winner_dsr'] >= 0.8 else 'red')
            console.print(
                f"  best run #{escape(str(g['winner_run_id']))}  Sharpe {g['winner_sharpe']:.2f}   "
                f"PSR {g['winner_psr']:.3f}  ->  "
                f"DSR [{dcol}]{g['winner_dsr']:.3f}[/{dcol}]"
                f"  (deflated for {escape(str(g['n_trials_searched']))} trials)")
    console.print(
        '\n[dim]PBO is the probability the in-sample winner underperforms the '
        'median out of sample.\n'
        '0.5 = the search had no skill; the winner is a coin flip however good '
        'its headline looks.\n'
        'DSR is PSR re-benchmarked against the best Sharpe N trials would '
        'produce with no edge at all.[/dim]\n')


def _bars_per_year_for(bar_size: str) -> float:
    """Annualisation factor for a persisted bar-size string, defaulting to
    daily. Mirrors the decoding in `_backtest_confidence` — BarSize is an
    IntEnum, so BarSize('1 min') always raises and parse_str is the decoder."""
    try:
        from trader.objects import BarSize
        from trader.simulation.backtester import Backtester
        return Backtester._bars_per_year(
            BarSize.parse_str(bar_size) if bar_size else BarSize.Days1)
    except Exception:
        return 252.0


def _handle_sweep_show(args: argparse.Namespace):
    import datetime as dt
    from trader.container import Container
    from trader.data.backtest_store import BacktestStore
    cfg = Container.instance().config()
    bstore = BacktestStore(cfg.get('duckdb_path', ''))
    swp = bstore.get_sweep(args.sweep_id)
    if not swp:
        print_status(f'sweep #{args.sweep_id} not found', success=False)
        return
    # Pull the child runs, ranked by composite score.
    records = bstore.list(
        sweep_id=args.sweep_id, limit=10_000,
        sort_by='created_at', descending=True, include_archived=True,
    )
    records.sort(key=_bt_composite_score, reverse=True)

    # Live progress: backtest_runs are inserted as each subprocess
    # finishes, so counting them mid-sweep gives a real-time completion
    # figure without depending on the ``sweeps`` row being updated at
    # end-of-run. Only meaningful while status == 'running'.
    completed_now = len(records)
    planned = swp.n_runs_planned or 0
    pct_complete = (completed_now / planned) if planned > 0 else 0.0
    elapsed_s = None
    if swp.started_at:
        end_ref = swp.finished_at or dt.datetime.now()
        elapsed_s = (end_ref - swp.started_at).total_seconds()
    eta_s = None
    if (swp.status == 'running' and elapsed_s and pct_complete > 0):
        # Naive linear projection — fine for a first-order estimate.
        eta_s = int(elapsed_s / pct_complete - elapsed_s)

    if _json_mode:
        print(_json_dumps({
            'data': {
                'sweep': {
                    'id': swp.id, 'name': swp.name, 'status': swp.status,
                    'n_runs_planned': swp.n_runs_planned,
                    'n_runs_successful': swp.n_runs_successful,
                    'n_runs_failed': swp.n_runs_failed,
                    'n_runs_completed_live': completed_now,
                    'pct_complete': round(pct_complete, 4),
                    'elapsed_seconds': int(elapsed_s) if elapsed_s else None,
                    'eta_seconds': eta_s,
                    'digest_path': swp.digest_path,
                    'started_at': str(swp.started_at)[:19] if swp.started_at else None,
                    'finished_at': str(swp.finished_at)[:19] if swp.finished_at else None,
                },
                'leaderboard': [
                    {
                        'rank': rank,
                        'run_id': r.id,
                        'class_name': r.class_name,
                        'symbols': _format_conids_with_symbols(r.conids),
                        'params': r.params,
                        'score': _bt_composite_score(r),
                        'total_return': r.total_return,
                        'sharpe_ratio': r.sharpe_ratio,
                        'sortino_ratio': r.sortino_ratio,
                        'profit_factor': (
                            'inf' if r.profit_factor > 1e15 else r.profit_factor
                        ),
                        'total_trades': r.total_trades,
                        'max_drawdown': r.max_drawdown,
                    }
                    for rank, r in enumerate(records[:args.top], 1)
                ],
            },
            'title': f'Sweep #{swp.id}: {swp.name}',
        }))
        return

    from rich.table import Table
    from rich.text import Text as _Text
    from rich import box as _box

    header_bits = [f'[bold]Sweep #{escape(str(swp.id))}: {escape(str(swp.name))}[/]']
    status_style = {
        'running': 'cyan', 'completed': 'green',
        'failed': 'red', 'cancelled': 'yellow',
    }.get(swp.status, '')
    if swp.status == 'running' and planned > 0:
        # Show live progress — n_runs_successful in the sweeps row is only
        # updated at finalize_sweep, but child rows land as each job finishes,
        # so len(records) is the truth while the sweep is still running.
        eta_str = f', ETA {eta_s // 60}m' if eta_s else ''
        header_bits.append(
            f'[{status_style}]running  {completed_now}/{escape(str(planned))} '
            f'({pct_complete:.0%}{eta_str})[/]'
        )
    else:
        header_bits.append(
            f'[{status_style}]({escape(str(swp.status))}, '
            f'{escape(str(swp.n_runs_successful))}/{escape(str(swp.n_runs_planned))} ok)[/]'
        )
    console.print('  '.join(header_bits))
    if elapsed_s:
        console.print(f'[dim]elapsed: {elapsed_s/60:.1f}m[/]')
    if swp.digest_path:
        console.print(f'[dim]digest: {escape(str(swp.digest_path))}[/]')
    console.print('')

    tbl = Table(title=f'Top {min(args.top, len(records))} of {len(records)} runs',
                  box=_box.ROUNDED, pad_edge=False)
    tbl.add_column('rank', justify='right', width=4)
    tbl.add_column('id', justify='right', width=5)
    tbl.add_column('symbols', no_wrap=True, width=20)
    tbl.add_column('params', overflow='ellipsis', width=30)
    tbl.add_column('score', justify='right', width=7)
    tbl.add_column('return', justify='right', width=8)
    tbl.add_column('sharpe', justify='right', width=7)
    tbl.add_column('pf', justify='right', width=6)
    tbl.add_column('trades', justify='right', width=6)
    # How every run was made (`_commission`, `_execution_mode`, ...) is said once:
    # in each row it took eight lines a run and hid the grid that was swept.
    shared = _settings_all_runs_share([r.params for r in records[:args.top]])
    for rank, r in enumerate(records[:args.top], 1):
        pf = r.profit_factor
        pf_d = '∞' if pf > 1e15 else f'{pf:.2f}'
        p_str = ', '.join(f'{k}={v}' for k, v in sorted((r.params or {}).items()) if k not in shared)
        tbl.add_row(
            _cell(str(rank)), _cell(str(r.id)),
            _cell(_format_conids_with_symbols(r.conids)),
            _cell(p_str),
            f'{_bt_composite_score(r):+.3f}',
            _Text(f'{r.total_return:+.2%}',
                   style=_bt_style(_bt_class_return, r.total_return)),
            _Text(f'{r.sharpe_ratio:+.2f}',
                   style=_bt_style(_bt_class_sharpe, r.sharpe_ratio)),
            _Text(pf_d, style=_bt_style(_bt_class_pf, pf)),
            _cell(str(r.total_trades)),
        )
    console.print(tbl)
    _say_what_every_run_shares(shared)


def _say_what_every_run_shares(shared: Dict[str, Any]) -> None:
    if shared:
        _print_words('every run: ' + ', '.join(f'{key.lstrip("_")}={value}' for key, value in sorted(shared.items())), 'dim')


def _settings_all_runs_share(of_each_run) -> Dict[str, Any]:
    """The stamps (`_name`) that have one value in the params of all of these runs."""
    every = [params or {} for params in of_each_run]
    return {key: value for key, value in (every[0] if every else {}).items()
            if key.startswith('_') and all(params.get(key) == value for params in every)}


def _why_a_job_failed(result: Dict[str, Any]) -> str:
    """One line of what a sweep's child process said when it failed."""
    lines = [line.strip() for line in str(result.get('error') or '').splitlines() if line.strip()]
    for line in lines:
        try:
            said = json.loads(line)
        except ValueError:
            continue
        if isinstance(said, dict) and said.get('message'):
            return str(said['message'])
    return lines[-1] if lines else str(result.get('status') or 'no output captured')


def _handle_sweep_watch(args: argparse.Namespace):
    """Live-refresh view of a running sweep. Polls the DB every
    ``--interval`` seconds, re-renders progress + leaderboard via Rich
    Live. Exits when status reaches a terminal state (completed / failed
    / cancelled) or the user hits Ctrl-C.

    Not useful in --json mode (which reads the whole payload once and
    exits). If called under --json, falls through to a single ``sweep show``
    payload so LLMs don't accidentally hang a session."""
    import datetime as dt
    import time as _time
    from trader.container import Container
    from trader.data.backtest_store import BacktestStore
    from rich.live import Live
    from rich.table import Table
    from rich.console import Group
    from rich.text import Text as _Text
    from rich import box as _box

    # JSON mode: one-shot dump, no live loop — exporting to a file /
    # capturing with an LLM helper shouldn't sit spinning.
    if _json_mode:
        _handle_sweep_show(args)
        return

    cfg = Container.instance().config()
    bstore = BacktestStore(cfg.get('duckdb_path', ''))
    initial = bstore.get_sweep(args.sweep_id)
    if not initial:
        print_status(f'sweep #{args.sweep_id} not found', success=False)
        return

    interval = max(1.0, float(args.interval))
    top = max(1, int(args.top))

    def _build_renderable() -> Group:
        swp = bstore.get_sweep(args.sweep_id)
        if swp is None:
            return Group(_Text(f'sweep #{args.sweep_id} disappeared', style='red'))

        records = bstore.list(
            sweep_id=args.sweep_id, limit=10_000,
            sort_by='created_at', descending=True, include_archived=True,
        )
        records.sort(key=_bt_composite_score, reverse=True)

        completed_now = len(records)
        planned = swp.n_runs_planned or 0
        pct = (completed_now / planned) if planned > 0 else 0.0
        elapsed_s = None
        eta_s = None
        if swp.started_at:
            end_ref = swp.finished_at or dt.datetime.now()
            elapsed_s = (end_ref - swp.started_at).total_seconds()
            if swp.status == 'running' and pct > 0:
                eta_s = int(elapsed_s / pct - elapsed_s)

        # Header panel
        status_style = {
            'running': 'cyan', 'completed': 'green',
            'failed': 'red', 'cancelled': 'yellow',
        }.get(swp.status, '')
        header_lines = [
            _Text(f'Sweep #{swp.id}: {swp.name}', style='bold'),
        ]
        if swp.status == 'running':
            eta_str = f', ETA {eta_s // 60}m{eta_s % 60:02d}s' if eta_s else ''
            header_lines.append(
                _Text(
                    f'  status: running  {completed_now}/{planned} '
                    f'({pct:.0%}{eta_str})',
                    style=status_style,
                )
            )
        else:
            header_lines.append(
                _Text(
                    f'  status: {swp.status}  '
                    f'{swp.n_runs_successful}/{swp.n_runs_planned} ok '
                    f'({swp.n_runs_failed} failed)',
                    style=status_style,
                )
            )
        if elapsed_s is not None:
            header_lines.append(
                _Text(f'  elapsed: {elapsed_s/60:.1f}m', style='dim')
            )
        if swp.digest_path:
            header_lines.append(_Text(f'  digest: {swp.digest_path}', style='dim'))
        header_lines.append(_Text(f'  poll every {interval:.0f}s — Ctrl-C to stop watching', style='dim'))

        # Leaderboard
        tbl = Table(
            title=f'Top {min(top, len(records))} of {len(records)} runs '
                  f'(ranked by composite score)',
            box=_box.ROUNDED, pad_edge=False,
        )
        tbl.add_column('rank', justify='right', width=4)
        tbl.add_column('id', justify='right', width=5)
        tbl.add_column('symbols', no_wrap=True, width=18)
        tbl.add_column('params', overflow='ellipsis', width=28)
        tbl.add_column('score', justify='right', width=7)
        tbl.add_column('return', justify='right', width=8)
        tbl.add_column('sharpe', justify='right', width=7)
        tbl.add_column('pf', justify='right', width=6)
        tbl.add_column('trades', justify='right', width=6)
        for rank, r in enumerate(records[:top], 1):
            pf = r.profit_factor
            pf_d = '∞' if pf > 1e15 else f'{pf:.2f}'
            p_str = ', '.join(
                f'{k}={v}' for k, v in sorted((r.params or {}).items())
            )
            tbl.add_row(
                _cell(str(rank)), _cell(str(r.id)),
                _cell(_format_conids_with_symbols(r.conids)),
                _cell(p_str),
                f'{_bt_composite_score(r):+.3f}',
                _Text(f'{r.total_return:+.2%}',
                      style=_bt_style(_bt_class_return, r.total_return)),
                _Text(f'{r.sharpe_ratio:+.2f}',
                      style=_bt_style(_bt_class_sharpe, r.sharpe_ratio)),
                _Text(pf_d, style=_bt_style(_bt_class_pf, pf)),
                _cell(str(r.total_trades)),
            )

        # Recent activity — most recently-created 5 runs regardless of rank,
        # so a stalled sweep is visible (no new rows = nothing happening).
        recent = sorted(records, key=lambda r: r.created_at or dt.datetime.min,
                         reverse=True)[:5]
        recent_tbl = Table(
            title='Most recent completions', box=_box.SIMPLE, pad_edge=False,
            show_header=True,
        )
        recent_tbl.add_column('id', justify='right', width=5)
        recent_tbl.add_column('when', no_wrap=True, width=19)
        recent_tbl.add_column('symbols', no_wrap=True, width=18)
        recent_tbl.add_column('params', overflow='ellipsis', width=28)
        recent_tbl.add_column('score', justify='right', width=7)
        for r in recent:
            p_str = ', '.join(
                f'{k}={v}' for k, v in sorted((r.params or {}).items())
            )
            recent_tbl.add_row(
                _cell(str(r.id)),
                _cell(str(r.created_at)[:19]) if r.created_at else '—',
                _cell(_format_conids_with_symbols(r.conids)),
                _cell(p_str),
                f'{_bt_composite_score(r):+.3f}',
            )

        return Group(
            *header_lines,
            _Text(''),
            tbl,
            _Text(''),
            recent_tbl,
        )

    try:
        with Live(_build_renderable(), console=console,
                   refresh_per_second=4, screen=False) as live:
            while True:
                swp = bstore.get_sweep(args.sweep_id)
                live.update(_build_renderable())
                if swp is None or swp.status != 'running':
                    break
                _time.sleep(interval)
        # Final frame persists after Live exits — the Group above already
        # shows the terminal state + digest path.
        final = bstore.get_sweep(args.sweep_id)
        if final and final.status != 'running':
            console.print(
                f'\n[dim]sweep reached terminal state: '
                f'[bold]{escape(str(final.status))}[/bold]. Full review: '
                f'[cyan]mmr sweep show {escape(str(args.sweep_id))}[/cyan][/dim]'
            )
    except KeyboardInterrupt:
        console.print(
            f'\n[yellow]stopped watching sweep #{escape(str(args.sweep_id))} '
            f'(still running in the background)[/yellow]'
        )


def _session_calendars_for(conids, accessor) -> Optional[Dict[int, Optional[str]]]:
    """``conid -> session calendar`` for ``BacktestConfig.session_calendars``:
    the calendar the live executor would judge that instrument's orders on
    (``market_session.order_calendar`` over the universe definition).

    A conid that is in no universe, trades round the clock, or is listed on a
    venue with no calendar here maps to None — the rules do not apply to it,
    exactly as they do not live. Returns None when NO conid has a calendar, so
    such a run is configured (and stamped) like one from before the rules
    existed: nothing about it differs.
    """
    from trader.data.market_session import order_calendar

    calendars: Dict[int, Optional[str]] = {}
    for conid in conids or []:
        name = None
        try:
            definitions = accessor.resolve_symbol(int(conid), first_only=True)
        except Exception as exc:                          # noqa: BLE001
            logging.warning('backtest: could not look up conId %s for its session calendar (%s); '
                            'no regular-session rules for it', conid, exc)
            definitions = []
        if definitions:
            definition = definitions[0]
            name = order_calendar(getattr(definition, 'exchange', '') or '',
                                  getattr(definition, 'primaryExchange', '') or '',
                                  getattr(definition, 'secType', '') or '')
        calendars[int(conid)] = name
    return calendars if any(calendars.values()) else None


def _commission_rules_for(conids, accessor, flag: Optional[str] = None) -> Dict[int, Any]:
    """``conid -> CommissionRule`` for ``BacktestConfig.commission_rules``:
    ``--commission`` when it was given, else IBKR's fixed price for the
    currency the instrument trades in.

    An instrument the price list does not answer for - in no universe, not a
    stock, a currency that is not listed - is charged the 0.005 a share every
    run was charged before there was a list, and that is said: on the console
    here, and by the rule's own name in the run's ``_commission`` stamp.
    Raises ValueError for a ``--commission`` that cannot be read.
    """
    from trader.simulation.commission import CommissionRule, IBKR_FIXED_STOCK, parse_commission

    if flag is not None:
        rule = parse_commission(flag)
        return {int(conid): rule for conid in conids or []}

    # One pass over the catalogue: a book of 500 names is 500 reads otherwise.
    definitions: Dict[int, Any] = {}
    catalogue = ''
    try:
        for universe in accessor.get_all():
            for definition in universe.security_definitions:
                definitions.setdefault(definition.conId, definition)
    except Exception as exc:                              # noqa: BLE001
        catalogue = f'the catalogue could not be read ({type(exc).__name__})'
        logging.warning('backtest: %s: %s', catalogue, exc)

    rules: Dict[int, Any] = {}
    unlisted: Dict[str, List[int]] = {}
    for conid in conids or []:
        definition = definitions.get(int(conid))
        currency = str(getattr(definition, 'currency', '') or '').upper()
        sec_type = str(getattr(definition, 'secType', '') or '').upper()
        rule = IBKR_FIXED_STOCK.get(currency) if sec_type == 'STK' else None
        if rule is None:
            why = (catalogue or 'in no universe' if definition is None
                   else f'no price listed for {sec_type or "?"} in {currency or "?"}')
            unlisted.setdefault(why, []).append(int(conid))
            rule = CommissionRule(per_share=0.005, source=f'default, {why}')
        rules[int(conid)] = rule
    for why, missing in unlisted.items():
        names = ', '.join(str(c) for c in missing[:5]) + (', ...' if len(missing) > 5 else '')
        console.print(f'[yellow]commission: {len(missing)} instrument(s) {escape(why)} '
                      f'(conId {escape(names)}) are charged 0.005 a share with no minimum per order; '
                      f'--commission states another rule[/yellow]')
    return rules


def _commission_text(config) -> str:
    """The distinct commission rules a run was charged, as its stamp."""
    return '; '.join(sorted({str(rule) for rule in (config.commission_rules or {}).values()}))


def _commission_per_share(config) -> Optional[float]:
    """The rate for the record's ``commission_per_share`` column: None when the
    run's instruments pay different ones (the ``_commission`` stamp has them)."""
    rates = {rule.per_share for rule in (config.commission_rules or {}).values()}
    return rates.pop() if len(rates) == 1 else None


def _stamp_execution_params(params: Dict[str, Any], config) -> Dict[str, Any]:
    """Record the execution semantics a run used, in its persisted params.

    Runs under different semantics are not comparable (``live`` is single-lot
    fixed-notional, ``accumulate`` pyramids and compounds), so every path that
    persists or reports a run stamps the mode through this ONE helper. It was
    inline in ``_handle_backtest`` only: ``bt-sweep --live-semantics`` wrote
    rows with no ``_execution_mode``, indistinguishable in ``backtests show``
    from the accumulate rows beside them (audit 2026-11-14, B4.7a).

    ``accumulate`` (the legacy default) stays unstamped, as before, so
    existing rows and their param-equality comparisons are unchanged. The
    commission rule is stamped for every mode: a row without ``_commission``
    was charged 0.005 a share with no minimum per order. Returns ``params``
    (mutated) for chaining.
    """
    if config.commission_rules:
        params['_commission'] = _commission_text(config)
    if config.execution_mode != 'accumulate':
        params['_execution_mode'] = config.execution_mode
        params['_trade_notional'] = (
            config.trade_notional or config.initial_capital * 0.02)
        if config.pyramid_max_adds is not None:
            params['_pyramid_max_adds'] = config.pyramid_max_adds
    # Regular-session rules change which entries are taken and where an
    # after-hours exit fills; a run with them is not comparable with one
    # without. The calendars in force, 'none' for an instrument with none.
    calendars = getattr(config, 'session_calendars', None)
    if calendars:
        params['_session_calendars'] = ','.join(sorted({name or 'none' for name in calendars.values()}))
        # Since 2026-12-09 an INTRADAY run with calendars also replays only the
        # bars the live runtime would show the strategy (no US overnight
        # session, no ASX opening-auction minute). An intraday run that has
        # `_session_calendars` and not this stamp replayed every stored bar
        # and is not comparable with one that has both.
        from trader.simulation.backtester import session_rules_apply
        if session_rules_apply(config):
            params['_session_bars'] = 'gated'
    return params


def _walk_forward_evaluated(metrics: Optional[Dict[str, Any]]) -> bool:
    """Did a walk-forward window actually test anything?

    A fill inside the window, OR a position carried into it. The second half
    matters once only the window is measured: a slow book opened during
    warm-up and held through a window with no rebalance has no fills there,
    yet its return in that window is exactly what the fold is for. Counting
    fills alone would drop that fold from the compounded result without
    saying so.
    """
    return bool(metrics) and bool(metrics.get('trades') or metrics.get('exposed'))


def _handle_walk_forward(args: argparse.Namespace, now=None):
    """Fit on the past, judge on the future, report what the RULE earned.

    A sweep answers "which cell was best over this period", and the answer is
    the maximum of N draws — not something anyone could have earned, because
    picking it required knowing the period. This answers a question you can
    actually act on: "if I refit every `test_days` on the previous
    `train_days` and traded the result, what happened?"

    The reported number is out-of-sample by construction, so there is nothing
    to deflate — the trial count is one, the procedure, however many cells it
    considered along the way.

    "By construction" holds only if each run REPORTS its window and nothing
    else. A run starts ``warmup`` days before its window so indicators (and
    the book) are warm; until 2026-11-14 the whole run was then reported, so
    every "out-of-sample" figure included trading inside the training window
    the cell had just been chosen on, and consecutive test runs overlapped by
    the warm-up before being compounded (audit B4.1). Each run now measures
    ``[window_start, window_end)`` only — see ``BacktestConfig.measure_from``.

    ``now`` pins the period end for tests.
    """
    import datetime as dt
    import itertools
    import json
    import math

    from trader.container import Container
    from trader.data.data_access import TickStorage
    from trader.objects import BarSize
    from trader.simulation.backtester import BacktestConfig, Backtester
    from trader.simulation.walk_forward import (
        plan_fold_offsets, resolve_folds, run_walk_forward, selection_stability)

    try:
        grid = json.loads(args.grid)
        cells = [dict(zip(grid, combo))
                 for combo in itertools.product(*grid.values())]
    except (ValueError, TypeError) as exc:
        print_status(f'bad --grid: {exc}', success=False)
        return

    offsets = plan_fold_offsets(args.days, args.train_days, args.test_days,
                                anchored=args.anchored)
    if not offsets:
        print_status(
            f'{args.days} days cannot hold even one fold at '
            f'train={args.train_days} + test={args.test_days}. Widen --days or '
            f'shorten the windows — a shrunken window would answer a different '
            f'question.', success=False)
        return

    period_start = ((now or dt.datetime.now())
                    - dt.timedelta(days=args.days)).date()
    # Warm-up in CALENDAR days, from the largest lookback the grid can select.
    # Without it a strategy needing 252 bars in a 252-bar test window never
    # reaches its first tradeable index, and the fold silently reports 0.00%
    # having made no trades. The harness now carries this rather than each
    # caller remembering.
    lookbacks = [v for cell in cells for k, v in cell.items()
                 if 'LOOKBACK' in k.upper() and isinstance(v, (int, float))]
    warmup = int(max(lookbacks) * 1.45) + 10 if lookbacks else 0
    folds = resolve_folds(period_start, offsets, warmup_days=warmup)
    if warmup and not _json_mode:
        console.print(f'  warm-up: {warmup} calendar days before each window '
                      f'(traded, not measured), from the largest LOOKBACK in '
                      f'the grid')

    cfg = Container.instance().config()
    storage = TickStorage(cfg.get('history_duckdb_path', '')
                          or cfg.get('duckdb_path', ''))
    bar_size = BarSize.parse_str(args.bar_size)
    from trader.data.universe import UniverseAccessor
    accessor = UniverseAccessor(cfg.get('duckdb_path', ''),
                                cfg.get('universe_library', 'Universes'))
    try:
        commission_rules = _commission_rules_for(
            args.conids, accessor, getattr(args, 'commission', None))
    except ValueError as exc:
        print_status(str(exc), success=False)
        return
    # Live semantics include the executor's regular-session rules.
    session_calendars = None
    if args.live_semantics and not getattr(args, 'panel', False):
        session_calendars = _session_calendars_for(args.conids, accessor)

    def _config(start, end, measure_start):
        config = BacktestConfig(
            start_date=dt.datetime.combine(start, dt.time.min),
            end_date=dt.datetime.combine(end, dt.time.min),
            initial_capital=args.capital,
            bar_size=bar_size,
            slippage_bps=args.slippage_bps,
            execution_mode='live' if args.live_semantics else 'accumulate',
            # DATA from ``start`` (warm-up included); REPORT the fold's own
            # half-open window and nothing else. ``measure_to`` is what makes
            # it half-open: the store read is inclusive of ``end``, so a daily
            # bar stamped at the boundary would otherwise close one test
            # window and open the next.
            measure_from=dt.datetime.combine(measure_start, dt.time.min),
            measure_to=dt.datetime.combine(end, dt.time.min),
            session_calendars=session_calendars,
            commission_rules=commission_rules,
        )
        if args.live_semantics and args.trade_notional:
            config.trade_notional = args.trade_notional
        if getattr(args, 'panel', False):
            config.panel_no_trade_band = args.no_trade_band
            config.short_borrow_bps_annual = args.borrow_bps
        return config

    def run_backtest(cell, start, end, measure_start):
        config = _config(start, end, measure_start)
        try:
            r = Backtester(storage, config).run_from_module(
                args.strategy, args.class_name, args.conids, params=dict(cell),
                panel=getattr(args, 'panel', False))
        except Exception as exc:                         # noqa: BLE001
            logging.warning('walk-forward: %s %s..%s failed: %s',
                            cell, start, end, exc)
            return None
        diag = r.diagnostics or {}
        return {
            'sharpe': r.sharpe_ratio, 'sortino': r.sortino_ratio,
            'profit_factor': r.profit_factor, 'total_return': r.total_return,
            'expectancy_bps': r.expectancy_bps, 'trades': r.total_trades,
            'win_rate': r.win_rate, 'max_drawdown': r.max_drawdown,
            # A position held inside the window (possibly opened in warm-up).
            'exposed': bool(diag.get('window_bars_in_market')),
            # Fills before the window: executed, never counted.
            'warmup_fills': diag.get('warmup_fills', 0),
        }

    def score(metrics):
        v = metrics.get(args.metric) if metrics else None
        # A cell that neither traded nor held anything in the window has not
        # been evaluated. Letting its 0.0 or None compete would deploy a
        # configuration nothing was learned about.
        if (v is None or not math.isfinite(v)
                or not _walk_forward_evaluated(metrics)):
            return None
        return float(v)

    total_runs = len(folds) * (len(cells) + 1)
    if not _json_mode:
        console.print(
            f'\n[bold]walk-forward[/bold] {escape(str(args.class_name))} — {len(folds)} folds x '
            f'({len(cells)} cells fitted + 1 tested) = up to {total_runs} backtests')
        console.print(
            f'  {"anchored" if args.anchored else "rolling"} '
            f'train={escape(str(args.train_days))}d test={escape(str(args.test_days))}d, '
            f'selecting on {escape(str(args.metric))}, '
            f'{"live" if args.live_semantics else "accumulate"} semantics')
        console.print(f'  commission: '
                      f'{escape(_commission_text(_config(period_start, period_start, period_start)))}\n')

    def _progress(res):
        # Silent under --json: a progress line on stdout lands INSIDE the JSON
        # document and makes the whole thing unparseable. Found by consuming
        # our own output. Folds take minutes each, so the human-facing run
        # still needs the running commentary — it just cannot share stdout
        # with a machine-readable payload.
        if _json_mode:
            return
        m = res.test_metrics or {}
        chosen = json.dumps(res.chosen) if res.chosen else '—'
        ret = m.get('total_return')
        console.print(
            f'  fold {escape(str(res.fold.index))}: fit {escape(str(res.fold.train_start))}..'
            f'{escape(str(res.fold.train_end))} -> test {escape(str(res.fold.test_start))}..'
            f'{escape(str(res.fold.test_end))}  chose {escape(str(chosen))}  '
            f'OOS return {escape(str(("%+.2f%%" % (ret * 100)) if ret is not None else "—"))}'
            f'  ({escape(str(m.get("trades", 0)))} trades)')

    results = run_walk_forward(folds, cells, run_backtest, score,
                               on_fold=_progress, pass_measure_start=True)

    tested = [r for r in results if _walk_forward_evaluated(r.test_metrics)]
    oos_returns = [r.test_metrics['total_return'] for r in tested
                   if r.test_metrics.get('total_return') is not None]
    compounded = 1.0
    for x in oos_returns:
        compounded *= (1.0 + x)
    compounded -= 1.0
    stability = selection_stability(results)

    payload = {
        'strategy': args.class_name, 'conids': args.conids,
        'folds': len(folds), 'cells': len(cells), 'metric': args.metric,
        'mode': 'anchored' if args.anchored else 'rolling',
        'train_days': args.train_days, 'test_days': args.test_days,
        'warmup_days': warmup,
        # The stamp a persisted run carries, so a walk-forward report says
        # which execution semantics produced it (the default named too).
        'execution': _stamp_execution_params(
            {'_execution_mode': 'accumulate'},
            _config(period_start, period_start, period_start)),
        'oos_compounded_return': compounded,
        'oos_folds_profitable': sum(1 for x in oos_returns if x > 0),
        'oos_folds_tested': len(oos_returns),
        'selection_stability': stability,
        'per_fold': [{
            'fold': r.fold.index,
            'train': [str(r.fold.train_start), str(r.fold.train_end)],
            'test': [str(r.fold.test_start), str(r.fold.test_end)],
            'chosen': r.chosen, 'train_score': r.train_score,
            **{k: v for k, v in (r.test_metrics or {}).items()},
        } for r in results],
    }
    if _json_mode:
        print_json_result(payload, title='walk-forward')
        return

    console.print()
    if not oos_returns:
        console.print('[yellow]no fold produced a tested result — nothing to '
                      'report out-of-sample[/yellow]')
        return
    colour = 'green' if compounded > 0 else 'red'
    console.print(
        f'  [bold]OUT-OF-SAMPLE[/bold]  compounded return '
        f'[{colour}]{compounded:+.2%}[/{colour}] over {len(oos_returns)} folds  '
        f'({escape(str(payload["oos_folds_profitable"]))}/{len(oos_returns)} profitable)')
    if stability is not None:
        scol = 'green' if stability >= 0.5 else 'yellow' if stability >= 0.25 else 'red'
        console.print(
            f'  selection stability [{scol}]{stability:.0%}[/{scol}] — '
            f'how often consecutive folds kept the same cell. Low means the '
            f'procedure is chasing noise, and a positive return above it is '
            f'luck rather than evidence.')
    console.print(
        '\n[dim]This number is out-of-sample by construction: at every fold the\n'
        'parameters were chosen using only data preceding the window they are\n'
        'judged on. There is nothing to deflate — the trial count is one (the\n'
        'rule), not the number of cells it considered.[/dim]\n')


def _handle_backtest_sweep(args: argparse.Namespace):
    """Cartesian-product parameter sweep — run one backtest per grid point,
    persist each to the history store, and print a composite-score
    leaderboard at the end.

    Runs sequentially in-process so all combos share the same loaded data
    and the BacktestStore write path. For true parallelism across sweeps,
    use ``MMRHelpers.backtest_batch`` which spawns subprocess-level
    concurrency.
    """
    import datetime as dt
    import itertools
    from trader.container import Container
    from trader.data.backtest_store import (
        BacktestStore, BacktestRecord, compute_strategy_hash,
    )
    from trader.data.data_access import TickStorage
    from trader.data.universe import UniverseAccessor
    from trader.simulation.backtester import Backtester, BacktestConfig
    from trader.simulation.slippage import get_slippage_model
    from trader.objects import BarSize

    # 1. Parse the grid first so bad input fails fast.
    try:
        grid = json.loads(args.grid)
    except json.JSONDecodeError as ex:
        print_status(f'--grid is not valid JSON: {ex}', success=False)
        return
    if not isinstance(grid, dict) or not grid:
        print_status('--grid must be a non-empty JSON object', success=False)
        return
    keys = list(grid.keys())
    value_lists = []
    for k in keys:
        v = grid[k]
        if not isinstance(v, list) or not v:
            print_status(
                f'grid key {k!r} must map to a non-empty list', success=False,
            )
            return
        value_lists.append(v)
    combos = list(itertools.product(*value_lists))

    # 2. Shared infrastructure — load once, reuse across combos.
    container = Container.instance()
    cfg = container.config()
    duckdb_path = cfg.get('duckdb_path', '')
    history_duckdb_path = cfg.get('history_duckdb_path', '')
    storage = TickStorage(history_duckdb_path)
    accessor = UniverseAccessor(
        duckdb_path, cfg.get('universe_library', 'Universes'),
    )
    bstore = BacktestStore(duckdb_path)

    conids = args.conids
    if args.universe and not conids:
        uni = accessor.get(args.universe)
        if not uni:
            print_status(f'Universe not found: {args.universe}', success=False)
            return
        conids = [sd.conId for sd in uni.security_definitions]
    if not conids:
        print_status('Provide --conids or --universe', success=False)
        return

    bar_size = BarSize.parse_str(args.bar_size)
    config = BacktestConfig(
        start_date=dt.datetime.now() - dt.timedelta(days=args.days),
        end_date=dt.datetime.now(),
        initial_capital=args.capital,
        bar_size=bar_size,
        slippage_model=get_slippage_model('fixed', bps=args.slippage_bps),
        execution_mode='live' if getattr(args, 'live_semantics', False) else 'accumulate',
    )
    if config.execution_mode != 'accumulate':
        # Live semantics include the executor's regular-session rules.
        config.session_calendars = _session_calendars_for(conids, accessor)
    try:
        config.commission_rules = _commission_rules_for(
            conids, accessor, getattr(args, 'commission', None))
    except ValueError as exc:
        print_status(str(exc), success=False)
        return
    backtester = Backtester(storage, config)
    code_hash = compute_strategy_hash(args.strategy)

    # 3. Run each combo.
    results: List[Dict[str, Any]] = []
    for i, combo in enumerate(combos, 1):
        params = {k: v for k, v in zip(keys, combo)}
        if not _json_mode:
            console.print(
                f'[dim]({escape(str(i))}/{len(combos)})[/dim] {escape(str(params))} ...',
                end='',
            )
        try:
            result = backtester.run_from_module(
                args.strategy, args.class_name, conids,
                universe_accessor=accessor, params=params,
            )
        except Exception as ex:
            err = f'{type(ex).__name__}: {ex}'
            results.append({'params': params, 'error': err})
            if not _json_mode:
                console.print(f' [red]ERROR[/red]: {escape(str(err))}')
            continue

        final_equity = (
            float(result.equity_curve.iloc[-1])
            if len(result.equity_curve) > 0 else float(config.initial_capital)
        )
        trades_json = ''
        equity_curve_json = ''
        if getattr(args, 'save_trades', True):
            trades_json = json.dumps([{
                'timestamp': str(t.timestamp), 'conid': int(t.conid),
                'action': str(t.action), 'quantity': float(t.quantity),
                'price': float(t.price), 'commission': float(t.commission),
                'signal_probability': float(t.signal_probability),
                'signal_risk': float(t.signal_risk),
            } for t in result.trades])
            equity_curve_json = _decimate_equity_curve_json(result.equity_curve)

        record = BacktestRecord(
            strategy_path=args.strategy,
            class_name=args.class_name,
            conids=list(conids),
            universe=args.universe or '',
            start_date=config.start_date,
            end_date=config.end_date,
            bar_size=str(bar_size),
            initial_capital=config.initial_capital,
            fill_policy=config.fill_policy,
            slippage_bps=args.slippage_bps,
            commission_per_share=_commission_per_share(config),
            # Stamped like a single `backtest` run: a --live-semantics sweep
            # row must not read as an accumulate one in `backtests show`.
            params=_stamp_execution_params(
                dict(getattr(result, 'applied_params', {}) or {}), config),
            code_hash=code_hash,
            total_trades=result.total_trades,
            total_return=result.total_return,
            sharpe_ratio=result.sharpe_ratio,
            max_drawdown=result.max_drawdown,
            win_rate=result.win_rate,
            final_equity=final_equity,
            sortino_ratio=result.sortino_ratio,
            calmar_ratio=result.calmar_ratio,
            profit_factor=result.profit_factor,
            expectancy_bps=result.expectancy_bps,
            time_in_market_pct=result.time_in_market_pct,
            trades_json=trades_json,
            equity_curve_json=equity_curve_json,
            note=args.note or f'sweep[{args.class_name}]',
        )
        rid = bstore.add(record)
        record.id = rid
        score = _bt_composite_score(record)
        results.append({
            'run_id': rid,
            'params': params,
            'score': score,
            'record': record,
        })
        if not _json_mode:
            console.print(f' run_id=[bold]#{escape(str(rid))}[/] score={score:+.3f}')

    successful = [r for r in results if 'error' not in r]
    successful.sort(key=lambda r: r['score'], reverse=True)
    errors = [r for r in results if 'error' in r]

    # 4. JSON / Rich leaderboard.
    if _json_mode:
        print(_json_dumps({
            'data': {
                'total_combinations': len(combos),
                'successful': len(successful),
                'failed': len(errors),
                'leaderboard': [
                    {
                        'rank': rank,
                        'run_id': r['run_id'],
                        'params': r['params'],
                        'score': r['score'],
                        'total_return': r['record'].total_return,
                        'sharpe_ratio': r['record'].sharpe_ratio,
                        'sortino_ratio': r['record'].sortino_ratio,
                        'profit_factor': (
                            'inf' if r['record'].profit_factor > 1e15
                            else r['record'].profit_factor
                        ),
                        'expectancy_bps': r['record'].expectancy_bps,
                        'total_trades': r['record'].total_trades,
                        'max_drawdown': r['record'].max_drawdown,
                    }
                    for rank, r in enumerate(successful[:args.top], 1)
                ],
                'errors': [
                    {'params': r['params'], 'error': r['error']}
                    for r in errors
                ],
            },
            'title': f'Sweep: {args.class_name}',
        }))
        return

    from rich.table import Table
    from rich.text import Text
    from rich import box as _box

    top_n = min(args.top, len(successful))
    table = Table(
        title=f'{args.class_name} sweep — top {top_n} of '
              f'{len(combos)} combinations (ranked by composite score)',
        box=_box.ROUNDED, pad_edge=False,
    )
    table.add_column('rank', justify='right', width=4)
    table.add_column('id', justify='right', width=5)
    table.add_column('params', overflow='ellipsis', width=36)
    table.add_column('score', justify='right', width=7)
    table.add_column('trades', justify='right', width=6)
    table.add_column('return', justify='right', width=7)
    table.add_column('sharpe', justify='right', width=7)
    table.add_column('sortino', justify='right', width=7)
    table.add_column('pf', justify='right', width=6)
    table.add_column('exp_bps', justify='right', width=8)

    for rank, entry in enumerate(successful[:top_n], 1):
        r = entry['record']
        pdisplay = ', '.join(f'{k}={v}' for k, v in sorted(entry['params'].items()))
        pf_d = '∞' if r.profit_factor > 1e15 else f'{r.profit_factor:.2f}'
        table.add_row(
            _cell(str(rank)),
            _cell(str(entry['run_id'])),
            _cell(pdisplay),
            f'{entry["score"]:+.3f}',
            Text(str(r.total_trades),
                 style=_bt_style(_bt_class_trades, r.total_trades)),
            Text(f'{r.total_return:+.2%}',
                 style=_bt_style(_bt_class_return, r.total_return)),
            Text(f'{r.sharpe_ratio:+.2f}',
                 style=_bt_style(_bt_class_sharpe, r.sharpe_ratio)),
            Text(f'{r.sortino_ratio:+.2f}',
                 style=_bt_style(_bt_class_sortino, r.sortino_ratio)),
            Text(pf_d, style=_bt_style(_bt_class_pf, r.profit_factor)),
            Text(f'{r.expectancy_bps:+.1f}',
                 style=_bt_style(_bt_class_exp_bps, r.expectancy_bps)),
        )
    console.print(table)

    if errors:
        console.print(
            f'[yellow]{len(errors)}/{len(combos)} combination(s) failed — '
            f'first error: {escape(str(errors[0]["error"]))}[/yellow]'
        )


def _handle_backtest(args: argparse.Namespace):
    """Run a backtest using local data."""
    import datetime as dt
    import pandas as pd
    from trader.container import Container
    from trader.data.data_access import TickStorage
    from trader.data.universe import UniverseAccessor
    from trader.objects import BarSize
    from trader.simulation.backtester import Backtester, BacktestConfig, NoSuchStrategyClass

    container = Container.instance()
    cfg = container.config()
    duckdb_path = cfg.get('duckdb_path', '')

    if not duckdb_path:
        print_status('duckdb_path not configured', success=False)
        return

    history_path = cfg.get('history_duckdb_path', '') or duckdb_path
    storage = TickStorage(history_path)

    # Resolve conids
    conids = args.conids
    if not conids and args.universe:
        accessor = UniverseAccessor(duckdb_path, cfg.get('universe_library', 'Universes'))
        universe = accessor.get(args.universe)
        if not universe.security_definitions:
            print_status(f'Universe "{args.universe}" is empty', success=False)
            return
        conids = [d.conId for d in universe.security_definitions]

    if not conids:
        print_status('Specify --conids or --universe', success=False)
        return

    bar_size = BarSize.parse_str(getattr(args, 'bar_size', '1 min'))

    from trader.simulation.slippage import get_slippage_model
    slippage_name = getattr(args, 'slippage_model', 'fixed')
    slippage_bps = getattr(args, 'slippage_bps', 1.0)
    model_kwargs = {'bps': slippage_bps} if slippage_name == 'fixed' else {}
    slippage_model = get_slippage_model(slippage_name, **model_kwargs)

    config = BacktestConfig(
        start_date=dt.datetime.now() - dt.timedelta(days=args.days),
        end_date=dt.datetime.now(),
        initial_capital=args.capital,
        bar_size=bar_size,
        slippage_model=slippage_model,
        execution_mode=(getattr(args, 'execution_mode', None)
                        or ('live' if getattr(args, 'live_semantics', False)
                            else 'accumulate')),
        trade_notional=getattr(args, 'trade_notional', None),
        pyramid_max_adds=getattr(args, 'pyramid_max_adds', None),
    )
    if config.execution_mode != 'accumulate':
        # Live semantics include the executor's regular-session rules: an open
        # outside the venue's regular session is refused, an exit decided
        # outside it fills at the next regular open, and close_by_time moves on
        # an early close. Calendars come from the universe definitions.
        config.session_calendars = _session_calendars_for(
            conids, UniverseAccessor(duckdb_path, cfg.get('universe_library', 'Universes')))
    try:
        config.commission_rules = _commission_rules_for(
            conids, UniverseAccessor(duckdb_path, cfg.get('universe_library', 'Universes')),
            getattr(args, 'commission', None))
    except ValueError as exc:
        print_status(str(exc), success=False)
        return

    backtester = Backtester(storage, config)

    # Merge --params JSON + --param KEY=VALUE into a single dict. Any
    # malformed entry is a user error — surface the exact failure without
    # running a 180s backtest that would be discarded anyway.
    try:
        param_overrides = _parse_backtest_param_args(
            getattr(args, 'params', None),
            getattr(args, 'param', []) or [],
        )
    except ValueError as e:
        print_status(str(e), success=False)
        return

    try:
        accessor = UniverseAccessor(duckdb_path, cfg.get('universe_library', 'Universes'))
        result = backtester.run_from_module(
            args.strategy, args.class_name, conids,
            universe_accessor=accessor,
            params=param_overrides or None,
        )
    except FileNotFoundError as e:
        print_status(str(e), success=False)
        return
    except (ValueError, NoSuchStrategyClass) as e:
        print_status(str(e), success=False)
        return
    except Exception as e:
        print_status(f'{type(e).__name__}: {e}', success=False)
        return

    # Build summary. Distinguish "strategy emitted no trades" from "strategy
    # lost everything" — both used to render as `win_rate: 0.00%` which is
    # misleading when scanning `backtests list`.
    if result.total_trades == 0:
        win_rate_display = 'n/a (no trades)'
    else:
        win_rate_display = f'{result.win_rate:.2%}'

    # Profit factor is ∞ when a run has wins but no losses — render it as
    # the glyph rather than a raw 1e18 so humans can tell the difference
    # from "merely huge" values.
    pf = result.profit_factor
    pf_display = '∞' if pf > 1e15 else f'{pf:.2f}'

    summary = {
        'total_return':       f'{result.total_return:.2%}',
        'sharpe_ratio':       f'{result.sharpe_ratio:.2f}',
        'sortino_ratio':      f'{result.sortino_ratio:.2f}',
        'calmar_ratio':       f'{result.calmar_ratio:.2f}',
        'max_drawdown':       f'{result.max_drawdown:.2%}',
        'profit_factor':      pf_display,
        'expectancy_bps':     f'{result.expectancy_bps:+.1f} bps',
        'win_rate':           win_rate_display,
        'time_in_market':     f'{result.time_in_market_pct:.1%}',
        'total_trades':       result.total_trades,
        **_bt_result_count_fields(result),
        **_bt_session_bar_fields(result),
        'commission':         _commission_text(config),
        'start_date':         str(result.start_date)[:10],
        'end_date':           str(result.end_date)[:10],
        'final_equity':       f'{result.equity_curve.iloc[-1]:,.2f}' if len(result.equity_curve) > 0 else str(config.initial_capital),
    }

    # Sanity warning: sharpe on very short windows is statistically noise.
    # Surface it to stderr rather than burying it — real strategies rarely
    # have sharpe > 5.
    span_days = (config.end_date - config.start_date).days
    if (
        result.total_trades > 0
        and span_days < 14
        and abs(result.sharpe_ratio) > 5.0
        and not _json_mode
    ):
        console.print(
            f'[yellow]⚠ Sharpe {result.sharpe_ratio:.2f} over only {escape(str(span_days))} days '
            f'is almost certainly noise — extend the window before trusting this signal.[/yellow]'
        )

    # Persist the run to the backtest history store so it survives the
    # process. `--no-save` opts out; `--save-trades` opts in to persisting
    # the full trade + equity-curve detail alongside the summary metrics.
    run_id: Optional[int] = None
    if not getattr(args, 'no_save', False):
        try:
            from trader.data.backtest_store import (
                BacktestStore, BacktestRecord, compute_strategy_hash,
            )
            bstore = BacktestStore(duckdb_path)

            final_equity = (
                float(result.equity_curve.iloc[-1])
                if len(result.equity_curve) > 0 else float(config.initial_capital)
            )

            trades_json = ''
            equity_curve_json = ''
            if getattr(args, 'save_trades', False):
                # Coerce everything to native Python types — numpy scalars
                # (np.int64 from DataFrame groupby, np.float64 from arithmetic)
                # break json.dumps without a default= hook.
                trades_json = json.dumps([{
                    'timestamp': str(t.timestamp),
                    'conid': int(t.conid),
                    'action': str(t.action),
                    'quantity': float(t.quantity),
                    'price': float(t.price),
                    'commission': float(t.commission),
                    'signal_probability': float(t.signal_probability),
                    'signal_risk': float(t.signal_risk),
                } for t in result.trades])
                equity_curve_json = _decimate_equity_curve_json(result.equity_curve)

            # Capture effective --param overrides so `backtests show` can
            # display what was varied. ``applied_params`` is populated by
            # ``run_from_module`` after ``apply_param_overrides`` coerces
            # each entry to its class-attr type.
            params: Dict[str, Any] = dict(getattr(result, 'applied_params', {}) or {})
            # Runs under different execution semantics are not comparable —
            # stamp the mode (and notional) so `backtests show` surfaces it.
            _stamp_execution_params(params, config)

            record = BacktestRecord(
                strategy_path=args.strategy,
                class_name=args.class_name,
                conids=list(conids),
                universe=getattr(args, 'universe', '') or '',
                start_date=config.start_date,
                end_date=config.end_date,
                sortino_ratio=result.sortino_ratio,
                calmar_ratio=result.calmar_ratio,
                profit_factor=result.profit_factor,
                expectancy_bps=result.expectancy_bps,
                time_in_market_pct=result.time_in_market_pct,
                bar_size=str(bar_size),
                initial_capital=config.initial_capital,
                fill_policy=config.fill_policy,
                slippage_bps=slippage_bps if slippage_name == 'fixed' else 0.0,
                commission_per_share=_commission_per_share(config),
                params=params,
                code_hash=compute_strategy_hash(args.strategy),
                total_trades=result.total_trades,
                total_return=result.total_return,
                sharpe_ratio=result.sharpe_ratio,
                max_drawdown=result.max_drawdown,
                win_rate=result.win_rate,
                final_equity=final_equity,
                trades_json=trades_json,
                equity_curve_json=equity_curve_json,
                note=getattr(args, 'note', '') or '',
                sweep_id=getattr(args, 'sweep_id', None),
            )
            run_id = bstore.add(record)
            summary['run_id'] = run_id
        except Exception as ex:
            # ALWAYS log to stderr — even in --json mode — so sweep
            # parents can see *why* a child failed. Previously this only
            # went to rich's console (stdout) and was suppressed in JSON
            # mode, making 1080 silent persist failures look like 1080
            # successes to the sweep parent.
            import traceback
            sys.stderr.write(f'PERSIST_FAILED: {type(ex).__name__}: {ex}\n')
            sys.stderr.write(traceback.format_exc())
            sys.stderr.flush()
            if not _json_mode:
                console.print(f'[yellow]Could not persist backtest run: {escape(str(ex))}[/yellow]')

    summary_only = getattr(args, 'summary_only', False)
    if _json_mode:
        trades_data: List[Dict[str, Any]] = []
        if not summary_only:
            for t in result.trades:
                trades_data.append({
                    'timestamp': str(t.timestamp),
                    'conid': t.conid,
                    'action': str(t.action),
                    'quantity': t.quantity,
                    'price': t.price,
                    'commission': t.commission,
                    'signal_probability': t.signal_probability,
                    'signal_risk': t.signal_risk,
                })
        # JSON ∞ is non-standard; serialize it as the string "inf" so a
        # parser can branch on it without silently turning ∞ into null.
        def _jsonable_float(x: float):
            if x == float('inf'): return 'inf'
            if x == float('-inf'): return '-inf'
            if x != x: return None  # NaN
            return x

        data = {
            'summary': {
                'total_return':       result.total_return,
                'sharpe_ratio':       result.sharpe_ratio,
                'sortino_ratio':      result.sortino_ratio,
                'calmar_ratio':       result.calmar_ratio,
                'max_drawdown':       result.max_drawdown,
                'profit_factor':      _jsonable_float(result.profit_factor),
                'expectancy_bps':     result.expectancy_bps,
                # Mirror the Rich path: None when no trades, numeric otherwise.
                'win_rate':           (result.win_rate if result.total_trades > 0 else None),
                'time_in_market_pct': result.time_in_market_pct,
                'total_trades':       result.total_trades,
                # total_trades is FILLS. Exits are what win_rate /
                # profit_factor / expectancy_bps are counted over.
                **_bt_result_count_fields(result),
                **_bt_session_bar_fields(result),
                'commission':         _commission_text(config),
                'start_date':         str(result.start_date)[:10],
                'end_date':           str(result.end_date)[:10],
                'final_equity':       float(result.equity_curve.iloc[-1]) if len(result.equity_curve) > 0 else config.initial_capital,
                # run_id is populated above if persistence succeeded; None
                # if the user passed --no-save or persistence failed.
                'run_id':             run_id,
                'applied_params':     dict(getattr(result, 'applied_params', {}) or {}),
            },
        }
        if not summary_only:
            data['trades'] = trades_data
        print(_json_dumps({
            'data': data,
            'title': f'Backtest: {args.class_name}',
        }))
        return

    # Rich output
    print_dict(summary, title=f'Backtest: {args.class_name}')

    if result.trades and summary_only:
        console.print(f'[dim]{len(result.trades)} trades, not listed (--summary-only)[/dim]')
    elif result.trades:
        rows = []
        for t in result.trades:
            rows.append({
                'time': str(t.timestamp)[:19],
                'conid': t.conid,
                'action': str(t.action),
                'qty': t.quantity,
                'price': f'{t.price:.2f}',
                'commission': f'{t.commission:.3f}',
                'prob': f'{t.signal_probability:.2f}',
            })
        print_df(pd.DataFrame(rows), title='Trades')


# ------------------------------------------------------------------
# Data handler (local-only, no service needed)
# ------------------------------------------------------------------

def _handle_data(args: argparse.Namespace):
    """Handle data subcommands."""
    action = getattr(args, 'data_action', None)
    if not action:
        console.print('[yellow]Usage: data summary|query|download|migrate-symbols|refresh|status[/yellow]')
        return

    if action == 'summary':
        _handle_data_summary()
    elif action == 'query':
        _handle_data_query(args)
    elif action == 'download':
        _handle_data_download(args)
    elif action == 'migrate-symbols':
        _handle_data_migrate_symbols(args)
    elif action == 'migrate-timezone':
        _handle_data_migrate_timezone(args)
    elif action == 'dedup-daily':
        _handle_data_dedup_daily(args)
    elif action == 'backup':
        _handle_data_backup(args)
    elif action == 'compact':
        _handle_data_compact(args)
    elif action == 'refresh':
        _handle_data_refresh(args)
    elif action == 'status':
        _handle_data_status()
    elif action == 'audit':
        _handle_data_audit(args)
    elif action == 'quarantine-bad-bars':
        _handle_quarantine_bad_bars(args)
    else:
        console.print(f'[yellow]Unknown data action: {escape(str(action))}[/yellow]')


_SUMMARY_DISPLAY_TZ = 'America/New_York'
_SUMMARY_CLOCK = '(times in New York)'


def _summary_time(stamp) -> str:
    """A stored bar's time on the one clock both inventories show. `history list` showed the
    machine's, beside `data summary`'s New York time, and neither said which it was."""
    import pandas as pd
    if pd.isna(stamp):
        return ''
    stamp = pd.Timestamp(stamp)
    return str(stamp.tz_convert(_SUMMARY_DISPLAY_TZ) if stamp.tzinfo else stamp)[:19]


def _conid_symbol_map(accessor) -> Dict[int, str]:
    """conId -> ticker for every definition in every local universe.

    Built from ONE pass over the catalogue. Per-conId
    ``resolve_symbol(conid, first_only=True)`` re-read every universe on each
    cache miss, which over ~1,000 series is most of a minute by itself. The
    preference order is the one resolve_universe applies: universes in
    list_universes() order, then a stable sort on the accessor's secType
    ranking, first wins.

    A row whose conId ``int()`` cannot read is left out and SAID: `universe
    import` stores every field as text, so a file with no conId column leaves
    rows whose conId is '' - and one of them used to end `data summary` with
    ``ValueError: invalid literal for int()``. Such a row names no series (the
    store keys bars by the number). A conId ``int()`` does read - an int, or
    digit text such as '4391' - is mapped exactly as before.
    """
    candidates: Dict[int, list] = {}
    unreadable = []     # (universe, symbol, conId as stored) of every row left out
    for universe in accessor.get_all():
        for definition in universe.security_definitions:
            try:
                con_id = int(definition.conId)
            except (TypeError, ValueError):
                unreadable.append((universe.name, getattr(definition, 'symbol', ''), definition.conId))
                continue
            candidates.setdefault(con_id, []).append(definition)
    ranking = list(accessor.sorted_types)

    def _rank(definition) -> int:
        return ranking.index(definition.secType) if definition.secType in ranking else len(ranking)

    if unreadable:
        # Through `console`, not `logging`: the CLI switches logging off unless
        # --debug is given, and under --json `console` writes to stderr, so the
        # one JSON document on stdout stays one document.
        named = ', '.join(f'{name}: {symbol!r} (conId {con_id!r})' for name, symbol, con_id in unreadable[:10])
        more = f', and {len(unreadable) - 10} more' if len(unreadable) > 10 else ''
        note = escape(f'Note: {len(unreadable)} catalogue row(s) have a conId that is not a number and name '
                      f'no series here - {named}{more}')
        console.print(f'[yellow]{note}[/yellow]')
    return {cid: sorted(defs, key=_rank)[0].symbol for cid, defs in candidates.items()}


def _data_summary_frame(storage, accessor):
    """The `data summary` table: one row per stored (symbol, bar_size).

    Columns: conId, symbol, bar_size, start, end, rows, placeholders. start/end
    are tz-aware Timestamps (America/New_York) spanning REAL bars; ``rows`` is
    every stored row and ``placeholders`` the all-NULL markers among them.

    Storage keys can be conIds (ints stored as strings) or raw ticker strings —
    the latter from `data download` runs for a symbol not yet in the local
    universe. A numeric key is resolved back to a ticker when the catalogue
    knows it and shown as-is otherwise; a ticker key gets an empty conId so it
    still shows up instead of silently disappearing.
    """
    import pandas as pd

    columns = ['conId', 'symbol', 'bar_size', 'start', 'end', 'rows', 'placeholders']
    inventory = storage.series_summary()
    if inventory.empty:
        return pd.DataFrame(columns=columns)
    names = _conid_symbol_map(accessor)

    rows = []
    for rec in inventory.itertuples(index=False):
        key = str(rec.symbol)
        try:
            con_id: Optional[int] = int(key)
        except (TypeError, ValueError):
            con_id = None
        start = rec.start.tz_convert(_SUMMARY_DISPLAY_TZ) if pd.notna(rec.start) else None
        end = rec.end.tz_convert(_SUMMARY_DISPLAY_TZ) if pd.notna(rec.end) else None
        rows.append({
            'conId': key if con_id is not None else '',
            'symbol': names.get(con_id, key) if con_id is not None else key,
            'bar_size': rec.bar_size,
            'start': start,
            'end': end,
            'rows': int(rec.rows),
            'placeholders': int(rec.rows) - int(rec.bars),
        })
    return pd.DataFrame(rows, columns=columns)


def _data_summary_table(*, as_json: bool):
    """Format the inventory with UTC offsets for JSON and wall times for the terminal."""
    from trader.container import Container
    from trader.data.data_access import TickStorage
    from trader.data.universe import UniverseAccessor

    container = Container.instance()
    cfg = container.config()
    duckdb_path = cfg.get('duckdb_path', '')

    if not duckdb_path:
        return None

    history_path = cfg.get('history_duckdb_path', '') or duckdb_path
    storage = TickStorage(history_path)
    accessor = UniverseAccessor(duckdb_path, cfg.get('universe_library', 'Universes'), report=True)

    df = _data_summary_frame(storage, accessor)
    if not df.empty:
        # JSON keeps the offset (ISO 8601) so a consumer cannot mistake the
        # New York wall clock for UTC; the table shows the wall clock.
        if as_json:
            fmt = lambda ts: ts.isoformat() if ts is not None else None  # noqa: E731
        else:
            fmt = lambda ts: str(ts)[:19] if ts is not None else ''  # noqa: E731
        df['start'] = [fmt(ts) for ts in df['start']]
        df['end'] = [fmt(ts) for ts in df['end']]
    return df


def _handle_data_summary():
    df = _data_summary_table(as_json=_json_mode)
    if df is None:
        print_status('duckdb_path not configured', success=False)
        return
    print_df(df, title='Data Summary' if _json_mode else f'Data Summary {_SUMMARY_CLOCK}')


def _handle_data_query(args: argparse.Namespace):
    """Query local OHLCV data from DuckDB."""
    import datetime as dt
    import pandas as pd
    from trader.container import Container
    from trader.data.data_access import TickStorage
    from trader.data.store import DateRange
    from trader.data.universe import UniverseAccessor
    from trader.objects import BarSize

    container = Container.instance()
    cfg = container.config()
    duckdb_path = cfg.get('duckdb_path', '')

    if not duckdb_path:
        print_status('duckdb_path not configured', success=False)
        return

    history_path = cfg.get('history_duckdb_path', '') or duckdb_path
    storage = TickStorage(history_path)
    accessor = UniverseAccessor(duckdb_path, cfg.get('universe_library', 'Universes'))

    # Resolve symbol to the storage key used by `data download`:
    # conId when the ticker is registered in the universe, otherwise the raw
    # symbol string (which `data download` falls back to when it can't
    # resolve). Try conId-first so normal lookups still work for registered
    # symbols.
    #
    # A digits-only argument is a conId HERE (every other command reads it as
    # a ticker): bars are stored under the conId, and this is the only way to
    # read a series whose instrument is in no universe. Which bars are read is
    # decided exactly as before; what the catalogue adds is the NAME of the
    # instrument they belong to, so `data query 4391` cannot show AMD's bars
    # to someone who typed a Tokyo ticker without saying so.
    symbol = args.symbol
    storage_key: Union[int, str]
    listing = None
    others: list = []
    notes: List[str] = []
    if symbol.isnumeric():
        storage_key = int(symbol)
        try:
            named = accessor.resolve_symbol(storage_key)
            listing = named[0] if named else None
        except Exception as ex:
            # The read never depended on the catalogue for a number, and still
            # does not: the bars are returned, unnamed, and this says why.
            notes.append(f'the instrument of conId {storage_key} could not be looked up '
                         f'in the universes ({ex}); the bars are those stored under that conId.')
    else:
        results = accessor.resolve_symbol(symbol)
        if results:
            # The first stored listing, as before; the others are named.
            listing = results[0]
            storage_key = listing.conId
            others = [d for d in _distinct_listings(results) if d.conId != listing.conId]
        else:
            # Fall through to raw-symbol key so that data downloaded before
            # the symbol was registered is still readable.
            storage_key = symbol
            notes.append(f'{symbol!r} is in no universe: these are the bars stored under '
                         f'the name as typed, if any.')

    bar_size = BarSize.parse_str(getattr(args, 'bar_size', '1 day'))
    tickdata = storage.get_tickdata(bar_size)

    date_range = DateRange(
        start=dt.datetime.now() - dt.timedelta(days=args.days),
        end=dt.datetime.now()
    )

    df = tickdata.read(storage_key, date_range=date_range)
    out, dropped = _query_output_frame(
        df, include_placeholders=bool(getattr(args, 'include_placeholders', False)))
    if args.tail:
        out = out.tail(args.tail)

    def _listing_fields(definition) -> Dict[str, Any]:
        return {'conId': definition.conId, 'symbol': definition.symbol,
                'exchange': (getattr(definition, 'primaryExchange', '')
                             or getattr(definition, 'exchange', '') or None),
                'currency': getattr(definition, 'currency', '') or None}

    if listing is not None:
        instrument = _listing_fields(listing)
        where = f"{instrument['exchange'] or '?'}, {instrument['currency'] or '?'}"
        if symbol.isnumeric():
            title = f"Data: conId {storage_key} - {instrument['symbol']} ({where}) ({bar_size})"
        else:
            title = f"Data: {symbol} - conId {instrument['conId']} ({where}) ({bar_size})"
    elif symbol.isnumeric():
        instrument = {'conId': storage_key, 'symbol': None, 'exchange': None, 'currency': None}
        title = (f'Data: conId {storage_key} - no instrument with this conId is in a universe '
                 f'({bar_size})')
    else:
        instrument = {'conId': None, 'symbol': symbol, 'exchange': None, 'currency': None}
        title = f'Data: {symbol} ({bar_size})'

    other_listings = [_listing_fields(d) for d in others]
    if other_listings:
        named_others = ', '.join(
            f"{o['conId']} ({o['exchange'] or '?'}/{o['currency'] or '?'})" for o in other_listings)
        notes.append(
            f"{symbol!r} is stored for {len(other_listings) + 1} instruments. These are the bars "
            f"of conId {instrument['conId']} ({instrument['exchange'] or '?'}/"
            f"{instrument['currency'] or '?'}), the first stored; also stored: {named_others}. "
            f"Read another by its conId (`mmr data query <conId>`) or as TICKER.EXCHANGE.")
    if symbol.isnumeric() and out.empty:
        notes.append(
            f'no bars are stored under conId {storage_key}: a number is read as a conId by this '
            f'command. A ticker made of digits is looked up with '
            f'`mmr resolve <ticker> --exchange <venue>`; query the conId that names.')

    if _json_mode:
        records = json.loads(out.to_json(orient='records')) if not out.empty else []
        print(_json_dumps({'data': records, 'title': title,
                           'placeholders_dropped': dropped,
                           'instrument': instrument,
                           'other_listings': other_listings,
                           'notes': notes}))
        return
    print_df(out, title=title)
    if out.empty:
        # An empty frame is printed without its title: say what was asked for.
        console.print(f'[dim]{escape(str(title))}[/dim]')
    for note in notes:
        console.print(f'[yellow]Note: {escape(str(note))}[/yellow]')
    if dropped:
        console.print(f'[dim]{escape(str(dropped))} placeholder row(s) with no OHLC hidden '
                      f'(--include-placeholders to show)[/dim]')


def _what_to_show_name(value):
    """WhatToShow int -> enum name; None for a missing value; an int the enum
    does not know is shown as UNKNOWN(n) rather than passed off as valid."""
    import math
    from trader.objects import WhatToShow
    if value is None or (isinstance(value, float) and math.isnan(value)):
        return None
    try:
        return WhatToShow(int(value)).name
    except (ValueError, TypeError):
        return f'UNKNOWN({value})'


def _query_output_frame(df, include_placeholders: bool = False):
    """Shape a TickData read for `data query` output. Returns (frame, dropped).

    * The bar timestamp becomes the first column, ``date``, as an ISO 8601
      string WITH its offset. It lived only in the index, which
      ``to_json(orient='records')`` drops, so `--json` rows carried no time at
      all and nobody could tell which day a close belonged to.
    * Rows whose open/high/low/close are ALL null are placeholders the IB
      worker writes for weekends and empty sessions. They are dropped unless
      ``include_placeholders``; the count is returned so the caller can say so.
    * ``what_to_show`` is rendered as its WhatToShow name.
    """
    import pandas as pd

    if df is None or df.empty:
        return pd.DataFrame(), 0
    ohlc = [c for c in ('open', 'high', 'low', 'close') if c in df.columns]
    dropped = 0
    if ohlc and not include_placeholders:
        placeholder = df[ohlc].isna().all(axis=1)
        dropped = int(placeholder.sum())
        df = df[~placeholder]
    out = df.copy()
    out.insert(0, 'date', [pd.Timestamp(ts).isoformat() for ts in out.index])
    out = out.reset_index(drop=True)
    if 'what_to_show' in out.columns:
        out['what_to_show'] = [_what_to_show_name(v) for v in out['what_to_show']]
    return out, dropped


def _try_get_exchange_calendar_for(security):
    """Exchange calendar for a SecurityDefinition, or None when neither
    primaryExchange nor exchange maps to one. One shared lookup
    (session_guard.calendar_for) so every caller agrees."""
    from trader.data.session_guard import calendar_for
    return calendar_for(security)


def _is_us_listing(security) -> bool:
    from trader.data.listing_guard import is_us_listing
    return is_us_listing(security)


def _listing_source_mismatch(security, source: str) -> str:
    """Why this instrument must not be filled from ``source``, or '' (one
    shared rule — see trader/data/listing_guard.py)."""
    from trader.data.listing_guard import listing_source_mismatch
    return listing_source_mismatch(security, source)


_US_TICKER_SOURCES = frozenset({'twelvedata', 'massive'})


def _distinct_listings(definitions):
    """One entry per conId, first occurrence kept, order preserved.

    A local resolve returns one record per UNIVERSE the instrument is in, and
    those records can differ only in routing (AIG: ``exchange='SMART'`` from
    the portfolio universe, ``'NYSE'`` from another). That is one instrument,
    and `mmr resolve AIG` reported it as "2 listings (ambiguous)" — which
    sends a caller looking for a disambiguator that does not exist. A record
    with no conId cannot be shown to be a duplicate and is always kept.
    """
    seen: set = set()
    distinct = []
    for definition in definitions or []:
        con_id = getattr(definition, 'conId', None)
        if con_id:
            if con_id in seen:
                continue
            seen.add(con_id)
        distinct.append(definition)
    return distinct


def _resolve_download_listing(symbol: str, source: str, accessor, rpc_mmr,
                              exchange: str = '', currency: str = ''):
    """``(security_definition | None, refusal, registered)`` for an ad-hoc download.

    The name must come down to EXACTLY ONE listing in the market the source
    serves. This used to take the first local match across every universe and,
    failing that, the first row IB returned — which is how a US ticker became
    a Mexican or Australian conId (see ``_listing_source_mismatch``). Several
    candidates is an ambiguity the operator resolves; it is never a pick.

    Which listings are candidates is ``listing_guard.source_listings`` - the
    one function the data service asks too (`mmr history --symbol`), so the
    two download commands cannot count differently.
    """
    from trader.data import listing_guard

    def unique(definitions) -> list:
        return listing_guard.source_listings(definitions, source, exchange, currency)

    describe = listing_guard.describe_listings

    local = unique(accessor.resolve_symbol(symbol))
    if len(local) == 1:
        return local[0], '', False
    if len(local) > 1:
        return None, (f'{symbol!r} is ambiguous in the local universes: {describe(local)}. '
                      f'Pass --exchange/--currency to choose one.'), False

    if rpc_mmr is None:
        return None, (f'could not resolve to a conId (not in a local universe, and '
                      f'trader_service is unreachable). Add it first: '
                      f'`mmr universe add downloads {symbol}`'), False
    hint_currency = currency or ('USD' if source in _US_TICKER_SOURCES else '')
    try:
        discovered = unique(rpc_mmr.discover_listings(
            symbol, exchange=exchange, currency=hint_currency))
    except Exception as ex:
        return None, f'resolve via trader_service failed: {ex}', False
    if not discovered:
        market = 'a US listing' if source in _US_TICKER_SOURCES and not (exchange or currency) else 'a listing'
        return None, (f'could not resolve to {market} conId. Add it first: '
                      f'`mmr universe add downloads {symbol}`'), False
    if len(discovered) > 1:
        return None, (f'{symbol!r} is ambiguous at IB: {describe(discovered)}. '
                      f'Pass --exchange/--currency to choose one.'), False

    # Persist into a "downloads" universe so the resolution sticks for future
    # runs — matches the auto-register behaviour of `propose --group`.
    sec_def = discovered[0]
    # get() gives an empty universe for a missing name; it raises only when
    # the stored universe could not be read, and that must not be answered by
    # writing a new one over it.
    lasting = universe_an_instrument_is_registered_in(sec_def)
    universe = accessor.get(lasting)
    if universe is None:
        from trader.data.universe import Universe
        universe = Universe(name=lasting, security_definitions=[sec_def])
    elif not any(sd.conId == sec_def.conId for sd in universe.security_definitions):
        universe.security_definitions.append(sec_def)
    accessor.update(universe)
    return sec_def, '', True


def _handle_data_download(args: argparse.Namespace):
    """Download data from the selected source directly to local DuckDB.

    Incremental by default: uses TickData.missing() to skip date ranges
    already present in storage. A symbol that cannot be resolved to a
    SecurityDefinition is REFUSED - storing it under its ticker would make the
    rows invisible to every conId-keyed read and split the instrument's
    history the moment the symbol did resolve.
    """
    import datetime as dt
    from trader.container import Container
    from trader.data import adjustment_seams
    from trader.data.data_access import session_fetch_window, TickStorage
    from trader.data.store import DateRange
    from trader.data.universe import UniverseAccessor
    from trader.objects import BarSize

    container = Container.instance()
    cfg = container.config()
    duckdb_path = cfg.get('duckdb_path', '')
    source = getattr(args, 'source', 'massive')

    api_key = ''
    if source == 'twelvedata':
        api_key = cfg.get('twelvedata_api_key', '')
        if not api_key:
            print_status('twelvedata_api_key not configured (set TWELVEDATA_API_KEY env var)', success=False)
            return
    elif source == 'massive':
        api_key = cfg.get('massive_api_key', '')
        if not api_key:
            print_status('massive_api_key not configured in trader.yaml', success=False)
            return
    elif source == 'ib':
        # IB needs no API key — uses the trader_service / Gateway connection.
        # We'll spin a short-lived IBHistoryWorker connection per call.
        pass
    else:
        print_status(f'Unknown source: {source!r}', success=False)
        return

    if not duckdb_path:
        print_status('duckdb_path not configured', success=False)
        return

    bar_size = BarSize.parse_str(getattr(args, 'bar_size', '1 day'))
    history_path = cfg.get('history_duckdb_path', '') or duckdb_path
    storage = TickStorage(history_path)
    accessor = UniverseAccessor(duckdb_path, cfg.get('universe_library', 'Universes'))

    if source == 'twelvedata':
        from trader.listeners.twelvedata_history import TwelveDataHistoryWorker
        worker = TwelveDataHistoryWorker(twelvedata_api_key=api_key)
    elif source == 'massive':
        from trader.listeners.massive_history import MassiveHistoryWorker
        worker = MassiveHistoryWorker(massive_api_key=api_key)
    else:  # source == 'ib'
        from trader.listeners.ib_history_worker import IBHistoryWorker
        import os as _os
        # docker-entrypoint.sh writes the resolved IB_SERVER_* values to
        # /home/trader/.mmr_env on container start. Interactive bash logins
        # source it via .bash_profile, but `docker exec` non-interactive
        # subprocesses don't see it. Source it manually so refreshes run
        # from cron OR docker exec both pick up the right port.
        mmr_env = Path('/home/trader/.mmr_env')
        if mmr_env.exists():
            for line in mmr_env.read_text().splitlines():
                line = line.strip()
                if not line.startswith('export '): continue
                kv = line[len('export '):].split('=', 1)
                if len(kv) == 2:
                    _os.environ.setdefault(kv[0].strip(), kv[1].strip().strip('"'))
        # YAML's ib_server_address defaults to 127.0.0.1 (host-mode default)
        # but Docker overrides via env to ib-gateway. Same for the port.
        trading_mode = (_os.environ.get('TRADING_MODE')
                        or cfg.get('trading_mode', 'paper')).lower()
        port_key = 'ib_live_port' if trading_mode == 'live' else 'ib_paper_port'
        ib_addr = _os.environ.get('IB_SERVER_ADDRESS') or cfg.get('ib_server_address', '127.0.0.1')
        ib_port = int(_os.environ.get('IB_SERVER_PORT')
                      or cfg.get(port_key, 4002 if trading_mode == 'paper' else 4001))
        # Use a pid-based clientId so concurrent invocations and
        # leftover stale connections from prior failed runs don't
        # collide. ib_async uses clientId for connection identity, and
        # IB rejects a re-connect with the same ID for ~30s even after
        # the prior connection died.
        base = int(cfg.get('trading_runtime_ib_client_id', 5)) + 100
        client_id = base + (_os.getpid() % 100)  # 100..199 range
        worker = IBHistoryWorker(
            ib_server_address=ib_addr,
            ib_server_port=ib_port,
            ib_client_id=client_id,
        )
        # One persistent event loop for the worker's whole lifetime. The IB
        # connection (socket + reader tasks) binds to the loop it first connects
        # on; calling asyncio.run() per fetch would create a fresh loop each time
        # and every request after the first would silently time out — and a timed
        # out request gets backfilled with NaN bars. Drive all fetches on this
        # single loop instead.
        _ib_loop = asyncio.new_event_loop()

    # If trader_service is reachable, fall back to it for symbols that aren't
    # in the local universe so rows end up conId-keyed (instead of strings
    # like "JPM"). Without this, tickers the user hasn't explicitly added to
    # a universe get persisted under their symbol string and show up with
    # a blank conId in `data summary`. The PROBE is kept tight (1s) so a
    # misconfigured or down trader_service doesn't make the CLI look hung; the
    # question itself is IB's to answer, which took 2.6 s for BHP - with the
    # probe's second it was always refused.
    rpc_mmr = None
    candidate = None
    try:
        from trader.sdk import MMR  # local import — avoids SDK cost when unused
        candidate = MMR(
            rpc_address=cfg.get('zmq_rpc_server_address'),
            rpc_port=cfg.get('zmq_rpc_server_port'),
            timeout=30,
        )
        candidate.connect()
        # Soft probe — if trader_service isn't up, skip silently
        candidate._rpc.rpc(timeout=1).get_status()  # type: ignore[attr-defined]
        rpc_mmr = candidate
    except Exception:
        # connect() may have opened a socket before the probe failed — close the
        # CANDIDATE (the old code closed rpc_mmr, which is still None on the
        # failure path, so the connected candidate leaked its socket).
        if candidate is not None:
            try: candidate.close()
            except Exception: pass
        rpc_mmr = None

    # One instant for the whole run, in UTC; each symbol's window is expressed in
    # ITS venue's timezone below. This used to be the container's naive local
    # clock handed to vendors that read it as exchange time (a Pacific host cut
    # the window three hours short for a US listing).
    now_utc = dt.datetime.now(dt.timezone.utc)
    completed = 0
    no_data = 0
    failed = 0
    skipped_up_to_date = 0
    total_rows_written = 0
    # Stored histories found on another split basis than the source's
    # (trader/data/adjustment_seams.py): re-downloaded whole, or refused.
    rebuilt: List[str] = []
    seams: List[str] = []
    tickdata = storage.get_tickdata(bar_size)

    # Refresh jobs hand over the universe's exact instruments; an ad-hoc
    # `data download SYMBOL` resolves each name itself (see _resolve_download_listing).
    # One work item per INSTRUMENT, not per name: a universe can hold two
    # listings of one ticker, and keying by symbol downloaded one of them
    # twice and the other never.
    exact_definitions = list(getattr(args, 'security_definitions', None) or [])
    work = ([(str(getattr(sd, 'symbol', '')), sd) for sd in exact_definitions]
            if exact_definitions else [(symbol, None) for symbol in args.symbols])
    exchange_hint = str(getattr(args, 'exchange', '') or '')
    currency_hint = str(getattr(args, 'currency', '') or '')

    for symbol, sec_def in work:
        conid = None
        refusal = ''
        if sec_def is None:
            sec_def, refusal, registered = _resolve_download_listing(
                symbol, source, accessor, rpc_mmr,
                exchange=exchange_hint, currency=currency_hint)
            if registered and not _json_mode:
                console.print(f'[dim]  registered {escape(str(symbol))} → conId {escape(str(sec_def.conId))} in universe "{escape(universe_an_instrument_is_registered_in(sec_def))}"[/dim]')
        if sec_def is not None and not refusal:
            refusal = _listing_source_mismatch(sec_def, source)
        if refusal:
            failed += 1
            if not _json_mode:
                console.print(f'[yellow]  {escape(str(symbol))}: refused - {escape(str(refusal))}[/yellow]')
            continue
        if sec_def is not None:
            conid = sec_def.conId

        # A symbol that would not resolve is REFUSED, not stored under its
        # ticker. This used to fall back to a ticker-keyed write, which
        # contradicts the project's own first design principle: a conId must
        # resolve exactly or fail, never coerce to a string.
        #
        # The harm is concrete rather than theoretical. A ticker is not a
        # unique instrument identifier - that is the entire reason conIds
        # exist - so a ticker-keyed row does not say WHICH instrument it
        # describes. It is invisible to every conId-keyed read (sector maps,
        # strategy subscriptions, `resolve`), and if the symbol later does
        # resolve, the same instrument ends up split across two keys with no
        # error and no way for a backtest to notice it read half a history.
        # Found 2026-07-29: 13 such keys already in the store, four of them
        # 1-minute series of ~200,000 rows each.
        #
        # There is deliberately NO escape hatch. An --allow-unresolved flag
        # existed for one commit and was removed: while the system is being
        # built and paper-traded there is nothing to stay compatible with, and
        # an override that is easier than adding the symbol to a universe is
        # the override everyone reaches for.
        if conid is None:
            failed += 1
            if not _json_mode:
                console.print(
                    f'[yellow]  {escape(str(symbol))}: refused - could not resolve to a '
                    f'conId.[/yellow] Add it first: '
                    f'`mmr universe add downloads {escape(str(symbol))}`')
            continue

        # Freshness guard: use tick_data.missing() to skip date ranges already
        # stored, so repeat runs are cheap (no API calls when fully covered).
        # Only possible when we have a SecurityDefinition for the exchange
        # calendar lookup — otherwise fall back to full-range download.
        # --force bypasses the guard (needed when re-fetching existing days to
        # add coverage, e.g. toggling TwelveData extended-hours bars on).
        from dateutil.tz import gettz
        venue_tz = str(getattr(sec_def, 'timeZoneId', '') or '') or 'US/Eastern'
        if gettz(venue_tz) is None:
            venue_tz = 'US/Eastern'
        end_date = now_utc.astimezone(gettz(venue_tz))
        start_date = end_date - dt.timedelta(days=args.days)

        missing_ranges = None
        if not getattr(args, 'force', False) and sec_def is not None:
            calendar = _try_get_exchange_calendar_for(sec_def)
            if calendar is not None:
                try:
                    missing_ranges = tickdata.missing(
                        conid,
                        calendar,
                        date_range=DateRange(start=start_date, end=end_date),
                    )
                except Exception as ex:
                    if not _json_mode:
                        console.print(f'[dim]  missing() failed for {escape(str(symbol))}: {escape(str(ex))} — full-range fetch[/dim]')
                    missing_ranges = None
            elif not _json_mode:
                # Say so: without a calendar every run re-downloads the whole
                # window, and that used to be invisible.
                console.print(
                    f'[yellow]  {escape(str(symbol))}: no exchange calendar for '
                    f'{escape(repr(getattr(sec_def, "primaryExchange", "") or getattr(sec_def, "exchange", "")))} '
                    f'— fetching the full window[/yellow]')

        if missing_ranges is not None and len(missing_ranges) == 0:
            skipped_up_to_date += 1
            if not _json_mode:
                console.print(f'[dim]{escape(str(symbol))}: already up to date[/dim]')
            continue

        fetch_ranges = missing_ranges if missing_ranges else [DateRange(start=start_date, end=end_date)]

        symbol_rows = 0
        symbol_failed = False
        symbol_empty_windows = 0
        for dr in fetch_ranges:
            # missing() answers in inclusive session DATES; a vendor reads a
            # bare end date as that day's midnight and never returns the last
            # session. Widen to start-of-day .. end-of-day in the venue's tz.
            fetch_start, fetch_end = session_fetch_window(dr, venue_tz, now=now_utc)
            try:
                if not _json_mode:
                    console.print(
                        f'[dim]Downloading {escape(str(symbol))} ({escape(str(bar_size))}) '
                        f'{dr.start.strftime("%Y-%m-%d")} → {dr.end.strftime("%Y-%m-%d")}...[/dim]'
                    )
                if source == 'ib' and sec_def is None:
                    # IBHistoryWorker takes a contract, not a ticker string —
                    # ticker-based lookup would resolve via Polygon and return
                    # the wrong exchange's instrument (e.g. asking for "BHP"
                    # got NYSE ADR @ ~$80 instead of ASX @ ~$59).
                    raise ValueError(
                        f'cannot fetch {symbol} via IB — no SecurityDefinition '
                        f'resolved (check that the symbol is in your local '
                        f'universe or trader_service is reachable for resolution)'
                    )

                incomplete = []

                def _fetch(window_start, window_end, symbol=symbol, sec_def=sec_def, venue_tz=venue_tz,
                           incomplete=incomplete):
                    if source == 'ib':
                        from trader.objects import WhatToShow
                        return _ib_loop.run_until_complete(worker.get_contract_history(
                            security=sec_def,
                            what_to_show=WhatToShow.TRADES,
                            bar_size=bar_size,
                            start_date=window_start,
                            end_date=window_end,
                        ))
                    try:
                        return worker.get_history(
                            ticker=symbol,
                            bar_size=bar_size,
                            start_date=window_start,
                            end_date=window_end,
                            timezone=venue_tz,
                        )
                    except adjustment_seams.IncompleteHistoryError as ex:
                        if getattr(args, 'force', False):
                            raise
                        incomplete.append(ex)
                        return ex.frame

                # The source adjusts its whole history for a split on the day
                # it is asked; bars stored before that are on the old basis.
                # Checked against the stored bars beside this window, so the
                # two are never written next to each other.
                read_stored, stored_span = adjustment_seams.store_readers(tickdata, conid)
                checked = adjustment_seams.fetch_consistent(
                    fetch=_fetch, read_stored=read_stored, stored_span=stored_span,
                    start=fetch_start, end=fetch_end, now=now_utc,
                    intraday=adjustment_seams.is_intraday(bar_size),
                    label=f'{symbol} ({bar_size})',
                    repair_command=(f'mmr history {source} --symbol {symbol} '
                                    f'--bar_size "{bar_size}" --prev_days {{days}} --force'))
                df = checked.frame
                if checked.note:
                    logging.warning('data download: %s', checked.note)
                    if not _json_mode:
                        console.print(f'[yellow]  {escape(str(checked.note))}[/yellow]')
                if checked.rebuilt:
                    rebuilt.append(symbol)
                if not df.empty:
                    storage_key = conid if conid else symbol
                    # The calendar lets the write chokepoint prove a session
                    # has closed; keyed by conId it could not find one itself
                    # and would refuse today's bar even after the close.
                    write_calendar = (_try_get_exchange_calendar_for(sec_def)
                                      if sec_def is not None else None)
                    symbol_rows += tickdata.write_resolve_overlap(
                        storage_key, df, exchange_calendar=write_calendar)
                if incomplete:
                    raise incomplete[0]
            except adjustment_seams.AdjustmentSeam as seam:
                # The stored history is on another basis and could not be put
                # right. Nothing was written, so the same sessions are still
                # missing and the next run meets the same refusal until the
                # series is repaired.
                symbol_failed = True
                seams.append(str(seam))
                logging.error('data download: %s', seam)
                if not _json_mode:
                    console.print(f'[red]  {escape(str(seam))}[/red]')
                break
            except Exception as e:
                # "No data for this window" is an EMPTY RESULT, not a failure,
                # even when the vendor delivers it as an HTTP 400. The
                # incremental range always includes the current edge, and
                # today's daily bar does not exist until after the close, so on
                # a routine run most symbols hit this. Counting it as a failure
                # made the job report ~46/58 symbols failed on every healthy
                # run — which is why nobody could use its exit status, and why
                # a genuinely empty refresh went unnoticed for days.
                if _is_empty_window_response(e):
                    symbol_empty_windows += 1
                    if not _json_mode:
                        console.print(
                            f'[dim]  No data for {escape(str(symbol))} '
                            f'{dr.start.strftime("%Y-%m-%d")}-{dr.end.strftime("%Y-%m-%d")}'
                            f' (source has nothing for this window)[/dim]')
                else:
                    symbol_failed = True
                    if not _json_mode:
                        console.print(f'[red]  Error downloading {escape(str(symbol))} {dr.start.strftime("%Y-%m-%d")}-{dr.end.strftime("%Y-%m-%d")}: {escape(str(e))}[/red]')

        if symbol_rows > 0:
            total_rows_written += symbol_rows
            if not _json_mode:
                console.print(f'[dim]  Wrote {symbol_rows:,} rows for {escape(str(symbol))}[/dim]')
        # A symbol any part of which could not be read has failed, whatever was
        # written for the rest: the job was green with 27 of 30 requests refused.
        if symbol_failed:
            failed += 1
        elif symbol_rows > 0:
            completed += 1
        else:
            # No rows and no error. Sometimes legitimate (a window containing
            # no session), sometimes the vendor simply has not published yet —
            # and the two are indistinguishable from here. It is NOT counted as
            # a failure, but it IS counted, because treating it as nothing at
            # all is how a refresh reports success having achieved nothing.
            # That is exactly what happened on 2026-07-27: every symbol came
            # back empty for the daily bar, the job exited 0, and the series
            # silently fell a session behind.
            no_data += 1
            if not _json_mode:
                console.print(f'[yellow]  No data returned for {escape(str(symbol))}[/yellow]')

    if rpc_mmr is not None:
        try: rpc_mmr.close()
        except Exception: pass

    # Tear down IB connection if we opened one
    if source == 'ib':
        try:
            worker.shutdown()
        except Exception:
            pass
        try:
            _ib_loop.close()
        except Exception:
            pass

    if _json_mode:
        print(_json_dumps({
            'success': failed == 0,
            'message': (f'{completed} downloaded, {skipped_up_to_date} already current, '
                        f'{failed} failed, {total_rows_written} rows written'),
            'completed': completed,
            'skipped_up_to_date': skipped_up_to_date,
            'failed': failed,
            'no_data': no_data,
            'rows_written': total_rows_written,
            'rebuilt': rebuilt,
            'seams': seams,
        }))
    else:
        print_status(
            f'Download complete: {completed} downloaded, '
            f'{skipped_up_to_date} already current, {failed} failed, '
            f'{total_rows_written:,} rows written'
            + (f'; {len(rebuilt)} re-downloaded whole on a new split basis ({", ".join(rebuilt)})'
               if rebuilt else '')
            + (f'; {len(seams)} left unwritten on another basis' if seams else '')
        )

    # Return a summary so batch callers (data refresh) can tell whether the job
    # actually succeeded instead of assuming success.
    return {
        'completed': completed,
        'skipped_up_to_date': skipped_up_to_date,
        'failed': failed,
        'no_data': no_data,
        'rows_written': total_rows_written,
        'rebuilt': rebuilt,
        'seams': seams,
    }


def _handle_data_backup(args: argparse.Namespace):
    """Clean, consistent snapshot of the DuckDB files to the host-mounted backups
    dir. `data/` is a Docker named volume (not host-visible), but `backups/` is a
    host bind-mount, so snapshots written here survive volume loss / rebuilds.

    Refuses a data directory the stores themselves refuse: the host-side shadow
    of that volume (``duckdb_store._assert_not_shadowed``). The copy does not go
    through a store, so nothing else stops it there, and its snapshot of the
    HOST database would become ``backups/latest`` - what an empty volume is
    seeded from - and prune the volume's own recovery points. The container
    proxy keeps a one-shot command away from here only while the container is
    running and docker answers; the REPL never asks it.

    Under the stores' override (``MMR_ALLOW_HOST_DB=1`` beside the marker) the
    host-side database is snapshotted into the sibling ``backups_host/``, never
    into ``backups/``; the output names the directory."""
    import os as _os
    from pathlib import Path as _Path
    from trader.container import MMR_CONFIG_DIR, Container
    from trader.data.db_backup import files_not_copied, latest_not_moved, run_backup
    from trader.data.duckdb_store import SHADOWED_DB_MARKER, ShadowedDatabaseError, _assert_not_shadowed

    cfg = Container.instance().config()
    duckdb_path = _os.path.expanduser(cfg.get('duckdb_path', '') or '')
    if not duckdb_path:
        # Through the helper `data compact` uses on its twin of this branch: a
        # night on which nothing was backed up is a failed job. In text mode -
        # how the nightly job runs - it was a bare print and exit status 0.
        print_status('duckdb_path not configured — nothing to back up', success=False)
        return
    data_dir = _Path(duckdb_path).parent
    backup_dir = data_dir.parent / 'backups'
    keep = getattr(args, 'keep', 7)
    name = getattr(args, 'name', None)

    try:
        # ONE definition of "shadowed": the marker beside the path, and the
        # store's own override (under which this command is unchanged).
        _assert_not_shadowed(duckdb_path)
    except ShadowedDatabaseError:
        print_status(
            f'{data_dir} carries the shadow marker {data_dir / SHADOWED_DB_MARKER}: the live databases are in '
            f'the container volume that covers this path, not in this directory. Nothing was backed up and '
            f'{backup_dir} was not touched. On a Docker install take the snapshot with `./docker.sh -B` (add a '
            f'name for a named one). Remove the marker only if this machine no longer runs the container at all.',
            success=False)
        if _interactive:
            return      # a SystemExit from a handler would end the operator's REPL session
        raise SystemExit(1)

    # The check passed. With the marker still beside the path it passed only
    # because of the stores' override: what is copied is the HOST-side database,
    # and its snapshots get a directory of their own (own `latest`, own
    # retention). `backups/` - where the container's snapshots go, and whose
    # `latest` seeds an empty volume - is then not read, written or pruned.
    # Decided by the MARKER, never by the variable: a non-Docker host that has
    # the variable set has no other database, and its backups stay where they are.
    host_database = (data_dir / SHADOWED_DB_MARKER).exists()
    volume_backup_dir = backup_dir
    if host_database:
        backup_dir = data_dir.parent / 'backups_host'

    summary = run_backup(data_dir, backup_dir, keep=keep, name=name, config_dir=MMR_CONFIG_DIR)
    # A complete automatic snapshot that `latest` was not moved to is not the
    # recovery point: the link names what it named, nothing was pruned, and an
    # empty volume would be seeded from the older snapshot. Said, and exit
    # status 1 - recorded, never raised: this is not allowed to end the REPL.
    stale_latest = latest_not_moved(summary, backup_dir, name)
    # A targets or configuration file that is not in it: the same exit status,
    # and the snapshot is the recovery point for the databases all the same.
    missing_files = files_not_copied(summary)
    if host_database:
        summary = {**summary, 'backup_dir': str(backup_dir), 'host_database': True}

    if _json_mode:
        print(_json_dumps({'data': summary, 'title': 'DB Backup'}))
        if not summary.get('complete', False):
            raise SystemExit(1)
        if stale_latest or missing_files:
            _set_exit_code(1)       # the document is the same; `latest_updated` / `files` in it say why
        return
    if host_database:
        console.print(
            f'[yellow]host-side database (MMR_ALLOW_HOST_DB=1 beside the shadow marker): its snapshots go to '
            f'{backup_dir}. {volume_backup_dir}/latest - what an empty container volume is seeded from - was '
            f'not touched.[/yellow]')
    if not summary.get('complete', False):
        print_status('DB backup INCOMPLETE — not promoted to latest:', success=False)
        for d in summary['databases']:
            if not d['ok']:
                console.print(f"  [red]{escape(str(d['db']))}: {escape(str(d.get('error')))}[/red]")
        if summary.get('pruned_incomplete'):
            console.print(f'[dim]removed {len(summary["pruned_incomplete"])} older incomplete snapshot(s), '
                          f'keeping newest {escape(str(keep))}[/dim]')
        raise SystemExit(1)
    console.print(f'[bold]DB backup → {escape(str(summary["dir"]))}[/bold]\n')
    for d in summary['databases']:
        if d['ok']:
            console.print(f'  [green]✓[/green] {escape(str(d["db"])):>22}  {d["bytes"]/1e6:.0f} MB')
        else:
            console.print(f'  [red]✗ {escape(str(d["db"])):>22}  {escape(str(d.get("error")))}[/red]')
    copied = [item for item in summary.get('files') or [] if item['ok']]
    if copied:
        targets = sum(item['path'].startswith('targets/') for item in copied)
        console.print(f'  [green]✓[/green] {targets} targets file(s), {len(copied) - targets} configuration file(s) '
                      f'without their keys')
    named = summary.get('named_snapshots') or {}
    if named.get('count'):
        console.print(f'  {int(named["count"])} named snapshot(s) hold {named["bytes"]/1e9:.1f} GB in {escape(str(backup_dir))}; '
                      f'no backup removes them: delete the ones no longer needed')
    if missing_files:
        print_status(f'DB backup: {missing_files}', success=False)
    if stale_latest:
        print_status(f'DB backup is NOT the recovery point: {stale_latest}', success=False)
        return
    if summary['pruned']:
        console.print(f'\n[dim]pruned {len(summary["pruned"])} old snapshot(s), keeping newest {escape(str(keep))}[/dim]')
    if summary.get('pruned_incomplete'):
        console.print(f'[dim]removed {len(summary["pruned_incomplete"])} incomplete snapshot(s) older than '
                      f'this one[/dim]')
    console.print(f'[dim]latest → {backup_dir}/latest[/dim]')


#: A file is worth rebuilding when most of what it stores is dead, or when it
#: still carries an index the store no longer wants. Below this, say nothing.
_COMPACT_WORTHWHILE_DEAD_FRACTION = 0.5


def _compaction_plan() -> tuple:
    """``(order_by, drop_indexes)`` for a rebuild: what the store itself says
    about its tables, so the command carries no table knowledge of its own."""
    from trader.data.duckdb_store import DuckDBDataStore
    return ({DuckDBDataStore.TABLE_NAME: list(DuckDBDataStore.COMPACT_ORDER)},
            list(DuckDBDataStore.LEGACY_INDEXES))


def _usage_row(usage: dict, legacy_indexes) -> dict:
    """One report row per database file, with the reason (if any) to rebuild it."""
    import os as _os
    carried = sorted(item['index'] for item in usage['indexes'] if item['index'] in set(legacy_indexes))
    worst = usage['tables'][0] if usage['tables'] else None
    reasons = []
    if usage['dead_fraction'] >= _COMPACT_WORTHWHILE_DEAD_FRACTION:
        reasons.append(f"{usage['dead_fraction']:.0%} of stored rows are dead")
    if carried:
        reasons.append(f"carries unused index {', '.join(carried)}")
    return {
        'db': _os.path.basename(usage['path']),
        'file_mb': round(usage['file_bytes'] / 1e6, 1),
        'used_mb': round(usage['used_blocks'] * usage['block_size'] / 1e6, 1),
        'free_mb': round(usage['free_blocks'] * usage['block_size'] / 1e6, 1),
        'live_rows': usage['live_rows'],
        'stored_rows': usage['stored_rows'],
        'dead_pct': round(usage['dead_fraction'] * 100, 1),
        'largest_waste': (f"{worst['table']} ({worst['dead_rows']:,} dead)"
                          if worst and worst['dead_rows'] else ''),
        'legacy_indexes': carried,
        'worth_compacting': bool(reasons),
        'reason': '; '.join(reasons),
    }


def _handle_data_compact(args: argparse.Namespace):
    """Report dead space in the DuckDB files; with --apply, rebuild them.

    The live history database was 28.6 GiB for 5 GB of content on 2026-11-14
    (see trader/data/db_compact.py). The rebuild holds each file's lock for
    about as long as the nightly backup does, verifies every table before the
    swap, and keeps the replaced file unless told to discard it.

    Refuses a data directory the stores themselves refuse: the host-side shadow
    of the container volume (``duckdb_store._assert_not_shadowed``). Neither the
    report nor the rebuild goes through a store, so nothing else stops them
    there: the report described the host's stand-in files as if they were the
    store, and ``--apply`` rebuilt whichever of them it judged worth it. The
    container proxy keeps a one-shot command away from here only while the
    container is running and docker answers; the REPL never asks it. Under the
    stores' override (``MMR_ALLOW_HOST_DB=1``) the command runs on the host
    files, as it did.
    """
    import os as _os
    from pathlib import Path as _Path
    from trader.container import Container
    from trader.data.db_compact import compact_database, database_usage
    from trader.data.duckdb_store import ShadowedDatabaseError, _assert_not_shadowed

    cfg = Container.instance().config()
    duckdb_path = _os.path.expanduser(cfg.get('duckdb_path', '') or '')
    if not duckdb_path:
        print_status('duckdb_path not configured — nothing to compact', success=False)
        return
    try:
        # ONE definition of "shadowed" and one text for it: the store's own,
        # asked before the directory is listed or any file in it is opened.
        _assert_not_shadowed(duckdb_path)
    except ShadowedDatabaseError as ex:
        print_status(str(ex), success=False)        # records exit status 1; returns, so a REPL session goes on
        return
    data_dir = _Path(duckdb_path).parent
    wanted = set(getattr(args, 'db', None) or [])
    files = sorted(path for path in data_dir.iterdir() if path.is_file() and path.suffix == '.duckdb')
    unknown = sorted(wanted - {path.name for path in files})
    if unknown:
        print_status(f'no such database in {data_dir}: {", ".join(unknown)} '
                     f'(have: {", ".join(path.name for path in files) or "none"})', success=False)
        return
    if wanted:
        files = [path for path in files if path.name in wanted]

    order_by, legacy_indexes = _compaction_plan()
    apply = bool(getattr(args, 'apply', False))
    report, failures = [], []
    for path in files:
        try:
            row = _usage_row(database_usage(path), legacy_indexes)
        except Exception as ex:
            failures.append(f'{path.name}: {type(ex).__name__}: {ex}')
            continue
        if apply and row['worth_compacting']:
            try:
                done = compact_database(path, order_by=order_by, drop_indexes=legacy_indexes,
                                        keep_old=not getattr(args, 'discard_old', False))
            except Exception as ex:
                failures.append(f'{path.name}: {type(ex).__name__}: {ex}')
                row['compacted'] = False
            else:
                row.update(compacted=True, file_mb_after=round(done['bytes_after'] / 1e6, 1),
                           lock_seconds=done['lock_seconds'], old_file=done['old_file'],
                           dropped_indexes=done['dropped_indexes'],
                           rows_verified=sum(item['rows'] for item in done['tables']))
        elif apply:
            row['compacted'] = False
        report.append(row)

    kept = [row['old_file'] for row in report if row.get('old_file')]
    if _json_mode:
        print(_json_dumps({
            'success': not failures, 'data': report, 'title': 'DB Compaction' if apply else 'DB Usage',
            'applied': apply, 'errors': failures, 'kept_old_files': kept}))
        if failures:
            _set_exit_code(1)
        return

    import pandas as _pd
    columns = ['db', 'file_mb', 'used_mb', 'live_rows', 'stored_rows', 'dead_pct', 'largest_waste']
    if apply:
        columns += ['compacted', 'file_mb_after', 'lock_seconds']
    frame = _pd.DataFrame([{column: row.get(column, '') for column in columns} for row in report])
    print_df(frame, title='DB Compaction' if apply else 'DB Usage')
    for row in report:
        if row['worth_compacting'] and not apply:
            console.print(f"[yellow]{escape(str(row['db']))}: {escape(str(row['reason']))}[/yellow]")
    if not apply and any(row['worth_compacting'] for row in report):
        console.print('[dim]`mmr data compact --apply` rebuilds these files (verified before the swap; the '
                      'old file is kept). Writers wait while a file is rebuilt, so run it while no market '
                      'is in session.[/dim]')
    for path in kept:
        console.print(f'[dim]kept the replaced file: {escape(str(path))} — delete it once you are satisfied[/dim]')
    for failure in failures:
        print_status(failure, success=False)
    if failures:
        _set_exit_code(1)


def _handle_data_dedup_daily(args: argparse.Namespace):
    """Collapse duplicate daily bars for the same trading session (e.g. a symbol
    downloaded twice under different keying conventions). Keeps the most complete
    bar per session — non-NaN close first, then the one closest to the exchange
    session midnight (the canonical key) — and deletes the rest. Source-agnostic.
    Use --dry-run first."""
    import collections
    import math
    import pandas as _pd
    import pytz as _pytz
    from trader.container import Container
    from trader.data.duckdb_store import DuckDBConnection
    from trader.data.universe import UniverseAccessor

    cfg = Container.instance().config()
    duckdb_path = cfg.get('duckdb_path', '')
    history_path = cfg.get('history_duckdb_path', '') or duckdb_path
    accessor = UniverseAccessor(duckdb_path, cfg.get('universe_library', 'Universes'))
    db = DuckDBConnection.get_instance(history_path)
    dry = getattr(args, 'dry_run', False)

    _defs = []
    try:
        for u in accessor.get_all():
            _defs.extend(u.security_definitions or [])
    except Exception:
        pass

    def _tz_for(key: str) -> str:
        want = int(key) if str(key).isdigit() else None
        for d in _defs:
            if (want is not None and getattr(d, 'conId', None) == want) or \
               (want is None and getattr(d, 'symbol', None) == key):
                tzid = getattr(d, 'timeZoneId', '') or ''
                if tzid:
                    try:
                        _pytz.timezone(tzid)
                        return tzid
                    except Exception:
                        break
        return 'US/Eastern'

    symbols = [r[0] for r in (db.execute(
        "SELECT DISTINCT symbol FROM tick_data WHERE bar_size = '1 day'",
        fetch='all') or [])]

    total_removed = 0
    details = []
    for sym in symbols:
        rows = db.execute(
            "SELECT date, close FROM tick_data WHERE symbol = ? AND bar_size = '1 day'",
            [sym], fetch='all') or []
        if len(rows) < 2:
            continue
        tz = _tz_for(sym)
        groups = collections.defaultdict(list)   # session date -> [(ts, is_nan, mid_dist)]
        for ts, close in rows:
            t = _pd.Timestamp(ts)
            t = t.tz_localize('UTC') if t.tz is None else t.tz_convert('UTC')
            local = t.tz_convert(tz)
            session = local.date()
            is_nan = close is None or (isinstance(close, float) and math.isnan(close))
            mid_dist = abs((local - local.normalize()).total_seconds())
            groups[session].append((t.to_pydatetime(), is_nan, mid_dist))

        to_delete = []
        for _session, items in groups.items():
            if len(items) < 2:
                continue
            # keeper = non-NaN first (is_nan False sorts before True), then closest
            # to exchange midnight; delete the rest.
            ordered = sorted(items, key=lambda x: (x[1], x[2]))
            to_delete.extend(ts for ts, _, _ in ordered[1:])
        if not to_delete:
            continue
        if not dry:
            def _work(conn, _sym=sym, _dl=to_delete):
                for ts in _dl:
                    conn.execute(
                        "DELETE FROM tick_data WHERE symbol = ? AND bar_size = '1 day' "
                        "AND date = ?", [_sym, ts])
            db.execute_atomic(_work)
        total_removed += len(to_delete)
        details.append({'symbol': sym, 'removed': len(to_delete), 'tz': tz})

    if _json_mode:
        print(_json_dumps({'data': {'dry_run': dry, 'total_removed': total_removed,
                                   'symbols': details}, 'title': 'Dedup Daily'}))
        return
    verb = 'would remove' if dry else 'removed'
    if not details:
        print_status('No duplicate daily bars found — nothing to dedup.')
        return
    console.print(f'[bold]Daily dedup{" (dry-run)" if dry else ""}[/bold]\n')
    for d in details:
        console.print(f'  {escape(str(d["symbol"])):>10}  {verb} {escape(str(d["removed"])):>4} duplicate bar(s)  [dim]tz={escape(str(d["tz"]))}[/dim]')
    console.print(f'\n[bold]{verb} {total_removed} duplicate bar(s) across {len(details)} symbol(s).[/bold]'
                  + ('' if not dry else '\n[dim]Re-run without --dry-run to apply.[/dim]'))


def _handle_data_migrate_timezone(args: argparse.Namespace):
    """One-time: re-key IB daily bars stored at UTC-midnight to exchange-tz
    midnight, so they align with Massive/TwelveData daily bars (which key at
    exchange midnight). Only rows whose exchange-midnight differs from
    UTC-midnight are changed — so GMT/UTC-tz symbols are left untouched. Use
    --dry-run first and review the per-symbol timezone before writing."""
    import datetime as _dt
    import pandas as _pd
    import pytz as _pytz
    from trader.container import Container
    from trader.data.duckdb_store import DuckDBConnection
    from trader.data.universe import UniverseAccessor

    cfg = Container.instance().config()
    duckdb_path = cfg.get('duckdb_path', '')
    history_path = cfg.get('history_duckdb_path', '') or duckdb_path
    accessor = UniverseAccessor(duckdb_path, cfg.get('universe_library', 'Universes'))
    db = DuckDBConnection.get_instance(history_path)
    dry = getattr(args, 'dry_run', False)

    # Resolve a symbol/conId key to its exchange timezone via the universe
    # definitions; default to US/Eastern (the common cross-source case).
    _defs = []
    try:
        for u in accessor.get_all():
            _defs.extend(u.security_definitions or [])
    except Exception:
        pass

    def _tz_for(key: str) -> str:
        want_conid = int(key) if str(key).isdigit() else None
        for d in _defs:
            if (want_conid is not None and getattr(d, 'conId', None) == want_conid) or \
               (want_conid is None and getattr(d, 'symbol', None) == key):
                tzid = getattr(d, 'timeZoneId', '') or ''
                if tzid:
                    try:
                        _pytz.timezone(tzid)
                        return tzid
                    except Exception:
                        break
        return 'US/Eastern'

    symbols = [r[0] for r in (db.execute(
        "SELECT DISTINCT symbol FROM tick_data WHERE bar_size = '1 day'",
        fetch='all') or [])]

    total_rekeyed = 0
    details = []
    # The `date` column is TIMESTAMP WITH TIME ZONE — read the UTC time-of-day
    # via `AT TIME ZONE 'UTC'` to find the stale UTC-midnight daily bars.
    _WHERE_UTC_MIDNIGHT = (
        "symbol = ? AND bar_size = '1 day' "
        "AND CAST((date AT TIME ZONE 'UTC') AS TIME) = TIME '00:00:00'")
    for sym in symbols:
        rows = db.execute(
            f"SELECT date FROM tick_data WHERE {_WHERE_UTC_MIDNIGHT}",
            [sym], fetch='all') or []
        if not rows:
            continue
        tz = _tz_for(sym)
        # Plan the re-keys (skip ones where exchange-midnight == UTC-midnight,
        # e.g. a genuine GMT/UTC exchange). Timestamps stay tz-aware UTC so they
        # round-trip cleanly through the TIMESTAMPTZ column.
        plan = []  # (old_ts, new_ts) both tz-aware
        for (old_ts,) in rows:
            ts = _pd.Timestamp(old_ts)
            ts = ts.tz_localize('UTC') if ts.tz is None else ts.tz_convert('UTC')
            d = ts.date()
            new_ts = _pd.Timestamp(d).tz_localize(tz).tz_convert('UTC').to_pydatetime()
            old_dt = ts.to_pydatetime()
            if new_ts != old_dt:
                plan.append((old_dt, new_ts))
        if not plan:
            continue

        if not dry:
            def _work(conn, _sym=sym, _plan=plan):
                for old_dt, new_ts in _plan:
                    exists = conn.execute(
                        "SELECT 1 FROM tick_data WHERE symbol = ? AND bar_size = '1 day' "
                        "AND date = ?", [_sym, new_ts]).fetchone()
                    if exists:
                        # A correctly-keyed bar (e.g. from Massive) already owns
                        # this day — drop the stale UTC-midnight duplicate.
                        conn.execute(
                            "DELETE FROM tick_data WHERE symbol = ? AND bar_size = '1 day' "
                            "AND date = ?", [_sym, old_dt])
                    else:
                        conn.execute(
                            "UPDATE tick_data SET date = ? WHERE symbol = ? "
                            "AND bar_size = '1 day' AND date = ?", [new_ts, _sym, old_dt])
            db.execute_atomic(_work)

        total_rekeyed += len(plan)
        details.append({'symbol': sym, 'tz': tz, 'rekeyed': len(plan)})

    if _json_mode:
        print(_json_dumps({'data': {'dry_run': dry, 'total_rekeyed': total_rekeyed,
                                   'symbols': details}, 'title': 'Migrate Timezone'}))
        return
    verb = 'would re-key' if dry else 're-keyed'
    if not details:
        print_status('No UTC-midnight daily bars to migrate — nothing to do.')
        return
    console.print(f'[bold]Timezone migration{" (dry-run)" if dry else ""}[/bold]\n')
    for d in details:
        console.print(f'  {escape(str(d["symbol"])):>10}  {verb} {escape(str(d["rekeyed"])):>4} daily bar(s)  [dim]tz={escape(str(d["tz"]))}[/dim]')
    console.print(f'\n[bold]{verb} {total_rekeyed} bar(s) across {len(details)} symbol(s).[/bold]'
                  + ('' if not dry else '\n[dim]Re-run without --dry-run to apply.[/dim]'))


def _handle_data_migrate_symbols(args: argparse.Namespace):
    """Rewrite tick_data rows whose 'symbol' column is a raw ticker string
    into conId-keyed rows, resolving via trader_service (and registering in
    the ``downloads`` universe). Idempotent; skips symbols that can't be
    resolved and leaves their rows untouched."""
    from trader.container import Container
    from trader.data.duckdb_store import DuckDBConnection
    from trader.data.data_access import SecurityDefinition
    from trader.data.universe import UniverseAccessor, Universe

    container = Container.instance()
    cfg = container.config()
    duckdb_path = cfg.get('duckdb_path', '')
    history_path = cfg.get('history_duckdb_path', '') or duckdb_path
    accessor = UniverseAccessor(duckdb_path, cfg.get('universe_library', 'Universes'))

    db = DuckDBConnection.get_instance(history_path)
    # Find all distinct non-numeric storage keys
    rows = db.execute(
        "SELECT DISTINCT symbol FROM tick_data WHERE NOT regexp_matches(symbol, '^[0-9]+$')",
        fetch='all',
    ) or []
    string_symbols = [r[0] for r in rows]

    if not string_symbols:
        print_status('Nothing to migrate — all rows already conId-keyed.')
        return

    if not _json_mode:
        console.print(f'Found [bold]{len(string_symbols)}[/bold] symbol(s) with string keys: {escape(str(", ".join(string_symbols)))}')

    # Spin up a short-lived RPC client
    from trader.sdk import MMR as _MMR
    mmr = _MMR(
        rpc_address=cfg.get('zmq_rpc_server_address'),
        rpc_port=cfg.get('zmq_rpc_server_port'),
        timeout=5,
    )
    try:
        mmr.connect()
    except Exception as ex:
        print_status(f'trader_service not reachable — cannot resolve: {ex}', success=False)
        return

    migrated = 0
    skipped = 0
    try:
        for symbol in string_symbols:
            try:
                resolved = mmr.resolve(symbol)  # List[SecurityDefinition]
                if not resolved:
                    if not _json_mode:
                        console.print(f'[yellow]  {escape(str(symbol))}: could not resolve via IB — skipping[/yellow]')
                    skipped += 1
                    continue
                sec_def = resolved[0]
                conid = str(sec_def.conId)

                # Register in universe. A `downloads` that cannot be read is
                # this symbol's failure (reported below), never a reason to
                # write a new universe over it.
                u = accessor.get('downloads')
                if u is None:
                    u = Universe(name='downloads', security_definitions=[sec_def])
                else:
                    if not any(sd.conId == sec_def.conId for sd in u.security_definitions):
                        u.security_definitions.append(sec_def)
                accessor.update(u)

                # Atomically re-key the tick_data rows.
                #
                # The DELETE is the whole correctness of this: a bare UPDATE
                # renames the ticker key onto a conId that may ALREADY hold
                # bars for the same dates, and DuckDB has no unique constraint
                # here to stop it, so the instrument silently ends up with two
                # rows per date. Hit for real on 2026-07-29 - four instruments
                # gained exactly +250 rows each because a 250-bar ticker-keyed
                # series was renamed on top of a 10-year conId-keyed one, and
                # the data audit caught it as 1,255 duplicate daily timestamps.
                #
                # Conid-keyed rows win, because they are the ones every reader
                # can already see; the ticker-keyed copy is the orphan being
                # folded in. Dates present ONLY under the ticker still migrate.
                def _rekey(conn, _sym=symbol, _cid=conid):
                    conn.execute(
                        "DELETE FROM tick_data WHERE symbol = ? AND EXISTS ("
                        "  SELECT 1 FROM tick_data t2 WHERE t2.symbol = ?"
                        "    AND t2.date = tick_data.date"
                        "    AND t2.bar_size = tick_data.bar_size)",
                        [_sym, _cid],
                    )
                    conn.execute(
                        "UPDATE tick_data SET symbol = ? WHERE symbol = ?",
                        [_cid, _sym],
                    )
                db.execute_atomic(_rekey)

                if not _json_mode:
                    console.print(f'[green]  ✓ {escape(str(symbol))} → conId {escape(str(conid))}[/green]')
                migrated += 1
            except Exception as ex:
                if not _json_mode:
                    console.print(f'[red]  {escape(str(symbol))}: migration failed: {escape(str(ex))}[/red]')
                skipped += 1
    finally:
        try: mmr.close()
        except Exception: pass

    if _json_mode:
        print(_json_dumps({
            'success': skipped == 0,
            'migrated': migrated,
            'skipped': skipped,
            'total': len(string_symbols),
        }))
    else:
        print_status(f'Migration complete: {migrated} migrated, {skipped} skipped/failed')


# ---- data refresh / data status -----------------------------------------

# US-exchange codes that route to TwelveData by default. Anything else falls
# through to IB. Kept module-level so a future symbol-level override can
# reference the same list.
_US_EXCHANGES_FOR_TD = frozenset({
    'NASDAQ', 'NYSE', 'ARCA', 'AMEX', 'BATS', 'IEX', 'SMART',
})


def _load_data_refresh_yaml() -> Dict[str, Any]:
    """Load ~/.config/mmr/data_refresh.yaml; raise a clear error if absent
    or malformed. Returns the parsed dict."""
    import os
    import yaml
    from trader.container import config_file_default
    path = Path(os.environ.get('DATA_REFRESH_CONFIG',
                               config_file_default('data_refresh.yaml'))).expanduser()
    if not path.exists():
        raise FileNotFoundError(
            f'data_refresh.yaml not found at {path}. '
            f'Copy config_defaults/data_refresh.yaml to ~/.config/mmr/ or '
            f'set DATA_REFRESH_CONFIG to its absolute path.'
        )
    with path.open() as f:
        data = yaml.safe_load(f) or {}
    if 'jobs' not in data or not isinstance(data['jobs'], dict):
        raise ValueError(f'{path}: missing top-level `jobs:` dict')
    return data


def _auto_source_for_universe(universe_symbols) -> str:
    """Pick 'twelvedata' or 'ib' based on the dominant exchange in
    ``universe_symbols``. Bias to TD when any meaningful fraction of the
    universe is US-listed, since TD downloads cost ~nothing and IB
    historical pacing is the bottleneck."""
    if not universe_symbols:
        return 'ib'
    us_count = sum(1 for sd in universe_symbols
                   if (sd.exchange or '').upper() in _US_EXCHANGES_FOR_TD
                   or (sd.primaryExchange or '').upper() in _US_EXCHANGES_FOR_TD)
    return 'twelvedata' if us_count >= len(universe_symbols) / 2 else 'ib'


def _is_empty_window_response(exc: BaseException) -> bool:
    """True when a source is saying "I have nothing for that window" rather
    than "something went wrong".

    TwelveData reports this as an HTTP 400 with an explicit message, which is
    indistinguishable from a real error unless the message is read. The
    incremental refresh always asks for the current edge, and today's daily bar
    does not exist until after the close, so a healthy run hits this for most
    symbols. Treating it as a failure made the job's own success flag useless.

    Matched on the message, deliberately narrowly. Anything else — auth,
    rate limits, timeouts, malformed responses — stays a failure, because those
    genuinely mean the data did not arrive when it should have.
    """
    text = str(exc).lower()
    return ('no data is available on the specified dates' in text
            or 'no data available' in text)


def _refresh_achieved_nothing(summary: Dict[str, Any]) -> bool:
    """True when a refresh job ran cleanly and accomplished nothing.

    Nothing written, nothing already current, and at least one symbol whose
    source returned empty. Every individual call succeeded, so no exception
    fires and no symbol is marked failed — which is precisely how a stale
    series stays invisible.

    2026-07-27: `data_refresh_us` fired 30 minutes after the close, the vendor
    had not published that day's DAILY bar, every symbol came back empty, and
    the job exited 0. pycron logged `ret: [0]` and the daily series sat a
    session behind for days.

    A partially-empty result is NOT this. One symbol with no session in the
    window is ordinary, and flagging it would make the check cry wolf and get
    it ignored. Neither is "everything was already current", which is a
    successful no-op.
    """
    return (int(summary.get('completed', 0) or 0) == 0
            and int(summary.get('skipped_up_to_date', 0) or 0) == 0
            and int(summary.get('no_data', 0) or 0) > 0)


def _handle_data_refresh(args: argparse.Namespace):
    """Run declarative refresh jobs from data_refresh.yaml. Each job is a
    thin wrapper around ``data download`` — same underlying machinery, just
    parameterised by a named YAML entry instead of per-call flags. Per-job
    failures don't abort the batch."""
    global _json_mode  # we toggle this around inner _handle_data_download calls
    import argparse as _ap
    try:
        cfg = _load_data_refresh_yaml()
    except (FileNotFoundError, ValueError) as ex:
        print_status(str(ex), success=False)
        return

    all_jobs = cfg['jobs']
    requested = list(getattr(args, 'jobs', []) or [])
    if getattr(args, 'refresh_all', False):
        requested = sorted(all_jobs.keys())
    if not requested:
        print_status('No jobs requested. Pass job names or --all. '
                     f'Available: {sorted(all_jobs.keys())}', success=False)
        return

    unknown = [j for j in requested if j not in all_jobs]
    if unknown:
        print_status(f'Unknown jobs: {unknown}. Available: {sorted(all_jobs.keys())}',
                     success=False)
        return

    from trader.container import Container
    from trader.data.universe import UniverseAccessor
    container = Container.instance()
    container_cfg = container.config()
    accessor = UniverseAccessor(
        container_cfg.get('duckdb_path', ''),
        container_cfg.get('universe_library', 'Universes'),
    )

    results = []
    for job_name in requested:
        spec = all_jobs[job_name]
        universe_name = spec.get('universe')
        bar_size = spec.get('bar_size', '1 day')
        days = int(spec.get('days', 365))
        force = bool(spec.get('force', False))
        source = spec.get('source')

        if not universe_name:
            results.append({'job': job_name, 'success': False,
                            'error': 'missing `universe` in YAML'})
            continue

        uni = accessor.get(universe_name)
        if (uni is None or not uni.security_definitions) and spec.get('optional') is True:
            # A job of the template, on an install where nobody has made its
            # universe yet: every night was a failed job until then.
            results.append({'job': job_name, 'success': True, 'skipped': True,
                            'reason': f'universe {universe_name!r} is not set up (the job is optional). To use it: '
                                      f'`mmr universe add {universe_name} SYMBOL ... --exchange X --currency C`'})
            continue
        if uni is None or not uni.security_definitions:
            results.append({'job': job_name, 'success': False,
                            'error': f'universe {universe_name!r} is empty or missing: fill it with '
                                     f'`mmr universe add {universe_name} SYMBOL ... --exchange X --currency C`, '
                                     f'or take the job out of data_refresh.yaml'})
            continue

        if not source:
            source = _auto_source_for_universe(uni.security_definitions)

        symbols = [sd.symbol for sd in uni.security_definitions]
        if not _json_mode:
            console.print(
                f'[bold]→ {escape(str(job_name))}[/]: {len(symbols)} symbols, '
                f'{escape(str(bar_size))} × {days}d, source={escape(str(source))}'
            )

        # Reuse _handle_data_download: build a synthetic argparse.Namespace
        # so we don't duplicate the download logic. The downstream worker
        # is incremental by default (skips already-current ranges).
        dl_args = _ap.Namespace(
            symbols=symbols,
            bar_size=bar_size,
            days=days,
            source=source,
            force=force,
            # The universe's EXACT instruments. Passing only their symbols made
            # the download re-resolve each name across every universe and take
            # the first match — so a job could fill a different listing than
            # the one its universe names.
            security_definitions=list(uni.security_definitions),
        )
        try:
            # _handle_data_download() prints JSON to stdout when _json_mode is
            # set — for a multi-job batch that's noisy. Run it in non-JSON
            # mode locally and synthesise a single JSON summary at the end.
            saved_json_mode = _json_mode
            _json_mode = False
            try:
                summary = _handle_data_download(dl_args) or {}
                # A job is only successful if nothing failed. Previously every
                # job was marked success=True even when every symbol failed,
                # so a stale universe looked fresh — a fail-loudly violation
                # that could lead to trading on stale data.
                dl_failed = int(summary.get('failed', 0))
                dl_empty = int(summary.get('no_data', 0))
                # POSTCONDITION, not just "did it run". A job that wrote
                # nothing, found nothing already current, and got an empty
                # response for every symbol has achieved nothing — but every
                # individual call succeeded, so without this it exits 0 and the
                # series quietly falls behind. That is the 2026-07-27 failure:
                # the run fired 30 min after the close, the vendor had not
                # published the daily bar, and nothing reported a problem.
                achieved_nothing = _refresh_achieved_nothing(summary)
                job_ok = dl_failed == 0 and not achieved_nothing
                if achieved_nothing and not _json_mode:
                    console.print(
                        f'[red]  {escape(str(job_name))}: every symbol returned empty and '
                        f'nothing was already current — the source has not '
                        f'published this window yet, or the window is wrong. '
                        f'Nothing was refreshed.[/red]')
                results.append({'job': job_name, 'success': job_ok,
                                'universe': universe_name, 'source': source,
                                'symbols': len(symbols), 'bar_size': bar_size,
                                'days': days, 'downloaded': summary.get('completed', 0),
                                'failed_symbols': dl_failed,
                                **({'rebuilt': summary['rebuilt']} if summary.get('rebuilt') else {}),
                                **({'seams': summary['seams']} if summary.get('seams') else {}),
                                **({} if job_ok else {'error': (
                                    f'{dl_failed} symbol(s) failed to download'
                                    if dl_failed else
                                    f'nothing refreshed: {dl_empty} symbol(s) '
                                    f'returned empty, 0 written, 0 already current')})})
            finally:
                _json_mode = saved_json_mode
        except Exception as ex:
            results.append({'job': job_name, 'success': False,
                            'error': f'{type(ex).__name__}: {ex}'})

    skipped = sum(1 for r in results if r.get('skipped'))
    ok = sum(1 for r in results if r['success']) - skipped
    fail = len(results) - ok - skipped
    if _json_mode:
        print(_json_dumps({
            'success': fail == 0,
            'ok': ok, 'failed': fail, 'skipped': skipped,
            'results': results,
        }))
    else:
        for r in results:
            if r.get('skipped'):
                console.print(f'  [yellow]–[/] {escape(str(r["job"]))}: skipped, {escape(str(r["reason"]))}')
                continue
            mark = '[green]✓[/]' if r['success'] else '[red]✗[/]'
            detail = (f"{r.get('symbols','?')} syms via {r.get('source','?')}"
                      if r['success'] else r.get('error', '?'))
            console.print(f'  {mark} {escape(str(r["job"]))}: {escape(str(detail))}')
        console.print(f'[bold]{ok}/{len(results)} jobs ok[/]'
                      + (f', {fail} failed' if fail else '') + (f', {skipped} skipped' if skipped else ''))

    # One-shot mode (cron, or a shell): non-zero exit on failure, matching
    # `verify`. Without this the batch printed its failures and still exited 0,
    # so pycron logged `ret: [0]` for a run that refreshed nothing — the whole
    # reason a silently-stale series went unnoticed for days. In the REPL
    # sys.exit would kill the session, so it is skipped there.
    if fail and len(sys.argv) > 1:
        sys.exit(1)


DATA_QUALITY_BASELINE = pathlib.Path(__file__).resolve().parent.parent / 'scripts' / 'data_quality_baseline.json'


def _handle_quarantine_bad_bars(args: argparse.Namespace):
    """Move already-stored impossible bars into the quarantine table.

    A MOVE, never a delete. The rows are evidence that a source shipped them,
    and that record is worth more than the disk it costs. Afterwards
    `tick_data` holds an invariant — every bar in it passed validation — and
    the audit can assert that rather than merely counting violations.
    """
    from trader.container import Container
    from trader.data.duckdb_store import DuckDBConnection, DuckDBDataStore

    cfg = Container.instance().config()
    history = os.path.expanduser(cfg.get('history_duckdb_path', '')
                                 or cfg.get('duckdb_path', ''))
    # Constructing the store creates the quarantine table if this database has
    # never had one. A raw connection would not, and the move would fail on the
    # first database to be migrated — which is every existing one.
    DuckDBDataStore(history)
    db = DuckDBConnection(history)
    # The SQL mirrors bar_quality's ERROR rules. It is expressed here rather
    # than looping through the pure predicate because this walks ~25M rows;
    # the pure rules remain the spec and `mmr data audit` re-checks the result
    # through them, so a mismatch would show up immediately as a non-zero
    # error count where zero is now expected.
    where = ("high IS NOT NULL AND low IS NOT NULL AND open IS NOT NULL "
             "AND close IS NOT NULL AND ("
             "  high < greatest(open, close) OR low > least(open, close) "
             "  OR high < low OR open <= 0 OR high <= 0 OR low <= 0 OR close <= 0"
             ")")
    n = db.execute(f'SELECT count(*) FROM tick_data WHERE {where}',
                   fetch='one')[0]
    if not n:
        print_status('no impossible bars in tick_data — nothing to move')
        return
    if getattr(args, 'dry_run', False):
        rows = db.execute(
            f'SELECT bar_size, count(*) FROM tick_data WHERE {where} '
            f'GROUP BY bar_size ORDER BY 2 DESC', fetch='all') or []
        print_status(f'{n:,} impossible bar(s) would move to quarantine '
                     f'(dry run): ' + ', '.join(f'{b}={c:,}' for b, c in rows))
        return

    def _move(conn):
        conn.execute(f"""
            INSERT INTO tick_data_quarantine
            SELECT symbol, date, open, high, low, close, volume, average,
                   bar_count, bar_size, what_to_show,
                   now(), 'structurally impossible bar (backfilled audit)'
            FROM tick_data WHERE {where}
        """)
        conn.execute(f'DELETE FROM tick_data WHERE {where}')
        return conn.execute('SELECT count(*) FROM tick_data_quarantine').fetchone()[0]

    total = db.execute_atomic(_move)
    print_status(f'moved {n:,} impossible bar(s) out of tick_data; '
                 f'quarantine now holds {total:,}')


def _classify_jumps_against_splits(jumps, bars, dates, splits):
    """Re-key each `large_jump` a known corporate split accounts for.

    `unexplained_jumps` reports every large daily move and declines to judge —
    correct for a pure rule that takes prices alone, and it left 799 warnings
    permanently accepted in the baseline. With `corporate_splits` fetched the
    judgement is possible: a move matching the ratio of a split executing
    close to it in time becomes `split_explained_jump` —
    still a warning (the stored series is unadjusted through that date, which a
    backtest reading it should know), but its own baseline line, so a NEW
    unadjusted split entering the store fails the audit as itself instead of
    hiding among earnings gaps.

    The date window is ``prev_date < execution <= jump_date + 7 days``, because
    the defect comes in two shapes. Vendor-unadjusted data puts the jump ON the
    execution-date bar: ``prev < exec <= cur``. But a store built by
    INCREMENTAL refresh puts the seam at the last download before the split —
    the vendor adjusts all history retroactively at execution, old rows are
    never re-fetched, so the discontinuity lands at the download boundary,
    which PRECEDES execution by up to the refresh cadence. The one live
    instance (CRWD 4:1, 2026-07-02) has its seam 4 days early; 7 covers a
    weekly gap. Measured over all 799 stored jumps, widening to 14 days admits
    nothing further — the magnitude test is what carries the match.

    ``dates`` are per-bar dates aligned with ``bars``; ``splits`` are
    ``(execution_date, split_to, split_from)`` rows. A split with a nonsense
    ratio is ignored rather than raised on — "not explained" keeps the finding
    visible, where excusing it on bad reference data would hide a real event.
    """
    import datetime as _dt
    import math as _math

    from trader.data.bar_quality import explained_by_split

    slack = _dt.timedelta(days=7)
    out = []
    for f in jumps:
        if f.rule != 'large_jump' or f.index is None:
            out.append(f)
            continue
        i = f.index
        prev, cur = bars[i - 1].close, bars[i].close
        if not (_math.isfinite(prev) and _math.isfinite(cur) and prev > 0):
            out.append(f)
            continue
        move = (cur - prev) / prev
        match = next(
            (s for s in splits
             if dates[i - 1] < s[0] <= dates[i] + slack
             and _math.isfinite(s[1]) and s[1] > 0
             and _math.isfinite(s[2]) and s[2] > 0
             and explained_by_split(move, split_to=s[1], split_from=s[2])),
            None)
        if match is None:
            out.append(f)
        else:
            exec_date, to, frm = match
            out.append(f._replace(
                rule='split_explained_jump',
                detail=f.detail + f' matches {to:g}:{frm:g} split '
                                  f'on {exec_date}'))
    return out


def _handle_data_audit(args: argparse.Namespace):
    """Quality-check the stored OHLCV series against a recorded baseline.

    A one-off audit is close to worthless: the data changes nightly. So this is
    a GATE, shaped like the mutation gate — known violations are recorded as a
    floor, a NEW violation fails with a non-zero exit, and re-recording the
    floor is a deliberate act. Cron it after each refresh and it stays true.

    The rules themselves are pure and live in trader/data/bar_quality.py, which
    means they get the same treatment as the trading kernel: deal contracts,
    Hypothesis properties and mutation testing.
    """
    import datetime as _dt
    import json as _json
    import math as _math
    import yaml as _yaml
    from collections import Counter

    from trader.container import Container, default_config_path
    from trader.data.bar_quality import (
        Bar, check_series, spacing_findings, unexplained_jumps)
    from trader.data.duckdb_store import DuckDBConnection

    cfg = Container.instance().config()
    history = os.path.expanduser(cfg.get('history_duckdb_path', '') or cfg.get('duckdb_path', ''))
    if not history:
        print_status('history_duckdb_path not configured', success=False)
        return
    db = DuckDBConnection(history)

    expected = {'1 day': 86400.0, '1 min': 60.0, '5 mins': 300.0,
                '15 mins': 900.0, '1 hour': 3600.0}
    sizes = ([args.bar_size] if getattr(args, 'bar_size', None)
             else [r[0] for r in db.execute(
                 'SELECT DISTINCT bar_size FROM tick_data ORDER BY bar_size',
                 fetch='all') or []])

    tally: Counter = Counter()
    worst: dict = {}
    scanned = 0
    # Under --json everything this run has to say goes into ONE document;
    # side remarks are collected here instead of printed as their own.
    notes: list = []

    def _note(message: str) -> None:
        notes.append(message)
        _set_exit_code(1)
        if not _json_mode:
            console.print(f'[red]{escape(str(message))}[/red]')
    # Not findings, but worth showing: no-data markers on days the venue was
    # CLOSED. They are the documented representation of "nothing traded"
    # (docs/BEHAVIOUR.md, "No-data markers are whole days") and one is written for
    # every weekend and holiday of every IB-sourced series — so counted as
    # `empty_bar` they grew every week by construction and the gate could
    # never be green against a recorded baseline (it had been failing nightly
    # for weeks, 534 vs 278, with nothing wrong). An empty bar on a SESSION
    # day is still a finding: that is data that should exist and does not.
    info: Counter = Counter()
    # The most recent findings per key, so "the number moved" comes with WHICH
    # series and dates — reviewing a regression used to mean re-deriving them.
    recent: dict = {}

    from trader.data.session_guard import calendar_for
    from trader.data.universe import UniverseAccessor
    definitions: dict = {}
    # Advisories: said in the output and in the JSON document, never a finding
    # and never the exit status (unlike `_note`).
    advisories: list = []
    # (universe, symbol, conId as stored) of every catalogue row left out
    # because `int()` cannot read its conId. `universe import` stores every
    # field as text, so a file with no conId column leaves rows whose conId is
    # ''. The conversion used to stand unguarded inside the one `try` below,
    # so ONE such row ended the read: "universes unreadable" (a failing note),
    # no calendar for any instrument after it, and every weekend and holiday
    # marker of those series counted as a finding - the nightly gate red for a
    # reason that has nothing to do with the data. A series is found by its
    # conId, so a row without a readable one answers for no series: leaving it
    # out takes nothing from what the audit can judge.
    unreadable_rows: list = []
    try:
        accessor = UniverseAccessor(cfg.get('duckdb_path', ''), cfg.get('universe_library', 'Universes'))
        for universe in accessor.get_all():
            for sd in universe.security_definitions:
                stored = sd.conId
                try:
                    con_id = int(stored)
                except (TypeError, ValueError, OverflowError):
                    unreadable_rows.append((universe.name, getattr(sd, 'symbol', ''), stored))
                    continue
                definitions.setdefault(str(con_id), sd)
    except Exception as ex:
        _note(f'universes unreadable ({ex}); closed-day markers cannot be told '
              f'from missing sessions on this run')
    if unreadable_rows:
        named = ', '.join(f'{name}: {symbol!r} (conId {stored!r})'
                          for name, symbol, stored in unreadable_rows[:10])
        more = f', and {len(unreadable_rows) - 10} more' if len(unreadable_rows) > 10 else ''
        advisories.append(
            f'catalogue: {len(unreadable_rows)} row(s) have a conId that is not a number and are '
            f'left out - {named}{more}. They answer for no stored series; every other instrument '
            f'keeps its venue calendar (not a finding)')
        if not _json_mode:
            console.print(f'[yellow]{escape(advisories[-1])}[/yellow]')
    calendars: dict = {}

    def _calendar(symbol: str):
        if symbol not in calendars:
            definition = definitions.get(symbol)
            calendars[symbol] = calendar_for(definition) if definition is not None else None
        return calendars[symbol]

    def _venue_day(symbol: str, stamp):
        """The date at the venue; in UTC for a series whose venue is not known."""
        calendar = _calendar(symbol)
        zone = calendar.tz if calendar is not None else _dt.timezone.utc
        return (stamp.astimezone(zone) if stamp.tzinfo else stamp).date()

    def _closed_day(symbol: str, stamp) -> bool:
        """True only when this series' venue is KNOWN to have been closed."""
        calendar = _calendar(symbol)
        if calendar is None:
            return False
        try:
            day = stamp.astimezone(calendar.tz).date() if stamp.tzinfo else stamp.date()
            return not calendar.is_session(day.isoformat())
        except Exception:
            return False

    def _venue_time(symbol: str, stamp) -> str:
        """The bar's time as the VENUE writes it — a daily bar is keyed at
        venue midnight, which is the previous evening on a host further west."""
        import datetime as _dt
        calendar = calendars.get(symbol)
        try:
            zone = calendar.tz if calendar is not None else _dt.timezone.utc
            return (stamp.astimezone(zone) if stamp.tzinfo else stamp).isoformat()
        except Exception:
            return str(stamp)

    def _label(symbol: str) -> str:
        definition = definitions.get(symbol)
        return f'{definition.symbol} ({symbol})' if definition is not None else symbol

    # Split classification is best-effort reference data, not a precondition:
    # without the table every jump stays `large_jump` (the status quo), but say
    # so — a silently-unclassified audit looks identical to a clean one.
    try:
        db.execute('SELECT 1 FROM corporate_splits LIMIT 1', fetch='one')
        have_splits = True
    except Exception:
        have_splits = False

    # A series keyed by its TICKER rather than its conId. Not a bar defect, so
    # no per-bar rule can find it - but it is a store defect with the same
    # shape of consequence: the rows are invisible to every conId-keyed read
    # (sector maps, strategy subscriptions, `resolve`), and if the symbol later
    # does resolve, the same instrument ends up split across two keys with
    # nothing raising. Repair with `mmr data migrate-symbols`.
    unkeyed = db.execute(
        'SELECT symbol, bar_size, count(*) FROM tick_data '
        'WHERE try_cast(symbol AS BIGINT) IS NULL GROUP BY 1, 2 ORDER BY 1',
        fetch='all') or []
    for sym, bs, n in unkeyed:
        key = f'{bs}|ticker_keyed_series'
        tally[key] += 1
        if tally[key] > worst.get(key, (0, ''))[0]:
            worst[key] = (tally[key], f'{sym} ({n:,} rows)')

    for bar_size in sizes:
        symbols = [r[0] for r in db.execute(
            'SELECT DISTINCT symbol FROM tick_data WHERE bar_size = ? ORDER BY symbol',
            [bar_size], fetch='all') or []]
        # ORDER BY above is load-bearing: an unordered sample makes two runs
        # scan different symbols and disagree, which is indistinguishable from
        # the data having changed.
        cap = int(getattr(args, 'limit_symbols', 0) or 0)
        if cap:
            symbols = symbols[:cap]
        for sym in symbols:
            rows = db.execute(
                'SELECT date, open, high, low, close, volume FROM tick_data '
                'WHERE symbol = ? AND bar_size = ? ORDER BY date',
                [sym, bar_size], fetch='all') or []
            if not rows:
                continue
            scanned += 1
            bars = [Bar(ts=d.timestamp(), open=o, high=h, low=l, close=c,
                        volume=(v if v is not None else 0.0))
                    for d, o, h, l, c, v in rows]
            findings = list(check_series(bars))
            # Spacing only for INTRADAY series. A daily bar is anchored to a
            # local midnight, so a DST transition makes a legitimate one-day
            # step 23h or 25h — not a multiple of 86400 and not a defect. On
            # the first run that produced 338 findings across 117 series, none
            # of them real. A check that is wrong by construction for a whole
            # bar size teaches people to ignore the whole report.
            step = expected.get(bar_size)
            if step and step < 86400.0:
                findings += spacing_findings(bars, step)
            # Daily bars are compared one by one. An INTRADAY history changes
            # basis where two fetches met, and a fetch brings whole sessions,
            # so there it is the last close of a session against the first of
            # the next one, across the no-data markers of the days between. A
            # move inside a session is a bad print or a halt, and there were a
            # thousand of those in the store of 2026-12-21.
            daily = bar_size == '1 day'
            intraday = bar_size not in _DAILY_OR_SLOWER
            judged = [i for i, b in enumerate(bars)
                      if daily or (intraday and b.close is not None and _math.isfinite(b.close))]
            compared = [bars[i] for i in judged]
            jumps = unexplained_jumps(compared, threshold=0.30)
            if jumps:
                dates = [rows[i][0].date() if daily else _venue_day(sym, rows[i][0]) for i in judged]
                if intraday:
                    jumps = [f for f in jumps if dates[f.index - 1] != dates[f.index]]
                if have_splits:
                    srows = db.execute(
                        'SELECT execution_date, split_to, split_from '
                        'FROM corporate_splits WHERE conid = ? OR ticker = ?',
                        [sym, sym], fetch='all') or []
                    jumps = _classify_jumps_against_splits(jumps, compared, dates, srows)
                jumps = [f._replace(index=judged[f.index]) for f in jumps]
            findings += jumps
            for f in findings:
                stamp = rows[f.index][0] if f.index is not None and 0 <= f.index < len(rows) else None
                if f.rule == 'empty_bar' and stamp is not None and _closed_day(sym, stamp):
                    info[f'{bar_size}|closed_day_marker'] += 1
                    continue
                key = f'{bar_size}|{f.rule}'
                tally[key] += 1
                if stamp is not None:
                    bucket = recent.setdefault(key, [])
                    _closed_day(sym, stamp)      # resolves this series' calendar once
                    bucket.append((stamp, _label(sym), f.detail, _venue_time(sym, stamp)))
                    if len(bucket) > 400:
                        bucket.sort(key=lambda item: item[0], reverse=True)
                        del bucket[40:]
                if tally[key] > worst.get(key, (0, ''))[0]:
                    pass
                worst.setdefault(key, (0, sym))
                if f.severity == 'error':
                    worst[key] = (tally[key], sym)

    current = dict(sorted(tally.items()))
    baseline = {}
    if DATA_QUALITY_BASELINE.exists():
        try:
            baseline = _json.loads(DATA_QUALITY_BASELINE.read_text()).get('counts', {})
        except Exception as ex:
            print_status(f'unreadable baseline {DATA_QUALITY_BASELINE}: {ex}', success=False)
            return

    if not have_splits:
        # A failing note only when there IS a jump nobody could classify. With
        # none there is nothing unclassified, and a new install failed its
        # nightly audit for a table it had no use for yet.
        words = ('corporate_splits table not found — large jumps reported '
                 'unclassified (run scripts/fetch_splits.py)')
        if any(k.endswith('|large_jump') and v for k, v in current.items()):
            _note(words)
        else:
            advisories.append('corporate_splits table not found (scripts/fetch_splits.py): no large jump is '
                              'stored, so nothing needed it (not a finding)')
            if not _json_mode:
                console.print(f'[dim]{escape(advisories[-1])}[/dim]')
    if getattr(args, 'update_baseline', False):
        DATA_QUALITY_BASELINE.write_text(_json.dumps({
            'note': ('Accepted data-quality violation counts, per '
                     "'<bar_size>|<rule>'. A count ABOVE these fails "
                     '`mmr data audit`. Re-record with --update-baseline after '
                     'reviewing why the number moved.'),
            'counts': current,
        }, indent=2) + '\n')
        print_status(f'data-quality baseline recorded: {len(current)} rule(s) '
                     f'over {scanned} series -> {DATA_QUALITY_BASELINE}')
        return

    regressions = {k: (v, baseline.get(k, 0)) for k, v in current.items()
                   if v > baseline.get(k, 0)}
    examples = {}
    for key, bucket in recent.items():
        bucket.sort(key=lambda item: item[0], reverse=True)
        examples[key] = [{'date': when, 'series': label, 'detail': detail}
                         for _stamp, label, detail, when in bucket[:12]]

    # Advisory, never a failure: how much of the store's file is dead space.
    # The history database reached 28.6 GiB for 5 GB of content without any
    # check noticing (2026-11-14); this run is nightly, so it says so here.
    store = _store_usage_advisory(history)

    if _json_mode:
        # ONE document. The per-regression status lines used to follow as
        # separate JSON objects, which no parser accepts.
        print(_json_dumps({'success': not regressions,
                           'data': {'counts': current, 'baseline': baseline,
                                    'regressions': regressions,
                                    'info': dict(sorted(info.items())),
                                    'recent': {k: v for k, v in examples.items()
                                               if k in regressions},
                                    'notes': notes,
                                    'advisories': advisories,
                                    'store': store,
                                    'series_scanned': scanned},
                           'title': 'Data Quality Audit'}))
        if regressions and len(sys.argv) > 1:
            sys.exit(1)
        return
    else:
        table = Table(title=f'Data Quality Audit ({scanned} series)')
        table.add_column('bar_size'); table.add_column('rule')
        table.add_column('count', justify='right')
        table.add_column('accepted', justify='right')
        for k, v in current.items():
            bs, rule = k.split('|', 1)
            base = baseline.get(k, 0)
            style = 'red' if v > base else ('yellow' if v else 'green')
            table.add_row(_cell(bs), _cell(rule), f'[{style}]{escape(str(v))}[/{style}]', _cell(str(base)))
        console.print(table)
        if not current:
            console.print('[green]no findings[/green]')
        for k, v in sorted(info.items()):
            console.print(f'[dim]{escape(str(k))}: {escape(str(v))} (no-data markers on days the venue was closed — '
                          f'expected, not counted)[/dim]')
        if store.get('worth_compacting'):
            console.print(f"[yellow]store: {escape(str(store['db']))} is {store['file_mb']:,.0f} MB and "
                          f"{escape(str(store['reason']))} — `mmr data compact` (not a finding)[/yellow]")

    if regressions:
        for k, (now, was) in sorted(regressions.items()):
            print_status(f'data quality REGRESSED [{k}]: {now} > accepted {was}',
                         success=False)
            for item in examples.get(k, [])[:max(now - was, 3)]:
                console.print(f"[dim]    {escape(str(item['date']))}  {escape(str(item['series']))}: {escape(str(item['detail']))}[/dim]")
        if len(sys.argv) > 1:
            sys.exit(1)


def _store_usage_advisory(history_path: str) -> dict:
    """The history database's dead-space report for the audit, or the reason
    it could not be read. Never raises and never fails the audit: bloat costs
    speed and disk, not correctness."""
    try:
        from trader.data.db_compact import database_usage
        _order, legacy_indexes = _compaction_plan()
        return _usage_row(database_usage(history_path), legacy_indexes)
    except Exception as ex:
        return {'error': f'{type(ex).__name__}: {ex}', 'worth_compacting': False}


def _handle_data_status(now=None):
    """Show freshness of every (universe, bar_size) combination referenced
    in data_refresh.yaml. Surfaces what's stale before deciding whether to
    fire a manual refresh."""
    import datetime as dt
    from trader.container import Container
    from trader.data.universe import UniverseAccessor
    from trader.data.duckdb_store import DuckDBDataStore

    try:
        cfg = _load_data_refresh_yaml()
    except (FileNotFoundError, ValueError) as ex:
        print_status(str(ex), success=False)
        return

    container_cfg = Container.instance().config()
    history_path = (container_cfg.get('history_duckdb_path', '')
                    or container_cfg.get('duckdb_path', ''))
    accessor = UniverseAccessor(
        container_cfg.get('duckdb_path', ''),
        container_cfg.get('universe_library', 'Universes'),
    )
    store = DuckDBDataStore(history_path)
    now = now or dt.datetime.now(dt.timezone.utc)
    calendars: Dict[tuple, Any] = {}
    venues: Dict[str, str] = {}

    rows = []
    for job_name, spec in cfg['jobs'].items():
        universe_name = spec.get('universe')
        bar_size = spec.get('bar_size', '1 day')
        uni = accessor.get(universe_name) if universe_name else None
        sec_defs = uni.security_definitions if uni else []
        last_bars = store.last_bars([str(sd.conId) for sd in sec_defs], bar_size)
        row = _job_freshness(sec_defs, last_bars, bar_size, now,
                             calendar_for=lambda sd: _cached_calendar_for(sd, calendars))
        rows.append({'job': job_name, 'universe': universe_name or '—', **row})
        venues[job_name] = str(getattr(sec_defs[0], 'timeZoneId', '') or '') if sec_defs else ''

    if _json_mode:
        print(_json_dumps({'data': rows, 'title': 'Data Refresh Status'}))
        return

    table = Table(title='Data Refresh Status', show_lines=False)
    table.add_column('job', style='bold cyan')
    table.add_column('universe')
    table.add_column('bar_size')
    table.add_column('coverage', justify='right')
    table.add_column('newest bar', justify='right')
    table.add_column('stalest bar', justify='right')
    table.add_column('behind (sess)', justify='right')
    table.add_column('stale', justify='right')
    for r in rows:
        cov = f"{r['covered']}/{r['total']}"
        newest = _session_date(r['last_bar_newest'], venues[r['job']])
        oldest = _session_date(r['last_bar_oldest'], venues[r['job']])
        behind = '—' if r['stale_days_max'] is None else str(r['stale_days_max'])
        stale = f"{r['stale_count']} (>{r['stale_threshold_sessions']})"
        style = ('red' if r['stale_count'] > 0 or r['covered'] == 0
                 else 'yellow' if r['uncovered'] > 0
                 else 'green')
        table.add_row(_cell(r['job']), _cell(r['universe'] or '—'), _cell(r['bar_size']), _cell(cov),
                      _cell(newest), f'[{style}]{escape(str(oldest))}[/{style}]',
                      f'[{style}]{escape(str(behind))}[/{style}]', f'[{style}]{escape(str(stale))}[/{style}]')
    console.print(table)


def _session_date(iso: Optional[str], timezone: str) -> str:
    """The day of a bar at its venue. In UTC the evening bars of New York
    carry tomorrow's date and a Sydney daily bar yesterday's."""
    import pandas as pd
    if not iso:
        return '—'
    stamp = pd.Timestamp(iso)
    if stamp.tzinfo is not None:
        stamp = stamp.tz_convert(timezone or 'America/New_York')
    return str(stamp.date())


def _staleness_threshold_sessions(bar_size: str) -> int:
    """Sessions a series may trail `now` before `data status` calls it stale.

    One session for anything up to a daily bar: a session's bars are final only
    after its close and the refresh crons run after it, so trailing by exactly
    the in-progress (or just-closed, not yet refreshed) session is the steady
    state, and trailing by two means a refresh was missed. A weekly bar may
    trail by a week of sessions and a monthly one by a month.
    """
    if bar_size == '1 week':
        return 5
    if bar_size == '1 month':
        return 23
    return 1


def _cached_calendar_for(sec_def, cache: Dict[tuple, Any]):
    key = (getattr(sec_def, 'primaryExchange', ''), getattr(sec_def, 'exchange', ''))
    if key not in cache:
        cache[key] = _try_get_exchange_calendar_for(sec_def)
    return cache[key]


def _job_freshness(sec_defs, last_bars: Dict[str, Any], bar_size: str, now,
                   calendar_for=lambda sd: None) -> Dict[str, Any]:
    """Freshness of one refresh job, computed PER MEMBER.

    The previous status reported max(last bar) across the universe, so one
    fresh member made the whole job read current: live on 2026-11-05 it showed
    a 1-min job as "514/514, last bar today, stale 0d" while 469 of those
    members had ended on 2026-10-22. The job is as stale as its stalest member,
    so that is what this leads with; the newest is kept beside it because the
    gap between the two is itself the signal.

    ``last_bars`` maps conId string -> latest REAL bar (placeholders excluded).
    Sessions behind are counted on each member's exchange calendar when one
    resolves (holidays are not missed sessions) and by weekdays otherwise.
    Dates are rendered in UTC ISO 8601, as before, so the date shown agrees
    with the staleness count beside it.
    """
    import datetime as dt
    from trader.data.bar_staleness import sessions_behind

    threshold = _staleness_threshold_sessions(bar_size)
    members = []
    uncovered = []
    for sd in sec_defs:
        last = last_bars.get(str(sd.conId))
        if last is None:
            uncovered.append({'conId': sd.conId, 'symbol': sd.symbol})
            continue
        behind = sessions_behind(last, now, calendar=calendar_for(sd))
        members.append({
            'conId': sd.conId,
            'symbol': sd.symbol,
            'last_bar': last,
            'sessions_behind': behind,
        })

    def _iso(ts):
        if ts is None:
            return None
        return (ts.astimezone(dt.timezone.utc) if ts.tzinfo else ts).isoformat()

    newest = max(members, key=lambda m: m['last_bar']) if members else None
    oldest = min(members, key=lambda m: m['last_bar']) if members else None
    # An unknown count (None) is not "fresh": it is counted stale.
    stale = sorted(
        (m for m in members
         if m['sessions_behind'] is None or m['sessions_behind'] > threshold),
        key=lambda m: m['last_bar'])
    return {
        'bar_size': bar_size,
        'total': len(sec_defs),
        'covered': len(members),
        'uncovered': len(uncovered),
        'last_bar_newest': _iso(newest['last_bar']) if newest else None,
        'last_bar_oldest': _iso(oldest['last_bar']) if oldest else None,
        'stalest_symbol': oldest['symbol'] if oldest else None,
        'stale_days_newest': newest['sessions_behind'] if newest else None,
        # The largest per-member count, which on a mixed-venue universe need
        # not belong to the member with the oldest timestamp.
        'stale_days_max': max(counts) if (counts := [
            m['sessions_behind'] for m in members if m['sessions_behind'] is not None]) else None,
        'stale_threshold_sessions': threshold,
        'stale_count': len(stale),
        'stale_members': [{**m, 'last_bar': _iso(m['last_bar'])} for m in stale],
        'uncovered_members': uncovered,
    }


def _handle_depth(mmr: MMR, args: argparse.Namespace):
    """Fetch and display market depth (Level 2 order book)."""
    from trader.tools.depth_chart import render_depth_chart, render_depth_table
    from datetime import datetime
    import subprocess

    try:
        data = mmr.depth(
            args.symbol,
            num_rows=args.rows,
            exchange=args.exchange,
            currency=args.currency,
            is_smart_depth=args.smart,
        )
    except ValueError as e:
        if _json_mode:
            print(_json_dumps({'success': False, 'message': str(e)}))
        else:
            console.print(f'[red]Error: {escape(str(e))}[/red]')
            if args.exchange:
                console.print(
                    f'[yellow]Hint: verify the exchange code is correct '
                    f'(e.g. ASX, not Ax). Common codes: ASX, TSE, SEHK, NYSE, NASDAQ.[/yellow]'
                )
            else:
                console.print(
                    '[yellow]Hint: for international stocks, use --exchange and --currency '
                    '(e.g. depth STO --exchange ASX --currency AUD)[/yellow]'
                )
        return
    except Exception as e:
        if _json_mode:
            print(_json_dumps({'success': False, 'message': str(e)}))
        else:
            console.print(f'[red]Error: {escape(str(e))}[/red]')
        return

    # Rich table to terminal
    if not _json_mode:
        table = render_depth_table(data)
        console.print(table)

    # Render chart PNG
    chart_path = None
    if not args.no_chart:
        depth_dir = Path.home() / '.local' / 'share' / 'mmr' / 'depth'
        ts = datetime.now().strftime('%Y%m%d_%H%M%S')
        png_path = depth_dir / f'{args.symbol.upper()}_{ts}.png'
        chart_path = render_depth_chart(data, str(png_path))

        if not _json_mode:
            console.print(f'[dim]Chart saved: {escape(str(chart_path))}[/dim]')

        # Open in macOS Preview
        if not args.no_open:
            try:
                subprocess.run(['open', chart_path], check=False)
            except FileNotFoundError:
                pass  # not on macOS

    if _json_mode:
        output = {'data': data, 'chart_path': chart_path}
        print(_json_dumps(output))


def _tick_record(tick, symbol: str) -> dict:
    """One tick as a JSON object: the symbol, the quote and when it was
    received. A figure that is not a finite number (IB's NaN for "no value")
    is null. Nothing here raises."""
    import math

    def number(name):
        try:
            value = float(getattr(tick, name))
        except (TypeError, ValueError, AttributeError, OverflowError):
            return None
        return value if math.isfinite(value) else None

    contract = getattr(tick, 'contract', None)
    received = getattr(tick, 'time', None)
    return {
        'symbol': getattr(contract, 'symbol', None) or symbol,
        'conId': getattr(contract, 'conId', None) or None,
        'bid': number('bid'), 'ask': number('ask'), 'last': number('last'), 'volume': number('volume'),
        'time': received.isoformat() if hasattr(received, 'isoformat') else None,
    }


def _handle_listen(mmr: MMR, args: argparse.Namespace):
    """Stream ticks until Ctrl+C.

    Under --json: one JSON object per tick, one per line, on standard output
    (it printed its text lines to standard error and nothing to standard
    output)."""
    console.print(f'[dim]Listening to {escape(str(args.symbol))} (Ctrl+C to stop)...[/dim]')

    def on_tick(tick):
        if _json_mode:
            print(_json_dumps(_tick_record(tick, args.symbol)), flush=True)
            return
        if hasattr(tick, 'last') and hasattr(tick, 'bid') and hasattr(tick, 'ask'):
            symbol_name = tick.contract.symbol if hasattr(tick, 'contract') and tick.contract else args.symbol

            def shown(name):            # a field no tick has filled yet is "-", not "nan"
                value = getattr(tick, name, '')
                return '-' if value is None or value != value else str(value)

            console.print(f'  {escape(str(symbol_name))}  bid={escape(shown("bid"))}  ask={escape(shown("ask"))}'
                          f'  last={escape(shown("last"))}  vol={escape(shown("volume"))}')
        else:
            console.print(f'  {escape(str(tick))}')

    sub = mmr.subscribe_ticks(args.symbol, on_tick, topic=args.topic,
                              exchange=args.exchange, currency=args.currency)
    try:
        while sub.is_active():
            time.sleep(0.5)
    except KeyboardInterrupt:
        pass
    finally:
        sub.stop()
        console.print('[dim]Stopped listening.[/dim]')


def _handle_history(mmr: MMR, args: argparse.Namespace):
    """Download or list historical data."""
    action = getattr(args, 'hist_action', None)
    if not action:
        console.print('[yellow]Usage: history list|massive|twelvedata|ib [options][/yellow]')
        return

    if action in ('list', 'ls'):
        import pandas as pd
        symbol = getattr(args, 'symbol', None)
        bar_size = getattr(args, 'bar_size', None)
        df = mmr.history_list(symbol=symbol, bar_size=bar_size)
        if df.empty:
            print_df(pd.DataFrame(), title='Downloaded History')
            return

        if _json_mode:
            print_df(df, title='Downloaded History')
            return

        from rich.table import Table as RichTable
        table = RichTable(title=f'Downloaded History {_SUMMARY_CLOCK}')
        table.add_column('conId', style='dim')
        table.add_column('Symbol', style='cyan bold')
        table.add_column('Bar Size', style='green')
        table.add_column('Start', style='white')
        table.add_column('End', style='white')
        table.add_column('Rows', justify='right', style='yellow')

        for _, row in df.iterrows():
            start_str = _summary_time(row['start'])
            end_str = _summary_time(row['end'])
            table.add_row(
                _cell(str(row['symbol'])),
                _cell(row['name'] or '-'),
                _cell(row['bar_size'] or '-'),
                _cell(start_str),
                _cell(end_str),
                f"{int(row['rows']):,}",
            )

        console.print(table)
        total_rows = int(df['rows'].sum())
        console.print(f'[dim]{len(df)} entries, {total_rows:,} total rows[/dim]')
        return

    if not args.symbol and not args.universe:
        console.print('[red]Specify --symbol or --universe[/red]')
        return

    symbols = [args.symbol] if args.symbol else None
    universe = args.universe

    def _progress(text: str) -> None:
        if not _json_mode:
            console.print(f'[dim]{escape(str(text))}[/dim]')

    if action == 'massive':
        _progress('Pulling Massive history via data_service...')
        result = mmr.pull_massive(
            symbols=symbols,
            universe=universe,
            bar_size=args.bar_size,
            prev_days=args.prev_days,
            force=getattr(args, 'force', False),
        )
    elif action in ('twelvedata', 'td'):
        _progress('Pulling TwelveData history via data_service...')
        result = mmr.pull_twelvedata(
            symbols=symbols,
            universe=universe,
            bar_size=args.bar_size,
            prev_days=args.prev_days,
            force=getattr(args, 'force', False),
        )
    elif action == 'ib':
        _progress('Pulling IB history via data_service...')
        result = mmr.pull_ib(
            symbols=symbols,
            universe=universe,
            bar_size=args.bar_size,
            prev_days=args.prev_days,
            ib_client_id=args.ib_client_id,
            force=getattr(args, 'force', False),
        )
    else:
        console.print(f'[yellow]Unknown history action: {escape(str(action))}[/yellow]')
        return

    summary = _history_pull_summary(action, args, result)
    if _json_mode:
        print(_json_dumps(summary))
        return

    if result.get('errors'):
        for err in result['errors']:
            console.print(f'[red]  {escape(str(err))}[/red]')
    for task in summary['tasks']:
        if task.get('start') is not None:
            state = 'ok' if task.get('ok') else 'FAILED'
            console.print(f"[dim]  {escape(str(task.get('symbol')))} {escape(str(task.get('start')))} → {escape(str(task.get('end')))}: "
                          f"{escape(str(task.get('rows', 0)))} rows written ({state})[/dim]")

    if result['enqueued'] == 0 and not result.get('errors'):
        console.print('[green]Nothing to download: every session of the window up to yesterday is stored '
                      '(--force fetches it again).[/green]')
        return
    console.print(
        f'[green]Done: {escape(str(result["enqueued"]))} enqueued, '
        f'{escape(str(result["completed"]))} completed, '
        f'{escape(str(result["failed"]))} failed[/green]'
    )


def _history_pull_summary(action: str, args, result: dict) -> Dict[str, Any]:
    """The machine-readable outcome of `history massive|twelvedata|ib`.

    ``enqueued`` counts download TASKS, one per contiguous missing date range
    per symbol — so one symbol can enqueue several; ``tasks`` lists each with
    its range so the count explains itself. success is false when any task
    failed or nothing could be attempted for a reason (e.g. no securities
    resolved, missing API key).
    """
    source = {'td': 'twelvedata'}.get(action, action)
    errors = list(result.get('errors') or [])
    failed = int(result.get('failed') or 0)
    return {
        'success': failed == 0 and not errors,
        'source': source,
        'bar_size': getattr(args, 'bar_size', None),
        'prev_days': getattr(args, 'prev_days', None),
        'requested': {'symbol': getattr(args, 'symbol', None),
                      'universe': getattr(args, 'universe', None)},
        'symbols': list(result.get('symbols') or []),
        'enqueued': int(result.get('enqueued') or 0),
        'completed': int(result.get('completed') or 0),
        'failed': failed,
        'rows_written': sum(int(t.get('rows') or 0) for t in (result.get('tasks') or [])
                            if isinstance(t, dict)),
        'errors': errors,
        'tasks': list(result.get('tasks') or []),
        **({'message': '; '.join(errors)} if errors else {}),
    }


def _money(value, currency, unknown: str = '') -> str:
    """An amount with the currency it is in: ``$1,234`` for US dollars,
    ``CAD 1,234`` for any other, and for a currency that is not known the bare
    figure - followed by ``(unknown)`` when the caller says what to call it.
    Never a `$` on an amount that is not in dollars."""
    figure = f'{value:,.0f}'
    code = str(currency or '').strip().upper()
    if code == 'USD':
        return f'${figure}'
    if code:
        return f'{code} {figure}'
    return f'{figure} ({unknown})' if unknown else figure


def _price_unit(currency) -> str:
    """What stands before a price: `$`, or the name of a currency that is not
    US dollars. A row that states no currency reads `$`, as it always did."""
    code = currency.strip().upper() if isinstance(currency, str) else ''
    return '$' if code in ('', 'USD') else f'{code} '


def _fmt_financial_value(val) -> str:
    """Format a financial value for display (human-readable with M/B suffixes)."""
    if val is None or (isinstance(val, float) and (val != val)):  # NaN check
        return '-'
    # A figure read out of a DataFrame is a numpy number: an int64 is no
    # `int`, and a market cap printed as 4908389937641 (found 2026-12-21).
    import numbers
    if isinstance(val, numbers.Real) and not isinstance(val, (bool, int, float)):
        val = float(val) if not isinstance(val, numbers.Integral) else int(val)
    if isinstance(val, bool):
        return str(val)
    if isinstance(val, (int, float)):
        abs_val = abs(val)
        if abs_val >= 1_000_000_000:
            return f'{val / 1_000_000_000:,.2f}B'
        elif abs_val >= 1_000_000:
            return f'{val / 1_000_000:,.1f}M'
        elif abs_val >= 1_000:
            return f'{val:,.0f}'
        else:
            return f'{val:,.2f}'
    return str(val)


def _whole(value) -> Optional[int]:
    """A year or a quarter as an integer; None when the vendor left it out."""
    try:
        return int(value)
    except (TypeError, ValueError, OverflowError):
        return None


def _print_financial_df(df, title=None):
    """Render a financial DataFrame transposed: line items as rows, periods as columns."""
    if df is None or df.empty:
        print_status('No data', success=False)
        return
    if _json_mode:
        # One document: the statement's rows as the vendor names them. The
        # table below is for people; under --json it went to standard error
        # and standard output stayed empty (found 2026-12-21).
        print_df(df, title=title)
        return

    # Build period labels from period_end (+ fiscal quarter if available)
    period_labels = []
    for _, row in df.iterrows():
        # (Massive names the period period_end / fiscal_*, TwelveData fiscal_date
        # / quarter / year: its columns had no heading, and a year read 2,026.)
        label = str(row.get('period_end') or row.get('fiscal_date') or '')[:10]
        fq = _whole(row.get('fiscal_quarter', row.get('quarter')))
        fy = _whole(row.get('fiscal_year', row.get('year')))
        if fq is not None and fy is not None:
            label = f"Q{int(fq)} {int(fy)}"
        elif fy is not None:
            label = f"FY {int(fy)}"
        period_labels.append(label)

    # Columns to skip in the transposed view (metadata, not line items)
    skip = {'cik', 'tickers', 'timeframe', 'filing_date', 'period_end', 'fiscal_year', 'fiscal_quarter',
            'quarter', 'year'}
    line_items = [c for c in df.columns if c not in skip]

    table = Table(title=title, show_lines=False)
    table.add_column('', style='bold')  # line item name
    for label in period_labels:
        table.add_column(label, justify='right')

    for item in line_items:
        label = item.replace('_', ' ').title()
        cells = [_fmt_financial_value(df.iloc[i][item]) for i in range(len(df))]
        table.add_row(_cell(label), *cells)

    console.print(table)


def _handle_financials(mmr: MMR, args: argparse.Namespace):
    """Fetch financial statements from Massive.com."""
    import logging
    logging.getLogger('urllib3').setLevel(logging.WARNING)

    action = getattr(args, 'fin_action', None)
    if not action:
        console.print('[yellow]Usage: financials balance|income|cashflow|ratios|filing SYMBOL [options][/yellow]')
        return

    symbol = args.symbol.upper()
    source = getattr(args, 'source', 'massive')

    try:
        if action == 'ratios':
            df = mmr.ratios(symbol, source=source)
            if df is None or df.empty:
                print_status(f'No ratios for {symbol} from {source}', success=False)
                return
            # Display as key-value pairs (single row of ratios)
            row = df.iloc[0]
            skip = {'cik', 'ticker', 'symbol', 'name', 'exchange', 'currency'}
            data = {
                k.replace('_', ' ').title(): _fmt_financial_value(row[k])
                for k in df.columns if k not in skip
            }
            title_suffix = ' (TTM)' if source == 'massive' else ' — TwelveData'
            print_dict(data, title=f'Financial Ratios: {symbol}{title_suffix}')
        elif action == 'filing':
            if source == 'twelvedata':
                console.print('[red]`financials filing` is Massive.com-only — '
                              'TwelveData does not expose filing sections.[/red]')
                return
            section = args.section
            limit = args.limit
            results = mmr.filing_sections(symbol, section=section, limit=limit)
            if not results:
                console.print('[dim]No data[/dim]')
                return
            for filing in results:
                section_label = section.replace('_', ' ').title()
                console.print(f'\n[bold]{escape(str(symbol))} — {escape(str(section_label))}[/bold]')
                console.print(f'[dim]Period: {escape(str(filing.get("period_end", "?")))}  '
                              f'Filed: {escape(str(filing.get("filing_date", "?")))}  '
                              f'URL: {escape(str(filing.get("filing_url", "")))}[/dim]')
                console.print()
                text = filing.get('text', '')
                if text:
                    console.print(text, markup=False)
                else:
                    console.print('[dim]No text content[/dim]')
                console.print()
        else:
            limit = args.limit
            timeframe = args.timeframe
            title_src = ' — TwelveData' if source == 'twelvedata' else ''
            if action == 'balance':
                df = mmr.balance_sheet(symbol, limit=limit, timeframe=timeframe, source=source)
                _print_financial_df(df, title=f'Balance Sheet: {symbol} ({timeframe}){title_src}')
            elif action == 'income':
                df = mmr.income_statement(symbol, limit=limit, timeframe=timeframe, source=source)
                _print_financial_df(df, title=f'Income Statement: {symbol} ({timeframe}){title_src}')
            elif action == 'cashflow':
                df = mmr.cash_flow(symbol, limit=limit, timeframe=timeframe, source=source)
                _print_financial_df(df, title=f'Cash Flow: {symbol} ({timeframe}){title_src}')
            else:
                console.print(f'[yellow]Unknown financials action: {escape(str(action))}[/yellow]')
    except ValueError as e:
        console.print(f'[red]{escape(str(e))}[/red]')
    except Exception as e:
        # TwelveDataError (unknown symbol, rate limits, bad api key) and
        # Massive's RESTException both subclass RuntimeError / Exception
        # — catch both here and render friendly instead of leaking a
        # traceback. Preserve the underlying message which usually points
        # to the exact remediation ("wait for the next minute", "invalid
        # api key", etc.).
        said = _twelvedata_words(e) or f'{type(e).__name__}: {e}'
        console.print(f'[red]{escape(said)}[/red]')


def _parse_relative_expiration(expr: str) -> int:
    """Parse a relative expiration like '90d', '3m', '90 days', '3 months' into target days from today.

    Returns the number of calendar days the expression represents.
    """
    import re
    expr = expr.strip().lower()

    # Try YYYY-MM-DD first — not relative
    if re.match(r'^\d{4}-\d{2}-\d{2}$', expr):
        return -1  # signal: it's an exact date

    m = re.match(r'^(\d+)\s*(d|day|days|w|week|weeks|m|mo|month|months|y|year|years)$', expr)
    if not m:
        return -1  # can't parse, treat as exact date string

    n = int(m.group(1))
    unit = m.group(2)

    if unit in ('d', 'day', 'days'):
        return n
    elif unit in ('w', 'week', 'weeks'):
        return n * 7
    elif unit in ('m', 'mo', 'month', 'months'):
        return n * 30
    elif unit in ('y', 'year', 'years'):
        return n * 365
    return -1


def _resolve_expiration(mmr: MMR, symbol: str, expiration_arg: str | None, default_days: int = 90) -> str | None:
    """Resolve an expiration argument to a concrete YYYY-MM-DD date.

    Handles:
    - None → default (~default_days out, find closest available)
    - '2027-03-19' → exact date (returned as-is)
    - '90d', '3m', '6 months' → relative, find closest available expiration

    Returns the resolved expiration string, or None if no expirations found.
    """
    import datetime as dt_mod

    if expiration_arg is None:
        target_days = default_days
    else:
        target_days = _parse_relative_expiration(expiration_arg)
        if target_days == -1:
            # It's an exact date string, return as-is
            return expiration_arg

    # Fetch available expirations and find the closest to target
    dates = mmr.options_expirations(symbol)
    if not dates:
        return None

    today = _option_market_date()
    target_date = today + dt_mod.timedelta(days=target_days)

    # Find closest expiration to target
    best = None
    best_diff = float('inf')
    for d in dates:
        exp_date = dt_mod.datetime.strptime(d, '%Y-%m-%d').date()
        diff = abs((exp_date - target_date).days)
        if diff < best_diff:
            best_diff = diff
            best = d

    return best


# ---- news service (~/dev/scraper scraper) integration -----------------------


def _news_service_health_or_die():
    """Hit /v1/health. Print a clear error + start instructions and abort
    if the service isn't reachable. Returns the health dict on success."""
    import os as _os
    import json as _json
    try:
        import httpx
    except ImportError:
        print_status('httpx is required for news service calls — pip install httpx', success=False)
        sys.exit(1)
    url = _os.environ.get('NEWS_SERVICE_URL', 'http://127.0.0.1:8089').rstrip('/')
    try:
        with httpx.Client(timeout=5.0) as c:
            r = c.get(f'{url}/v1/health')
        if r.status_code != 200:
            print_status(
                f'news service at {url} returned HTTP {r.status_code}. '
                f'Check `cd ~/dev/scraper && ./docker.sh -l` for logs.',
                success=False,
            )
            sys.exit(1)
        body = r.json()
        if body.get('status') != 'ok':
            print_status(f'news service unhealthy: {body}', success=False)
            sys.exit(1)
        return body
    except httpx.ConnectError as ex:
        print_status(
            f'news service NOT REACHABLE at {url} ({ex}). '
            f'Start it with: cd ~/dev/scraper && ./docker.sh -g '
            f'(or set NEWS_SERVICE_URL to a remote instance)',
            success=False,
        )
        sys.exit(1)
    except Exception as ex:
        print_status(f'news service health-check failed: {type(ex).__name__}: {ex}', success=False)
        sys.exit(1)


def _news_service_post(path: str, payload: dict, timeout: float = 120.0) -> dict:
    """POST helper. Caller has already health-checked."""
    import os as _os
    import httpx
    url = _os.environ.get('NEWS_SERVICE_URL', 'http://127.0.0.1:8089').rstrip('/')
    with httpx.Client(timeout=timeout) as c:
        r = c.post(f'{url}{path}', json=payload)
    r.raise_for_status()
    return r.json()


def _search_not_answered(body: dict) -> Optional[str]:
    """Why a search that came back empty is no answer, or None when it is one:
    the service reports an engine that refused beside an empty list."""
    failures = body.get('engine_failures') or {}
    if body.get('results') or not (failures or body.get('rate_limited')):
        return None
    said = ', '.join(f'{engine}: {why}' for engine, why in failures.items()) or 'rate limited'
    return (f'the search was not answered ({said}). '
            + ('The search provider is over its request limit; try later' if body.get('rate_limited')
               else 'This does not say that there is no news'))


def _fetched_by(body: dict) -> str:
    """Which fetcher read the page. The service states it on the article."""
    return str((body.get('article') or {}).get('fetcher_source') or body.get('fetcher_source') or '')


def _handle_news_fetch(args: argparse.Namespace):
    """`mmr news fetch URL` — scrape one article via the news service."""
    _news_service_health_or_die()
    url = args.url
    if not (url.startswith('http://') or url.startswith('https://')):
        print_status(f'URL must start with http:// or https:// — got {url!r}', success=False)
        return
    if not _json_mode:
        console.print(f'[dim]Fetching {escape(str(url))}...[/dim]')
    try:
        body = _news_service_post('/v1/scrape', {
            'url': url,
            'use_cache': getattr(args, 'use_cache', True),
            'allow_archive_fallback': getattr(args, 'allow_archive_fallback', True),
        })
    except Exception as ex:
        print_status(f'scrape failed: {type(ex).__name__}: {ex}', success=False)
        return
    article = body.get('article') or {}
    if _json_mode:
        print(_json_dumps(body))
        return
    if not body.get('ok'):
        print_status(f'service returned not-ok: {body.get("status")} {body.get("error", "")}', success=False)
        return
    title = article.get('title') or '(no title)'
    md = article.get('markdown', '')
    src = _fetched_by(body) or '?'
    # rich's markup parser will try to interpret []s in the source if we
    # don't disable it — Wikipedia's IPA pronunciation like
    # ``[/ˈpælənˌtɪər/]`` crashes with MarkupError. Title also goes
    # without markup so a `[BREAKING]` prefix doesn't trip it.
    console.print(f'\n[bold]{escape(title)}[/bold]')
    console.print(f'[dim]via {escape(str(src))} — {len(md):,} chars of markdown[/dim]\n')
    preview = md[:4000]
    console.print(preview, markup=False, highlight=False)
    if len(md) > 4000:
        console.print(f'\n[dim]…truncated ({len(md)-4000:,} more chars). Use --json to get the full body.[/dim]')


def _handle_news_search(args: argparse.Namespace):
    """`mmr news search QUERY...` — run a web search via the news service."""
    _news_service_health_or_die()
    query = ' '.join(args.query)
    if not _json_mode:
        console.print(f'[dim]Searching ({escape(str(args.engine))}): {escape(repr(query))}...[/dim]')
    try:
        body = _news_service_post('/v1/search', {
            'query': query,
            'engine': args.engine,
            'max_results': args.limit,
        }, timeout=30.0)
    except Exception as ex:
        print_status(f'search failed: {type(ex).__name__}: {ex}', success=False)
        return
    results = body.get('results') or []
    unanswered = _search_not_answered(body)
    if unanswered:
        hint = '' if args.engine == 'ddg' else ', or --engine ddg'
        print_status(unanswered + (hint if body.get('rate_limited') else ''), success=False)
        return
    if _json_mode:
        print(_json_dumps({'data': results, 'title': f'Search: {query!r}'}))
        return
    if not results:
        console.print('[yellow]No results.[/yellow]')
        return
    table = Table(title=f'Search: {query!r} ({args.engine})', show_lines=False)
    table.add_column('source', style='cyan', no_wrap=True)
    table.add_column('date', no_wrap=True)
    table.add_column('title', overflow='fold')
    for r in results:
        title = (r.get('title') or '')[:120]
        src = (r.get('source') or '')[:20]
        published = (r.get('published_at') or '')[:10]
        table.add_row(_cell(src), _cell(published), f'{escape(str(title))}\n[dim]{escape(str(r.get("url","")))}[/dim]')
    console.print(table)


def _handle_news_enrich(args: argparse.Namespace):
    """`mmr news enrich TICKER` — search + parallel-scrape news for a ticker."""
    _news_service_health_or_die()
    ticker = args.ticker.upper()
    exchange = getattr(args, 'exchange', None)
    q_suffix = f' {exchange}' if exchange else ''
    query = f'{ticker} stock{q_suffix} news'
    if not _json_mode:
        console.print(f'[dim]Searching + scraping top {escape(str(args.limit))} articles for {escape(str(ticker))}...[/dim]')
    try:
        body = _news_service_post('/v1/search', {
            'query': query, 'engine': 'google_news', 'max_results': args.limit,
        }, timeout=30.0)
    except Exception as ex:
        print_status(f'search failed: {type(ex).__name__}: {ex}', success=False)
        return
    results = body.get('results') or []
    if not results:
        print_status(_search_not_answered(body) or f'no search results for {ticker}', success=False)
        return
    # Scrape each URL serially via the cached path — keeps it simple. The
    # service itself is parallel-aware (cache-replay is fast).
    enriched = []
    for r in results[:args.limit]:
        url = r.get('url')
        if not url:
            continue
        try:
            s = _news_service_post('/v1/scrape', {
                'url': url, 'use_cache': True, 'allow_archive_fallback': True,
            }, timeout=120.0)
            article = s.get('article') or {}
            enriched.append({
                'title': article.get('title') or r.get('title') or '',
                'url': url,
                'source': r.get('source') or _fetched_by(s),
                'published_at': r.get('published_at') or '',
                'markdown_chars': len(article.get('markdown', '')),
                'markdown_preview': (article.get('markdown', '') or '')[:500],
                'ok': bool(s.get('ok')),
                'fetcher': _fetched_by(s),
            })
        except Exception as ex:
            enriched.append({'title': r.get('title', ''), 'url': url, 'ok': False, 'error': str(ex)})

    if _json_mode:
        print(_json_dumps({'data': enriched, 'title': f'News enrich: {ticker}'}))
        return
    for e in enriched:
        mark = '[green]✓[/]' if e.get('ok') else '[red]✗[/]'
        console.print(f'\n{mark} [bold]{escape(e["title"][:120])}[/]')
        console.print(f'[dim]{escape(str(e.get("source","")))} | {escape(str(e.get("published_at","")))} | via {escape(str(e.get("fetcher","?")))} | {e.get("markdown_chars",0):,} chars[/dim]')
        console.print(f'[dim]{escape(str(e["url"]))}[/dim]')
        preview = e.get('markdown_preview', '')
        if preview:
            console.print(preview, markup=False, highlight=False)
    console.print(f'\n[bold]{sum(1 for e in enriched if e.get("ok"))}/{len(enriched)} scraped successfully[/]')


def _handle_news_universe(args: argparse.Namespace):
    """`mmr news-universe UNIVERSE` — pre-market news hunt across every
    ticker in a universe. For each symbol, run google_news search; keep
    only articles within ``--since-hours``; optionally scrape bodies in
    parallel via the news service. Useful at 5-15 minutes before the
    market opens to catch overnight catalysts on a watchlist."""
    import datetime as dt
    from concurrent.futures import ThreadPoolExecutor, as_completed

    _news_service_health_or_die()

    from trader.container import Container
    from trader.data.universe import UniverseAccessor
    cfg = Container.instance().config()
    accessor = UniverseAccessor(cfg.get('duckdb_path', ''),
                                cfg.get('universe_library', 'Universes'))
    u = accessor.get(args.universe)
    if u is None or not u.security_definitions:
        print_status(
            f'universe {args.universe!r} not found or empty. '
            f'List with: mmr universe list',
            success=False,
        )
        return

    symbols = [sd.symbol for sd in u.security_definitions]
    if args.max_symbols and args.max_symbols > 0:
        symbols = symbols[:args.max_symbols]

    since_hours = max(0, int(args.since_hours))
    cutoff = (dt.datetime.now(dt.timezone.utc)
              - dt.timedelta(hours=since_hours)) if since_hours else None

    if not _json_mode:
        bodies_msg = 'with article bodies' if args.include_bodies else 'headlines only'
        window_msg = (f'last {since_hours}h' if since_hours else 'any age')
        console.print(
            f'[dim]Scanning {len(symbols)} symbols from universe {escape(repr(args.universe))} '
            f'({bodies_msg}, {window_msg}, concurrency={escape(str(args.concurrency))})...[/dim]'
        )

    def _is_fresh(published_iso: Optional[str]) -> bool:
        if not cutoff:
            return True
        if not published_iso:
            # No timestamp from the provider — keep it conservatively.
            return True
        try:
            t = dt.datetime.fromisoformat(published_iso.replace('Z', '+00:00'))
            if t.tzinfo is None:
                t = t.replace(tzinfo=dt.timezone.utc)
            return t >= cutoff
        except Exception:
            return True

    def _scan_one(symbol: str) -> Dict[str, Any]:
        q_suffix = f' {args.exchange}' if args.exchange else ''
        query = f'{symbol} stock{q_suffix} news'
        try:
            sb = _news_service_post('/v1/search', {
                'query': query, 'engine': 'google_news',
                # Over-fetch then time-filter — google_news may return
                # 1-month-old SEO chum mixed with today's catalysts.
                'max_results': max(args.limit * 3, 5),
            }, timeout=30.0)
        except Exception as ex:
            return {'symbol': symbol, 'error': str(ex), 'articles': []}

        unanswered = _search_not_answered(sb)
        if unanswered:
            return {'symbol': symbol, 'error': unanswered, 'articles': []}
        results = sb.get('results') or []
        fresh = [r for r in results if _is_fresh(r.get('published_at'))][:args.limit]
        articles = []
        for r in fresh:
            entry = {
                'title': r.get('title') or '',
                'url': r.get('url') or '',
                'source': r.get('source') or '',
                'published_at': r.get('published_at') or '',
                'markdown_preview': '',
            }
            if args.include_bodies and r.get('url'):
                try:
                    s = _news_service_post('/v1/scrape', {
                        'url': r['url'], 'use_cache': True,
                        'allow_archive_fallback': True,
                    }, timeout=60.0)
                    if s.get('ok'):
                        body = (s.get('article') or {}).get('markdown', '') or ''
                        entry['markdown_preview'] = body.strip()[:400]
                except Exception:
                    pass
            articles.append(entry)
        return {'symbol': symbol, 'articles': articles, 'count': len(articles)}

    # Concurrent fan-out — each thread does the search + (optional)
    # scrapes for one ticker. News service is happy with this.
    rows: List[Dict[str, Any]] = []
    with ThreadPoolExecutor(max_workers=max(1, args.concurrency)) as pool:
        futs = {pool.submit(_scan_one, s): s for s in symbols}
        for fut in as_completed(futs):
            row = fut.result()
            if row.get('count', 0) > 0 or args.show_empty or row.get('error'):
                rows.append(row)

    rows.sort(key=lambda r: (-(r.get('count') or 0), r['symbol']))
    failed = [r for r in rows if r.get('error')]
    if failed and len(failed) == len(symbols):
        print_status(f'none of the {len(symbols)} symbols could be searched: {failed[0]["error"]}', success=False)
        return

    if _json_mode:
        print(_json_dumps({'data': rows, 'title': f'News-universe: {args.universe}'}))
        return
    if failed:
        _print_words(f'{len(failed)} of {len(symbols)} symbols could not be searched '
                     f'({", ".join(r["symbol"] for r in failed)}): {failed[0]["error"]}', 'yellow')
        rows = [r for r in rows if not r.get('error')]

    if not rows:
        console.print(
            f'[dim]No fresh news for any symbol in {escape(repr(args.universe))} '
            f'in the last {since_hours}h.[/dim]'
        )
        return

    console.print(
        f'[bold]News-universe: {escape(str(args.universe))}[/] — '
        f'{len(rows)} symbols with news (of {len(symbols)} scanned)\n'
    )
    for row in rows:
        sym = row['symbol']
        articles = row.get('articles', [])
        if not articles:
            console.print(f'[dim]{escape(str(sym))}: no fresh news[/dim]')
            continue
        console.print(f'[bold cyan]{escape(str(sym))}[/]  '
                      f'[dim]{len(articles)} article{"s" if len(articles)!=1 else ""}[/dim]')
        for a in articles:
            published = (a.get('published_at') or '')[:16].replace('T', ' ')
            src = a.get('source') or '?'
            console.print(f'  • [bold]{escape(a["title"][:120])}[/]')
            console.print(f'    [dim]{escape(str(published))} | {escape(src)} | {escape(str(a["url"]))}[/dim]')
            preview = a.get('markdown_preview', '')
            if preview:
                console.print('    ' + preview, markup=False, highlight=False)
        console.print()


def _no_news(mmr: MMR, ticker: Optional[str]) -> None:
    """No articles: of a company nobody wrote about, or of a ticker that is none."""
    if ticker and not mmr.is_vendor_ticker(ticker):
        print_status(f'{ticker} is not a ticker the news source knows', success=False)
    elif _json_mode:
        print(_json_dumps({'data': [], 'title': f'News: {ticker}' if ticker else 'Market News'}))
    else:
        console.print('[dim]No articles found[/dim]')


def _handle_news(mmr: MMR, args: argparse.Namespace):
    """Fetch news from Massive.com (headline path)."""
    import logging as _logging
    _logging.getLogger('urllib3').setLevel(_logging.WARNING)

    ticker = args.ticker.upper() if args.ticker else None
    title_label = f'News: {ticker}' if ticker else 'Market News'

    try:
        if args.detail:
            articles = mmr.news_detail(
                ticker=ticker, limit=args.limit, source=args.source,
            )
            if not articles:
                _no_news(mmr, ticker)
                return
            if _json_mode:
                print(_json_dumps({'data': articles, 'title': title_label}))
                return
            for a in articles:
                tickers_str = ', '.join(a.get('tickers', []))
                console.print(f'\n[bold]{escape(str(a["title"]))}[/bold]')
                _meta = [str(x) for x in (a.get('published'), a.get('author'), tickers_str) if x]
                console.print(f'[dim]{escape(str("  |  ".join(_meta)))}[/dim]')
                desc = a.get('description') or a.get('teaser', '')
                if desc:
                    console.print(desc, markup=False)
                insights = a.get('insights', [])
                for ins in insights:
                    sentiment = ins.get('sentiment', '')
                    color = 'green' if sentiment == 'positive' else 'red' if sentiment == 'negative' else 'yellow'
                    reasoning = ins.get('reasoning', '')
                    # (a Text: a line that begins in red is a failed command here,
                    # and an article with a negative view is not one)
                    console.print(Text(f'  {ins.get("ticker", "")}: {sentiment}', style=color)
                                  + Text(f'  — {reasoning}' if reasoning else ''))
                url = a.get('url', '')
                if url:
                    console.print(f'[dim]{escape(str(url))}[/dim]')
        else:
            df = mmr.news(ticker=ticker, limit=args.limit, source=args.source)
            if df.empty:
                _no_news(mmr, ticker)
                return
            # Truncate title for table display
            if 'title' in df.columns:
                df['title'] = df['title'].str[:80]
            if 'teaser' in df.columns:
                df['teaser'] = df['teaser'].str[:60]
            print_df(df, title=title_label)
    except ValueError as e:
        console.print(f'[red]{escape(str(e))}[/red]')


def _option_market_date(now=None):
    """Today's date where the options trade: New York's.

    Days to expiry, and a relative expiration ("3m", "30d"), were counted
    from the date of the machine the command runs on. On a host in Sydney
    that is the NEXT calendar day for most of the US session, so every DTE
    read one day short (2026-12-21 New York, 2026-12-22 Sydney: an option
    expiring on the 24th read "DTE 2"). The option data here is US-listed."""
    import datetime as dt_mod
    from zoneinfo import ZoneInfo
    moment = now if now is not None else dt_mod.datetime.now(dt_mod.timezone.utc)
    return moment.astimezone(ZoneInfo('America/New_York')).date()


def _handle_options(mmr: MMR, args: argparse.Namespace):
    """Options data and trading commands."""
    import datetime as dt_mod

    action = getattr(args, 'opt_action', None)
    if not action:
        console.print('[yellow]Usage: options expirations|chain|snapshot|implied|buy|sell[/yellow]')
        return

    import logging as _logging
    _logging.getLogger('urllib3').setLevel(_logging.WARNING)

    if action in ('expirations', 'exp'):
        symbol = args.symbol.upper()
        dates = mmr.options_expirations(symbol)
        if not dates:
            print_status(f'No expiration dates found for {symbol}', success=False)
            return
        import pandas as pd
        rows = []
        today = _option_market_date()
        for d in dates:
            exp_date = dt_mod.datetime.strptime(d, '%Y-%m-%d').date()
            dte = (exp_date - today).days
            rows.append({'expiration': d, 'DTE': dte})
        print_df(pd.DataFrame(rows), title=f'Expirations: {symbol}')

    elif action == 'chain':
        symbol = args.symbol.upper()
        expiration = _resolve_expiration(mmr, symbol, args.expiration) if args.expiration else None
        if args.expiration and expiration is None:
            print_status(f'No expiration dates found for {symbol}', success=False)
            return
        if expiration and expiration != args.expiration:
            console.print(f'[dim]Using expiration: {escape(str(expiration))}[/dim]')
        df = mmr.options_chain(
            symbol,
            expiration=expiration,
            contract_type=args.contract_type,
            strike_min=args.strike_min,
            strike_max=args.strike_max,
        )
        if df.empty:
            print_status(f'No chain data for {symbol}', success=False)
            return

        title = f'Options Chain: {symbol} ({df.iloc[0]["expiration"]})'
        if _json_mode:
            print_df(df, title=title)
            return

        # Format for display
        table = Table(title=title)
        table.add_column('type', style='bold')
        for col in ['strike', 'bid', 'ask', 'mid', 'last', 'volume', 'OI', 'iv%',
                     'delta', 'gamma', 'theta', 'vega', 'break_even']:
            table.add_column(col, justify='right')

        for _, row in df.iterrows():
            ct = row['type']
            type_style = '[cyan]call[/cyan]' if ct == 'call' else '[magenta]put[/magenta]'
            table.add_row(
                type_style,
                f'{row["strike"]:.2f}',
                f'{row["bid"]:.2f}',
                f'{row["ask"]:.2f}',
                f'{row["mid"]:.2f}',
                f'{row["last"]:.2f}',
                f'{row["volume"]:.0f}',
                f'{row["open_interest"]:.0f}',
                f'{row["iv"]:.1f}%',
                f'{row["delta"]:.4f}',
                f'{row["gamma"]:.4f}',
                f'{row["theta"]:.4f}',
                f'{row["vega"]:.4f}',
                f'{row["break_even"]:.2f}',
            )
        console.print(table)

    elif action in ('snapshot', 'snap'):
        result = mmr.options_snapshot(args.ticker)
        print_dict(result, title=f'Option Snapshot: {args.ticker}')

    elif action == 'implied':
        symbol = args.symbol.upper()
        expiration = _resolve_expiration(mmr, symbol, args.expiration)
        if not expiration:
            print_status(f'No expiration dates found for {symbol}', success=False)
            return
        if expiration != args.expiration:
            console.print(f'[dim]Using expiration: {escape(str(expiration))}[/dim]')
        data = mmr.options_implied(symbol, expiration, args.risk_free_rate)
        from trader.tools.chain import plot_market_implied_vs_constant_console
        plot_market_implied_vs_constant_console(
            data['x'], data['market_implied'], data['constant'],
            f'{symbol} for {expiration}, constant vs market implied'
        )

    elif action == 'buy':
        symbol = args.symbol.upper()
        if not args.market and args.limit is None:
            console.print('[red]Specify --market or --limit[/red]')
            return
        expiration = _resolve_expiration(mmr, symbol, args.expiration)
        if not expiration:
            print_status(f'No expiration dates found for {symbol}', success=False)
            return
        if expiration != args.expiration:
            console.print(f'[dim]Using expiration: {escape(str(expiration))}[/dim]')
        result = mmr.buy_option(
            symbol, expiration, args.strike, args.right,
            args.quantity, limit_price=args.limit, market=args.market,
        )
        _print_trade_result(result, 'BUY', f'{symbol} {expiration} {args.strike}{args.right}')

    elif action == 'sell':
        symbol = args.symbol.upper()
        if not args.market and args.limit is None:
            console.print('[red]Specify --market or --limit[/red]')
            return
        expiration = _resolve_expiration(mmr, symbol, args.expiration)
        if not expiration:
            print_status(f'No expiration dates found for {symbol}', success=False)
            return
        if expiration != args.expiration:
            console.print(f'[dim]Using expiration: {escape(str(expiration))}[/dim]')
        result = mmr.sell_option(
            symbol, expiration, args.strike, args.right,
            args.quantity, limit_price=args.limit, market=args.market,
        )
        _print_trade_result(result, 'SELL', f'{symbol} {expiration} {args.strike}{args.right}')

    else:
        console.print(f'[yellow]Unknown options action: {escape(str(action))}[/yellow]')


def _with_a_readable_time(quote):
    """The quote with its ``timestamp`` as a time, for people: TwelveData states seconds
    since 1970. The --json document keeps the vendor's number."""
    stamp = quote.get('timestamp') if isinstance(quote, dict) else None
    if _json_mode or type(stamp) is not int:
        return quote
    import datetime as dt
    return {**quote, 'timestamp': dt.datetime.fromtimestamp(stamp, dt.timezone.utc).strftime('%Y-%m-%d %H:%M:%S UTC')}


def _handle_forex(mmr: MMR, args: argparse.Namespace):
    """Forex data commands."""
    import logging as _logging
    _logging.getLogger('urllib3').setLevel(_logging.WARNING)

    action = getattr(args, 'fx_action', None)
    if not action:
        console.print('[yellow]Usage: forex snapshot|snapshot-all|movers|quote|convert[/yellow]')
        return

    try:
        if action in ('snapshot', 'snap'):
            source = getattr(args, 'source', 'ib')
            result = mmr.forex_snapshot(args.pair.upper(), source=source)
            print_dict(_with_a_readable_time(result), title=f'Forex Snapshot: {args.pair.upper()} ({source})')

        elif action == 'snapshot-all':
            df = mmr.forex_snapshot_all()
            print_df(df, title='Forex Snapshots')

        elif action == 'movers':
            direction = 'losers' if args.losers else 'gainers'
            df = mmr.forex_movers(direction=direction)
            print_df(df, title=f'Forex Movers ({direction})')

        elif action == 'quote':
            source = getattr(args, 'source', 'ib')
            result = mmr.forex_quote(args.from_currency.upper(), args.to_currency.upper(), source=source)
            print_dict(_with_a_readable_time(result),
                       title=f'Forex Quote: {args.from_currency.upper()}/{args.to_currency.upper()} ({source})')

        elif action == 'convert':
            source = getattr(args, 'source', 'massive')
            result = mmr.forex_convert(args.from_currency.upper(), args.to_currency.upper(), args.amount, source=source)
            title_src = f' ({source})' if source != 'massive' else ''
            print_dict(_with_a_readable_time(result), title=f'Convert: {args.amount} {args.from_currency.upper()} → {args.to_currency.upper()}{title_src}')

        else:
            console.print(f'[yellow]Unknown forex action: {escape(str(action))}[/yellow]')
    except ValueError as e:
        console.print(f'[red]{escape(str(e) + _the_pair_the_other_way_round(str(e), getattr(args, "source", "")))}[/red]')


def _the_pair_the_other_way_round(error: str, source: str) -> str:
    """What to ask IB for instead: it lists a currency pair one way round only."""
    import re
    asked = re.fullmatch(r'Could not resolve symbol: ([A-Z]{3})([A-Z]{3})', error)
    if source != 'ib' or not asked:
        return ''
    base, quote_currency = asked.groups()
    return f' (IB lists a pair one way round: ask for {quote_currency}{base})'


SCAN_PRESETS = {
    'gainers': 'TOP_PERC_GAIN',
    'losers': 'TOP_PERC_LOSE',
    'active': 'MOST_ACTIVE',
    'hot-volume': 'HOT_BY_VOLUME',
    'hot-price': 'HOT_BY_PRICE',
}


def _handle_movers(mmr: MMR, args: argparse.Namespace):
    import logging as _logging
    _logging.getLogger('urllib3').setLevel(_logging.WARNING)

    direction = 'losers' if args.losers else 'gainers'
    market = args.market
    source = getattr(args, 'source', 'massive')

    if not args.detail:
        df = mmr.movers(market=market, direction=direction, source=source)
        if args.num and len(df) > args.num:
            df = df.head(args.num)
        title_suffix = ' — TwelveData' if source == 'twelvedata' else ''
        print_df(df, title=f'{market.title()} Movers ({direction}){title_suffix}')
        return

    # Detail card view — TD path skips news (TD has no news endpoint) but
    # still enriches each row with name + ratios via TD /statistics calls.
    if source == 'twelvedata':
        console.print(
            '[dim]TwelveData detail mode: ~100 credits per ticker for ratios, no news.[/dim]'
        )
    movers = mmr.movers_detail(market=market, direction=direction, num=args.num, source=source)
    if not movers:
        console.print('[dim]No data[/dim]')
        return

    console.print(f'[bold]{escape(str(market.title()))} Movers ({direction}) — {len(movers)} results[/bold]\n')

    for m in movers:
        ticker = m['ticker']
        details = m.get('details', {})
        ratios = m.get('ratios', {})
        news = m.get('news', {})

        name = details.get('name', '')
        change = m.get('change', 0) or 0
        change_pct = m.get('change_pct', 0) or 0
        close = m.get('close', 0) or 0
        volume = m.get('volume', 0) or 0
        mkt_cap = details.get('market_cap')

        color = 'green' if change >= 0 else 'red'
        sign = '+' if change > 0 else ''

        # Header: ticker, price, change from open
        open_price = m.get('open', 0) or 0
        open_str = f' from ${open_price:,.2f}' if open_price else ''
        console.print(
            f'[bold]{escape(str(ticker))}[/bold]  '
            f'${close:,.2f}  '
            f'[{color}]{sign}{change:,.2f} ({sign}{change_pct:.2f}%){open_str}[/{color}]'
        )

        # Company name
        if name:
            console.print(f'[dim]{escape(str(name))}[/dim]')

        # Stats line: volume, market cap, ratios
        stats = [f'vol {volume:,.0f}']
        if mkt_cap:
            if mkt_cap >= 1e12:
                stats.append(f'cap ${mkt_cap/1e12:.1f}T')
            elif mkt_cap >= 1e9:
                stats.append(f'cap ${mkt_cap/1e9:.1f}B')
            elif mkt_cap >= 1e6:
                stats.append(f'cap ${mkt_cap/1e6:.0f}M')
        for label in ('pe', 'de', 'roe', 'eps'):
            val = ratios.get(label)
            if val is not None:
                stats.append(f'{label.upper()} {val:g}')
        console.print(f'[dim]{escape(str(" | ".join(stats)))}[/dim]')

        # News line
        headline = news.get('headline')
        if headline:
            sentiment = news.get('sentiment', '')
            sent_str = ''
            if sentiment:
                sent_color = 'green' if 'positive' in sentiment.lower() else 'red' if 'negative' in sentiment.lower() else 'yellow'
                sent_str = f'  [{sent_color}][{escape(str(sentiment))}][/{sent_color}]'
            console.print(f'[dim italic]{escape(str(headline))}[/dim italic]{sent_str}')

        console.print()


def _handle_diagnose(mmr: MMR, args: argparse.Namespace):
    """Low-level diagnostics that need direct IB state, not through the
    normal MMR caches."""
    action = getattr(args, 'diag_action', None)
    if action != 'portfolio':
        print_status(
            'Usage: diagnose portfolio', success=False,
        )
        return
    try:
        result = mmr._rpc.rpc(return_type=dict).diagnose_portfolio_feed()
    except Exception as ex:
        print_status(f'diagnose failed: {ex}', success=False)
        return

    if _json_mode:
        print(_json_dumps({'data': result, 'title': 'Portfolio Feed Diagnostic'}))
        return

    console.print(f'[bold]Portfolio Feed Diagnostic[/bold]')
    console.print(
        f'  configured ib_account:     [cyan]{escape(str(result.get("configured_ib_account") or "(none)"))}[/cyan]'
    )
    console.print(
        f'  managedAccounts():         {escape(str(result.get("managed_accounts") or "[]"))}'
    )
    console.print(
        f'  client.getAccounts():      {escape(str(result.get("accounts_from_client") or "[]"))}'
    )
    console.print(
        f'  MMR cache portfolio items: [bold]{escape(str(result.get("cache_portfolio_count", 0)))}[/bold]'
    )
    console.print(
        f'  MMR cache positions:       [bold]{escape(str(result.get("cache_position_count", 0)))}[/bold]'
    )
    console.print('')
    console.print('[bold]Per-account (raw IB):[/bold]')
    for acct, info in result.get('per_account', {}).items():
        pc = info.get('portfolio_count', '—')
        poc = info.get('positions_count', '—')
        errs = []
        if 'portfolio_error' in info:
            errs.append(f"portfolio: {info['portfolio_error']}")
        if 'positions_error' in info:
            errs.append(f"positions: {info['positions_error']}")
        console.print(
            f'  account=[cyan]{escape(str(acct))}[/cyan]  '
            f'portfolio={escape(str(pc))}  positions={escape(str(poc))}'
            + (f'  [red]errors: {escape(str("; ".join(errs)))}[/red]' if errs else '')
        )
        for sample in info.get('portfolio_sample', []):
            console.print(
                f'     - {escape(str(sample["symbol"])):<8} {escape(str(sample["secType"])):<5} '
                f'qty={sample["position"]:>8.0f}  mv=${sample["marketValue"]:>12,.2f}  '
                f'acct=[dim]{escape(str(sample["account"]))}[/dim]'
            )
    console.print('')
    console.print(
        '[dim]If MMR cache count is 0 but an account shows non-zero '
        'portfolio/positions, the subscription event pipeline is broken '
        '(restart trader_service). If all accounts show 0 but `status` '
        'reports MarginUsed, the subscription succeeded but something is '
        'filtering — check configured ib_account matches the one IB is '
        'using.[/dim]'
    )


def _handle_scan(mmr: MMR, args: argparse.Namespace):
    # --list-locations: diagnostic for error 162. Dump every location
    # code this account can actually scan (by querying IB's own
    # reqScannerParameters). Lets users sanity-check a location before
    # guessing at the scanner subscription matrix.
    if getattr(args, 'list_locations', False):
        try:
            locs = mmr._rpc.rpc(return_type=list[dict]).scanner_locations()
        except Exception as ex:
            print_status(f'Failed to fetch scanner locations: {ex}', success=False)
            return
        if _json_mode:
            print(_json_dumps({'data': locs, 'title': 'Scanner Locations'}))
            return
        if not locs:
            console.print('[yellow]IB returned no locations — is trader_service connected?[/yellow]')
            return
        from rich.table import Table
        tbl = Table(title=f'Scanner locations available to this account ({len(locs)})')
        tbl.add_column('code', style='bold cyan', no_wrap=True)
        tbl.add_column('name')
        tbl.add_column('instruments', style='dim')
        for row in locs:
            tbl.add_row(
                _cell(row.get('code', '')), _cell(row.get('name', '')),
                _cell(', '.join(row.get('instrument_types', []))[:40]),
            )
        console.print(tbl)
        console.print(
            '\n[dim]If the location you wanted (e.g. STK.AU.ASX) is not in '
            'this list, error 162 is expected — either the code is wrong, '
            'your account lacks the scanner subscription, or you\'re on '
            'paper and the live subscription doesn\'t carry over. Use '
            '`ideas --location X --tickers SYM1 ...` to bypass the '
            'scanner API entirely.[/dim]'
        )
        return

    scan_code = args.scan_code
    if not scan_code:
        preset = args.preset or 'gainers'
        scan_code = SCAN_PRESETS.get(preset)
        if not scan_code:
            print_status(f'Unknown preset: {preset}. Available: {", ".join(SCAN_PRESETS)}', success=False)
            return

    df = mmr.scan(
        scan_code=scan_code,
        instrument=args.instrument,
        location_code=args.location,
        num_rows=args.num,
        above_price=args.above_price,
        above_volume=args.above_volume,
        market_cap_above=args.market_cap_above,
        include_all=getattr(args, 'include_all', False),
    )
    attrs = dict(getattr(df, 'attrs', {}) or {}) if df is not None else {}
    excluded = list(attrs.get('excluded') or [])
    scan_warnings = list(attrs.get('warnings') or [])
    unclassified = int(attrs.get('unclassified') or 0)
    title = f'IB Scanner: {scan_code}'

    if _json_mode:
        records = ([] if df is None or df.empty
                   else json.loads(df.to_json(orient='records', date_format='iso')))
        print(_json_dumps({
            'data': records,
            'title': title,
            'excluded': excluded,
            'unclassified': unclassified,
            'warnings': scan_warnings,
        }))
        return

    def _print_scan_notes():
        if excluded:
            parts = ', '.join(f"{e.get('symbol')} ({e.get('reason')})" for e in excluded)
            console.print(f'[yellow]Excluded {len(excluded)} non-common instrument(s): '
                          f'{escape(parts)}[/yellow] [dim](--include-all to keep)[/dim]')
        if unclassified:
            console.print(f'[dim]{unclassified} row(s) have no IB stockType (older '
                          f'trader_service or a failed lookup); only the symbol-suffix '
                          f'fallback was applied to them.[/dim]')
        for w in scan_warnings:
            console.print(f'[yellow]Warning: {escape(str(w))}[/yellow]')

    # IB returns an empty DataFrame when the scanner isn't configured for
    # the caller's account × chosen location (error 162 in the underlying
    # logs). The scan command has no ``--tickers`` fallback, so point the
    # user at the one that does. Mirrors the hint in `mmr ideas`.
    if (df is None or df.empty) and args.location and not args.location.startswith('STK.US'):
        console.print(
            '[yellow]No results.[/yellow] '
            'IB\'s scanner is usually not configured for non-US exchanges '
            f'([dim]{escape(str(args.location))}[/dim]) unless your account has explicit '
            'market-data subscriptions for them.\n'
            f'[dim]Try: [/dim][bold]ideas {escape(str(args.preset or "gainers"))} '
            f'--location {escape(str(args.location))} --tickers SYM1 SYM2 SYM3[/bold]'
        )
        _print_scan_notes()
        return

    print_df(df, title=title)
    _print_scan_notes()


def _handle_ideas(mmr: MMR, args: argparse.Namespace):
    """Scan for trading ideas using preset-based scoring."""
    import logging as _logging
    _logging.getLogger('urllib3').setLevel(_logging.WARNING)

    # --presets flag: list presets and exit
    if args.presets:
        from trader.tools.idea_scanner import list_presets
        if _json_mode:
            print_df(list_presets(), title='Idea Scanner Presets')
        else:
            df = list_presets()
            table = Table(title='Idea Scanner Presets', show_lines=True)
            table.add_column('Preset', style='bold cyan', no_wrap=True)
            table.add_column('Filters', no_wrap=True)
            table.add_column('Indicators', no_wrap=True)
            for _, row in df.iterrows():
                table.add_row(_cell(row['preset']), _cell(row['filters']), _cell(row['indicators']))
            console.print(table)
        return

    # Determine source
    if args.tickers:
        source = 'tickers'
    elif args.universe:
        source = 'universe'
    else:
        source = 'movers'

    # --detail is shortcut for --fundamentals --news + company names
    # (IB has no fundamentals: there --detail means the rest, and only
    # --fundamentals by name is refused.)
    use_fundamentals = args.fundamentals or (args.detail and not args.location)
    use_news = args.news or args.detail
    use_names = args.detail

    data_source = getattr(args, 'source', 'massive')
    # News isn't available on the TwelveData path — tell the user once up-front
    # so an empty `headline` column doesn't look like a silent bug.
    if data_source == 'twelvedata' and use_news and not args.location:
        console.print('[yellow]Note: TwelveData has no news endpoint — news columns will be empty.[/yellow]')

    # Each `mmr ideas` is a new process, and the TwelveData ETP filter starts
    # by fetching the vendor's whole US ETF list (2 to 25 s on 2026-12-09). The
    # CLI keeps it on disk for a day; the SDK by itself does not.
    from trader.tools import idea_scanner as _idea_scanner
    with _idea_scanner.etp_disk_cache(_idea_scanner.default_etp_cache_path()):
        df = mmr.scan_ideas(
            preset=args.preset,
            source=source,
            tickers=args.tickers,
            universe=args.universe,
            top_n=args.num,
            min_price=args.min_price,
            max_price=args.max_price,
            min_volume=args.min_volume,
            min_change_pct=args.min_change,
            max_change_pct=args.max_change,
            fundamentals=use_fundamentals,
            news=use_news,
            names=use_names,
            location=args.location,
            data_source=data_source,
            etp_mode=getattr(args, 'etp_mode', 'leveraged'),
        )
    etp_summary = (getattr(df, 'attrs', {}) or {}).get('etp_filter')
    incomplete = (getattr(df, 'attrs', {}) or {}).get('incomplete') or []
    looked_at = (getattr(df, 'attrs', {}) or {}).get('looked_at')

    location_label = f' [{args.location}]' if args.location else ''
    source_label = ' — TwelveData' if data_source == 'twelvedata' and not args.location else ''
    title = f'Ideas: {args.preset}{location_label}{source_label}'

    # Optional body enrichment via the local news scraper service.
    # Done before the print so JSON mode also gets the bodies. Failures
    # downgrade silently — the scan itself shouldn't fail if news is
    # down. The data is attached as new columns ``news_body`` (excerpt)
    # and ``news_url`` on the dataframe rows that got enriched.
    if getattr(args, 'news_bodies', False) and not df.empty:
        try:
            import httpx, os as _os
            url = _os.environ.get('NEWS_SERVICE_URL', 'http://127.0.0.1:8089').rstrip('/')
            with httpx.Client(timeout=5.0) as c:
                hr = c.get(f'{url}/v1/health')
            if hr.status_code != 200:
                raise RuntimeError(f'health HTTP {hr.status_code}')
            df['news_body'] = ''
            df['news_url'] = ''
            df['news_title'] = ''
            limit = max(1, int(args.news_bodies_limit))
            # Enrich top N rows only — body fetches are slow even with cache.
            top_idx = df.head(limit).index
            for idx in top_idx:
                ticker = str(df.at[idx, 'ticker'] or '')
                if not ticker:
                    continue
                try:
                    sb = _news_service_post('/v1/search', {
                        'query': f'{ticker} stock news',
                        'engine': 'google_news',
                        'max_results': 1,
                    }, timeout=20.0)
                    top = (sb.get('results') or [None])[0]
                    if not top or not top.get('url'):
                        continue
                    s = _news_service_post('/v1/scrape', {
                        'url': top['url'], 'use_cache': True, 'allow_archive_fallback': True,
                    }, timeout=60.0)
                    if not s.get('ok'):
                        continue
                    body_md = (s.get('article') or {}).get('markdown', '') or ''
                    excerpt = body_md.strip()[:400]
                    if excerpt:
                        df.at[idx, 'news_body'] = excerpt
                        df.at[idx, 'news_url'] = top['url']
                        df.at[idx, 'news_title'] = top.get('title') or ''
                except Exception:
                    continue
        except Exception as ex:
            if not _json_mode:
                console.print(
                    f'[yellow]--news-bodies skipped ({escape(str(type(ex).__name__))}: {escape(str(ex))}) — '
                    f'is the news service running? `cd ~/dev/scraper && ./docker.sh -g`. '
                    f'Scan results returned without article bodies.[/yellow]'
                )

    if _json_mode:
        records = ([] if df is None or df.empty
                   else json.loads(df.to_json(orient='records', date_format='iso')))
        payload = {'data': records, 'title': title}
        if etp_summary is not None:
            payload['etp_filter'] = etp_summary
        if incomplete:
            payload['incomplete'] = incomplete
        if looked_at is not None:
            payload['looked_at'] = looked_at
        print(_json_dumps(payload))
        return

    def _print_looked_at():
        """What became of the names, when none is left to show."""
        if not looked_at:
            return
        removed = sorted(looked_at['removed'].items(), key=lambda item: -item[1])
        names = int(looked_at['names'])
        console.print(f"[dim]{names} name(s) looked at"
                      f"{': ' if removed else ''}"
                      f"{escape(', '.join(f'{count} {why}' for why, count in removed))}[/dim]")

    def _print_etp_summary():
        if not etp_summary:
            return
        mode = etp_summary.get('mode')
        excluded = etp_summary.get('excluded') or []
        what = {'leveraged': 'leveraged/inverse ETPs', 'all': 'all ETPs'}.get(mode)
        if mode == 'none':
            console.print('[dim]ETP filter off (--include-etp)[/dim]')
        elif excluded:
            console.print(f'[yellow]ETP filter excluded {len(excluded)} ({escape(str(what))}; '
                          f'--include-etp to keep):[/yellow]')
            for e in excluded:
                console.print(f"[yellow]  {escape(str(e.get('ticker')))}: "
                              f"{escape(str(e.get('reason')))}[/yellow]")
        else:
            console.print(f'[dim]ETP filter: no {escape(str(what))} among candidates '
                          f'({escape(str(etp_summary.get("source")))})[/dim]')
        if etp_summary.get('metadata_error'):
            console.print(f"[yellow]Warning: ETP metadata unavailable — "
                          f"{escape(str(etp_summary['metadata_error']))}; only the curated "
                          f"leveraged/inverse list was applied.[/yellow]")

    by_reason: Dict[str, List[str]] = {}
    for row in incomplete:
        by_reason.setdefault(str(row['reason']), []).append(str(row['ticker']))
    for reason, names in by_reason.items():
        console.print(f"[yellow]{escape(', '.join(names))}: {escape(reason)}[/yellow]")

    if df.empty:
        _print_etp_summary()
        _print_looked_at()
        if args.location and not (looked_at and looked_at['names']):
            console.print(
                '[dim]No ideas found.[/dim]\n'
                '[dim]The IB scanner may not support this location, or your account '
                'may lack market data subscriptions for it.[/dim]\n'
                f'[dim]Try: ideas {escape(str(args.preset))} --location {escape(str(args.location))} '
                '--tickers SYM1 SYM2 SYM3[/dim]'
            )
        else:
            console.print('[dim]No ideas found[/dim]')
        return

    console.print(f'[bold]{escape(title)}[/bold]  ({len(df)} results)')
    _print_etp_summary()
    shown = {str(ticker).upper() for ticker in df['ticker']} if 'ticker' in df.columns else set()
    absent = [name for name in (args.tickers or []) if name.upper() not in shown
              and name.upper() not in {str(row['ticker']).upper() for row in incomplete}]
    if absent:
        # Named on the line and gone without a word, when others were found.
        console.print(f'[dim]Not in the list: {escape(", ".join(absent))}.[/dim]')
        _print_looked_at()
    console.print()

    for _, row in df.iterrows():
        ticker = row.get('ticker', '')
        price = row.get('price', 0) or 0
        change_pct = row.get('change_pct', 0) or 0
        change = f'{"+" if change_pct > 0 else ""}{change_pct:.2f}%' if change_pct == change_pct else 'change n/a'
        volume = row.get('volume', 0) or 0
        score = row.get('score', 0) or 0
        signal = row.get('signal', '')

        color = 'green' if change_pct >= 0 else 'red'
        sig_color = 'green' if signal == 'BUY' else 'red' if signal == 'SELL' else 'yellow'

        # Header: ticker, price, change, signal, score
        # and the listing the prices are of: a ticker is another company on
        # another exchange, and an amount is not in dollars everywhere.
        name = row.get('name', '')
        name_str = f'  [dim]{escape(str(name))}[/dim]' if name and name == name else ''
        currency = row.get('currency')
        listing = ' '.join(str(part) for part in (row.get('exchange'), currency)
                           if part and part == part)
        console.print(
            f'[bold]{escape(str(ticker))}[/bold]{name_str}  '
            f'{f"[dim]{escape(listing)}[/dim]  " if listing else ""}'
            f'{"" if currency and currency == currency and currency != "USD" else "$"}{price:,.2f}  '
            f'[{color}]{change}[/{color}]  '
            f'[{sig_color}]{escape(str(signal))}[/{sig_color}]  '
            f'[dim]score {escape(str(score))}[/dim]'
        )

        # Indicators line
        indicators = []
        gap_pct = row.get('gap_pct')
        if gap_pct is not None and gap_pct == gap_pct:
            indicators.append(f'gap {gap_pct:+.1f}%')
        rel_vol = row.get('rel_vol')
        if rel_vol is not None and rel_vol == rel_vol:
            indicators.append(f'rvol {rel_vol:.1f}x')
        avg_volume = row.get('avg_volume')
        if row.get('volume_partial') is True and avg_volume and avg_volume == avg_volume:
            indicators.insert(0, f'not the whole market yet; avg day {avg_volume:,.0f}')
        range_pct = row.get('range_pct')
        if range_pct is not None and range_pct == range_pct:
            indicators.append(f'range {range_pct:.1f}%')
        rsi = row.get('rsi')
        if rsi is not None and rsi == rsi:
            indicators.append(f'RSI {rsi:.0f}')
        for ema_col in ('ema_9', 'sma_20', 'sma_50'):
            val = row.get(ema_col)
            if val is not None and val == val:
                indicators.append(f'{ema_col.upper()} {val:.2f}')
        if indicators:
            console.print(f'[dim]vol {volume:,.0f} | {escape(str(" | ".join(indicators)))}[/dim]')
        else:
            console.print(f'[dim]vol {volume:,.0f}[/dim]')

        # Fundamentals line (if present)
        fund_parts = []
        for col, label in [('pe_ratio', 'PE'), ('debt_equity', 'D/E'), ('roe', 'ROE'),
                           ('eps', 'EPS'), ('mkt_cap', 'cap')]:
            val = row.get(col)
            if val is not None and val == val:
                if col == 'mkt_cap':
                    if val >= 1e12:
                        fund_parts.append(f'{label} ${val/1e12:.1f}T')
                    elif val >= 1e9:
                        fund_parts.append(f'{label} ${val/1e9:.1f}B')
                    elif val >= 1e6:
                        fund_parts.append(f'{label} ${val/1e6:.0f}M')
                else:
                    fund_parts.append(f'{label} {val:g}')
        if fund_parts:
            console.print(f'[dim]{escape(str(" | ".join(fund_parts)))}[/dim]')

        # News line (if present)
        headline = row.get('headline')
        if headline and headline == headline:  # not NaN
            sentiment = row.get('sentiment', '')
            sent_str = ''
            if sentiment and sentiment == sentiment:
                sent_color = 'green' if 'positive' in str(sentiment).lower() else 'red' if 'negative' in str(sentiment).lower() else 'yellow'
                sent_str = f'  [{sent_color}][{escape(str(sentiment))}][/{sent_color}]'
            console.print(f'[dim italic]{escape(str(headline))}[/dim italic]{sent_str}')

        # Article body (from --news-bodies)
        body = row.get('news_body')
        if body and body == body and str(body).strip():
            nt = str(row.get('news_title') or '').strip()
            nu = str(row.get('news_url') or '').strip()
            if nt:
                console.print(f'  [bold]{escape(nt[:100])}[/bold]')
            if nu:
                console.print(f'  [dim]{escape(str(nu))}[/dim]')
            # Render body with markup off (article markdown contains [bracketed]
            # text that rich would mis-parse — same risk as news-fetch).
            console.print('  ' + str(body), markup=False, highlight=False)

        console.print()


def _handle_stream(args: argparse.Namespace):
    """Stream live ticks from Massive.com until Ctrl+C."""
    from trader.container import Container
    from trader.listeners.massive_reactive import MassiveReactive

    container = Container.instance()
    config = container.config()

    massive_api_key = config.get('massive_api_key', '')
    if not massive_api_key:
        console.print('[red]massive_api_key not configured in trader.yaml[/red]')
        return

    massive_feed = args.feed or config.get('massive_feed', 'stocks')
    massive_delayed = args.delayed or config.get('massive_delayed', False)
    duckdb_path = config.get('duckdb_path', '')
    universe_library = config.get('universe_library', 'Universes')

    reactive = MassiveReactive(
        massive_api_key=massive_api_key,
        massive_feed=massive_feed,
        massive_delayed=massive_delayed,
        duckdb_path=duckdb_path,
        universe_library=universe_library,
    )

    # Determine data_type prefix based on feed and flags
    is_forex = massive_feed == 'forex'
    is_crypto = massive_feed == 'crypto'
    use_quotes = getattr(args, 'quotes', False)

    if use_quotes and (is_forex or is_crypto):
        data_type = 'C'  # ForexQuote
    elif args.trades and (is_forex or is_crypto):
        data_type = 'CAS'  # per-second currency aggs
    elif is_forex or is_crypto:
        data_type = 'CA'  # CurrencyAgg (1-min)
    elif args.trades:
        data_type = 'T'
    else:
        data_type = 'A'

    # resolve symbols from universe if provided
    if args.universe:
        from trader.data.universe import UniverseAccessor
        accessor = UniverseAccessor(duckdb_path, universe_library)
        universe = accessor.get(args.universe)
        if not universe.security_definitions:
            console.print(f'[red]Universe "{escape(str(args.universe))}" is empty or does not exist[/red]')
            return
        symbols = [d.symbol for d in universe.security_definitions]
    elif args.symbols:
        symbols = args.symbols
    else:
        console.print('[red]Specify symbols or --universe[/red]')
        return

    mode_label = 'quotes' if use_quotes else ('trades' if args.trades else 'aggs')
    console.print(f'[dim]Streaming {escape(str(", ".join(symbols)))} ({mode_label}, feed={escape(str(massive_feed))}, Ctrl+C to stop)...[/dim]')

    # Price format: 5 decimal places for forex, 2 for everything else
    pfmt = '.5f' if is_forex else '.2f'

    def on_agg(ticker):
        sym = ticker.contract.symbol if ticker.contract else '?'
        ccy = ticker.contract.currency if ticker.contract else ''
        label = f'{sym}/{ccy}' if is_forex and ccy else sym
        t = ticker.time.strftime('%H:%M:%S') if ticker.time else ''
        console.print(
            f'  {t}  {escape(str(label)):8s}'
            f'  O={ticker.open:{pfmt}}  H={ticker.high:{pfmt}}  L={ticker.low:{pfmt}}  C={ticker.close:{pfmt}}'
            f'  V={escape(str(ticker.volume))}'
        )

    def on_trade(ticker):
        sym = ticker.contract.symbol if ticker.contract else '?'
        t = ticker.time.strftime('%H:%M:%S.%f')[:12] if ticker.time else ''
        console.print(f'  {t}  {escape(str(sym)):6s}  last={ticker.last:{pfmt}}  size={escape(str(ticker.lastSize))}')

    def on_quote(ticker):
        sym = ticker.contract.symbol if ticker.contract else '?'
        ccy = ticker.contract.currency if ticker.contract else ''
        label = f'{sym}/{ccy}' if is_forex and ccy else sym
        t = ticker.time.strftime('%H:%M:%S.%f')[:12] if ticker.time else ''
        console.print(
            f'  {t}  {escape(str(label)):8s}'
            f'  bid={ticker.bid:{pfmt}}  ask={ticker.ask:{pfmt}}  mid={ticker.last:{pfmt}}'
        )

    if use_quotes:
        reactive.quote_subject.subscribe(on_next=on_quote)
    elif args.trades:
        reactive.trade_subject.subscribe(on_next=on_trade)
    else:
        reactive.agg_subject.subscribe(on_next=on_agg)

    reactive.start(symbols=symbols, data_type=data_type)

    try:
        while True:
            time.sleep(0.5)
    except KeyboardInterrupt:
        pass
    finally:
        reactive.stop()
        console.print('[dim]Stream stopped.[/dim]')


def _rows_to_remove(definitions, symbol: str, conid: Optional[int] = None):
    """What `universe remove NAME SYMBOL [--conid N]` takes out of one universe.

    Returns ``(rows, listings)``. ``listings`` is one stored row per distinct
    conId among the rows whose ticker equals ``symbol`` as written, in stored
    order: what the ticker names in this universe. ``rows`` is what goes (the
    objects of ``definitions`` themselves):

    * no ``conid``, one listing: every row of that conId (one instrument
      stored with two routes goes whole);
    * no ``conid``, several listings: nothing - the caller names them and
      asks for ``--conid`` (it used to remove the first, unnamed);
    * ``conid``: the rows whose ticker equals ``symbol`` AND whose conId is
      that number or its decimal text (a row `universe import` stored).

    The SYMBOL is never read as a conId, and ``conid`` never selects a row of
    another ticker. Pure: nothing is read or written.
    """
    named = [d for d in definitions if d.symbol == symbol]
    listings = []
    for d in named:
        if not any(d.conId == seen.conId for seen in listings):
            listings.append(d)
    if conid is not None:
        return [d for d in named if d.conId == conid or d.conId == str(conid)], listings
    if len(listings) != 1:
        return [], listings
    return [d for d in definitions if d.conId == listings[0].conId], listings


def _listing_words(definition) -> str:
    """One stored listing as an operator tells it from another: conId, listing
    venue, currency, security type."""
    return (f'conId {definition.conId} ({definition.primaryExchange or definition.exchange}, '
            f'{definition.currency}, {definition.secType})')


def _handle_universe(mmr: MMR, args: argparse.Namespace):
    """Manage universes (CRUD operations)."""
    import pandas as pd
    from trader.container import Container
    from trader.data.universe import Universe, UniverseAccessor

    action = getattr(args, 'uni_action', None)
    if not action:
        console.print('[yellow]Usage: universe list|show|create|delete|add|remove|import[/yellow]')
        return

    container = Container.instance()
    cfg = container.config()
    accessor = UniverseAccessor(cfg['duckdb_path'], cfg['universe_library'], report=(action == 'list'))

    if action == 'list':
        counts = accessor.list_universes_count()
        print_dict(counts, title='Universes')

    elif action == 'show':
        # The accessor answers an empty universe for a name that is not
        # stored, so a mistyped name used to read 'Universe "NAME" is empty'.
        # The stored names themselves, as for `delete` below.
        if args.name not in accessor.library.list_symbols():
            print_status(f'No universe named "{args.name}"', success=False)
            return
        universe = accessor.get(args.name)
        if not universe.security_definitions:
            console.print(f'[dim]Universe "{escape(str(args.name))}" is empty[/dim]')
            return
        rows = [{
            'conId': d.conId,
            'symbol': d.symbol,
            'secType': d.secType,
            'exchange': d.exchange,
            'primaryExchange': d.primaryExchange,
            'currency': d.currency,
            'longName': d.longName,
        } for d in universe.security_definitions]
        print_df(pd.DataFrame(rows), title=f'Universe: {args.name}')

    elif action == 'create':
        # A name that is taken is refused (the owner's decision 9; BUG-97). It
        # was written over with an empty universe and "Created": every row it
        # held was gone. Asked of the stored names, as `delete` asks.
        if args.name in accessor.library.list_symbols():
            held = len(accessor.get(args.name).security_definitions)
            print_status(f'Universe "{args.name}" already exists ({held} symbol(s)); nothing was changed. '
                         f'To start it afresh: `mmr universe delete {args.name}`, then create it', success=False)
            return
        accessor.update(Universe(args.name, []))
        console.print(f'[green]Created universe: {escape(str(args.name))}[/green]')

    elif action == 'delete':
        # Asked of the stored names themselves, not of list_universes(), which
        # hides a name beginning with an underscore: every universe that could
        # be deleted by name still can. A name no universe has is said before
        # anything is asked (it used to be confirmed and answered 'Deleted
        # universe: NAME', with nothing deleted).
        if args.name not in accessor.library.list_symbols():
            print_status(f'No universe named "{args.name}"; nothing deleted', success=False)
            return
        confirm = input(f'Delete universe "{args.name}"? [y/N] ')
        if confirm.lower() != 'y':
            console.print('[dim]Cancelled[/dim]')
            return
        accessor.delete(args.name)
        console.print(f'[green]Deleted universe: {escape(str(args.name))}[/green]')

    elif action == 'add':
        # Accept --exchange/--currency/--sectype so non-US symbols resolve
        # to the right listing. Without these, resolve() defaults to USD
        # SMART for STK, which silently picks an ADR or matches nothing
        # for ASX/SEHK/TSE tickers (the historical bug).
        exchange = getattr(args, 'exchange', '') or ''
        currency = getattr(args, 'currency', '') or ''
        sec_type = getattr(args, 'sectype', 'STK') or 'STK'
        if exchange and not currency:
            console.print(
                f'[yellow]Warning: --exchange {escape(str(exchange))} given without --currency. '
                f'For ASX use --currency AUD, SEHK → HKD, TSE → JPY, etc.[/yellow]'
            )
        for symbol in args.symbols:
            try:
                defs = mmr.resolve(
                    symbol, sec_type=sec_type,
                    exchange=exchange, currency=currency,
                )
                if not defs:
                    hint = ''
                    if not exchange:
                        hint = (' (try --exchange ASX --currency AUD '
                                'if this is an Australian listing)')
                    console.print(f'[yellow]Could not resolve: {escape(str(symbol))}{hint}[/yellow]')
                    continue
                accessor.insert(args.name, defs[0])
                console.print(
                    f'[green]Added {escape(str(defs[0].symbol))} '
                    f'(conId={escape(str(defs[0].conId))}, exchange={escape(str(defs[0].primaryExchange or defs[0].exchange))}) '
                    f'to {escape(str(args.name))}[/green]'
                )
            except ConnectionError:
                console.print('[red]Cannot resolve symbols: trader_service not connected[/red]')
                return
            except Exception as e:
                console.print(f'[red]Error resolving {escape(str(symbol))}: {escape(str(e))}[/red]')

    elif action == 'remove':
        # As for `show` and `delete`: the accessor answers an empty universe
        # for a name that is not stored, so `universe remove nope BHP` read
        # 'Universe "nope" is empty' - in yellow, exit status 0, and nothing
        # on standard output under --json (found 2026-12-21). Nothing was
        # removed in any of these three cases: each is a failure (the two
        # sentences that were right keep their words).
        if args.name not in accessor.library.list_symbols():
            print_status(f'No universe named "{args.name}"; nothing removed', success=False)
            return
        universe = accessor.get(args.name)
        if not universe.security_definitions:
            print_status(f'Universe "{args.name}" is empty', success=False)
            return
        conid = getattr(args, 'conid', None)
        rows, listings = _rows_to_remove(universe.security_definitions, args.symbol, conid)
        if conid is None and not listings:
            print_status(f'Symbol "{args.symbol}" not found in {args.name}', success=False)
            return
        if not rows:
            # Nothing is written: either the ticker names several listings
            # in this universe and none was chosen, or --conid named no row
            # of that ticker.
            named = '; '.join(_listing_words(d) for d in listings)
            if conid is None:
                print_status(
                    f'"{args.symbol}" names {len(listings)} listings in {args.name}: {named}. '
                    f'Nothing removed: repeat the command with --conid N for the one to remove',
                    success=False)
            else:
                print_status(
                    f'No row of "{args.symbol}" with conId {conid} in {args.name}; nothing removed'
                    + (f'. "{args.symbol}" is stored there as: {named}' if listings else ''),
                    success=False)
            return
        going = {id(d) for d in rows}
        universe.security_definitions = [
            d for d in universe.security_definitions if id(d) not in going
        ]
        accessor.update(universe)
        if conid is None:
            console.print(f'[green]Removed {escape(str(args.symbol))} from {escape(str(args.name))}[/green]')
        else:
            console.print(f'[green]Removed {escape(str(args.symbol))} (conId {escape(str(conid))}) from {escape(str(args.name))}[/green]')

    elif action == 'import':
        csv_path = Path(args.csv_file).expanduser()
        if not csv_path.exists():
            console.print(f'[red]File not found: {escape(str(csv_path))}[/red]')
            return
        csv_content = csv_path.read_text()
        count = accessor.update_from_csv_str(args.name, csv_content)
        console.print(f'[green]Imported {escape(str(count))} symbols into {escape(str(args.name))}[/green]')
        # Stored all the same (what an import may store is not decided yet),
        # and said: such a row names no instrument, and nothing can use it.
        import csv
        unnamed = [str(row.get('symbol') or '?') for row in csv.DictReader(csv_content.splitlines())
                   if not str(row.get('conId') or '').strip().isdecimal()]
        if unnamed:
            _print_words(f'{len(unnamed)} of them state no conId (column `conId`, written like that) and name no '
                         f'instrument: {", ".join(unnamed[:10])}{", ..." if len(unnamed) > 10 else ""}. Take each out '
                         f'with `mmr universe remove {args.name} SYMBOL` and let IB resolve it: '
                         f'`mmr universe add {args.name} SYMBOL --currency USD`', 'yellow')

    else:
        console.print(f'[yellow]Unknown universe action: {escape(str(action))}[/yellow]')


def _handle_watch_dashboard(args: argparse.Namespace):
    """Refreshing-table dashboard for arbitrary tickers, fed by either
    the Massive.com (Polygon) WebSocket or the TwelveData WebSocket.
    Bypasses IB entirely — no trader_service required, no market-data
    lock to compete with.

    Source is selected via ``args.source`` ('massive' default, 'twelvedata').
    TwelveData WebSocket access requires a TD Pro plan or higher.
    """
    from threading import Lock
    from trader.container import Container

    container = Container.instance()
    config = container.config()

    source = getattr(args, 'source', 'massive') or 'massive'

    # Resolve symbols (positional or --universe) — same logic for both sources
    duckdb_path = config.get('duckdb_path', '')
    universe_library = config.get('universe_library', 'Universes')

    if args.universe:
        from trader.data.universe import UniverseAccessor
        accessor = UniverseAccessor(duckdb_path, universe_library)
        universe = accessor.get(args.universe)
        if not universe.security_definitions:
            console.print(f'[red]Universe "{escape(str(args.universe))}" is empty or does not exist[/red]')
            return
        symbols = [d.symbol for d in universe.security_definitions]
    elif args.symbols:
        symbols = args.symbols
    else:
        console.print('[red]Specify symbols or --universe[/red]')
        return

    feed = args.feed or config.get('massive_feed', 'stocks')
    delayed = args.delayed or config.get('massive_delayed', False)

    is_forex = feed == 'forex'
    is_crypto = feed == 'crypto'
    use_quotes = bool(getattr(args, 'quotes', False))
    use_trades = bool(getattr(args, 'trades', False))

    # Build the reactive provider + per-source data_type code
    if source == 'twelvedata':
        from trader.listeners.twelvedata_reactive import TwelveDataReactive

        td_api_key = config.get('twelvedata_api_key', '')
        if not td_api_key:
            import os as _os
            td_api_key = _os.getenv('TWELVEDATA_API_KEY', '')
        if not td_api_key:
            console.print(
                '[red]twelvedata_api_key not configured (set in trader.yaml '
                'or the TWELVEDATA_API_KEY env var)[/red]'
            )
            return

        if use_trades:
            console.print(
                '[yellow]--trades has no effect on TwelveData (no per-trade stream); '
                'falling back to price events.[/yellow]'
            )
            use_trades = False

        reactive = TwelveDataReactive(
            twelvedata_api_key=td_api_key,
            duckdb_path=duckdb_path,
            universe_library=universe_library,
        )
        data_type = 'A'  # ignored by TD, kept for surface parity

    else:  # massive
        from trader.listeners.massive_reactive import MassiveReactive

        massive_api_key = config.get('massive_api_key', '')
        if not massive_api_key:
            console.print('[red]massive_api_key not configured in trader.yaml[/red]')
            return

        reactive = MassiveReactive(
            massive_api_key=massive_api_key,
            massive_feed=feed,
            massive_delayed=delayed,
            duckdb_path=duckdb_path,
            universe_library=universe_library,
        )

        if use_quotes and (is_forex or is_crypto):
            data_type = 'C'   # ForexQuote / CryptoQuote
        elif use_trades and (is_forex or is_crypto):
            data_type = 'CAS'  # per-second currency aggs
        elif is_forex or is_crypto:
            data_type = 'CA'  # 1-min aggs
        elif use_trades:
            data_type = 'T'   # per-trade
        else:
            data_type = 'A'   # 1-min aggs

    pfmt = '.5f' if is_forex else '.2f'
    mode_label = 'quotes' if use_quotes else ('trades' if use_trades else 'aggs')
    delay_label = ' [yellow](delayed)[/yellow]' if (source == 'massive' and delayed) else ''
    source_label = 'Massive' if source == 'massive' else 'TwelveData'

    # Fetch prior-session close once at startup so Δ% can be computed
    # against the conventional baseline (today vs prior session) instead
    # of the current 1-min bar's open. Stocks only — forex/crypto are
    # 24h markets where "prev close" is ill-defined; we fall back to
    # bar-open Δ% for those.
    prev_close: dict[str, float] = {}
    if not (is_forex or is_crypto):
        if source == 'massive':
            try:
                from massive import RESTClient
                _rest = RESTClient(api_key=massive_api_key)
                snaps = list(_rest.get_snapshot_all(
                    market_type='stocks', tickers=symbols,
                ))
                for s in snaps:
                    t = (getattr(s, 'ticker', None) or '').upper()
                    pd_ = getattr(s, 'prev_day', None)
                    if t and pd_ is not None:
                        c = getattr(pd_, 'close', None)
                        if c:
                            prev_close[t] = float(c)
            except Exception as e:
                console.print(
                    f'[yellow]Could not fetch prior closes for Δ% baseline '
                    f'({escape(str(type(e).__name__))}: {escape(str(e))}). Falling back to bar-open Δ%.[/yellow]'
                )
        else:  # twelvedata — pull previous_close from TD /quote per symbol (cheap, ~1 credit each)
            try:
                from twelvedata import TDClient
                _td = TDClient(apikey=td_api_key)
                # TD /quote accepts comma-joined symbols; one call covers the whole watchlist
                joined = ','.join(s.upper() for s in symbols[:120])
                payload = _td.quote(symbol=joined).as_json()
                if isinstance(payload, dict) and 'symbol' in payload and len(symbols) == 1:
                    payload = {payload.get('symbol', symbols[0].upper()): payload}
                if isinstance(payload, dict):
                    for sym in symbols:
                        p = payload.get(sym.upper()) or payload.get(sym) or {}
                        pc = p.get('previous_close')
                        if pc not in (None, ''):
                            try:
                                prev_close[sym.upper()] = float(pc)
                            except (TypeError, ValueError):
                                pass
            except Exception as e:
                console.print(
                    f'[yellow]Could not fetch prior closes for Δ% baseline '
                    f'({escape(str(type(e).__name__))}: {escape(str(e))}). Falling back to bar-open Δ%.[/yellow]'
                )

    # Per-symbol state, written by reactive callbacks (different threads),
    # read by the render loop. Lock keeps reads coherent.
    state: dict[str, dict] = {sym: {'symbol': sym} for sym in symbols}
    state_lock = Lock()
    update_count = 0

    def on_agg(ticker):
        nonlocal update_count
        sym = ticker.contract.symbol if ticker.contract else None
        if not sym:
            return
        with state_lock:
            entry = state.setdefault(sym, {'symbol': sym})
            entry['time'] = ticker.time
            entry['open'] = ticker.open
            entry['high'] = ticker.high
            entry['low'] = ticker.low
            entry['close'] = ticker.close
            entry['last'] = ticker.last if ticker.last == ticker.last else ticker.close
            entry['volume'] = ticker.volume
            update_count += 1

    def on_trade(ticker):
        nonlocal update_count
        sym = ticker.contract.symbol if ticker.contract else None
        if not sym:
            return
        with state_lock:
            entry = state.setdefault(sym, {'symbol': sym})
            entry['time'] = ticker.time
            entry['last'] = ticker.last
            entry['last_size'] = ticker.lastSize
            update_count += 1

    def on_quote(ticker):
        nonlocal update_count
        sym = ticker.contract.symbol if ticker.contract else None
        if not sym:
            return
        with state_lock:
            entry = state.setdefault(sym, {'symbol': sym})
            entry['time'] = ticker.time
            entry['bid'] = ticker.bid
            entry['ask'] = ticker.ask
            entry['last'] = ticker.last  # mid
            if ticker.contract and ticker.contract.currency:
                entry['ccy'] = ticker.contract.currency
            update_count += 1

    if use_quotes:
        reactive.quote_subject.subscribe(on_next=on_quote)
    elif use_trades:
        reactive.trade_subject.subscribe(on_next=on_trade)
    else:
        reactive.agg_subject.subscribe(on_next=on_agg)

    def _fmt_price(v):
        if v is None:
            return '[dim]–[/dim]'
        try:
            fv = float(v)
            if fv != fv:  # NaN
                return '[dim]–[/dim]'
            return format(fv, pfmt)
        except (TypeError, ValueError):
            return str(v)

    def _fmt_volume(v):
        if v is None:
            return '[dim]–[/dim]'
        try:
            v = float(v)
            if v != v:
                return '[dim]–[/dim]'
        except (TypeError, ValueError):
            return str(v)
        if v >= 1_000_000:
            return f'{v / 1_000_000:.2f}M'
        if v >= 1_000:
            return f'{v / 1_000:.1f}K'
        return f'{v:.0f}'

    def _fmt_time(t):
        if not t:
            return '[dim]–[/dim]'
        try:
            return t.strftime('%H:%M:%S')
        except AttributeError:
            return str(t)

    def _build_table() -> Table:
        with state_lock:
            snap = {sym: dict(state[sym]) for sym in state}
            count = update_count

        title = (
            f'Watch · {source_label} · {mode_label} · feed={feed}{delay_label} · '
            f'{len(symbols)} symbol{"s" if len(symbols) != 1 else ""} · '
            f'{count} update{"s" if count != 1 else ""}'
        )

        if use_quotes:
            tbl = Table(title=title, expand=False)
            tbl.add_column('Time', style='dim')
            tbl.add_column('Pair' if (is_forex or is_crypto) else 'Symbol', style='cyan bold')
            tbl.add_column('Bid', justify='right')
            tbl.add_column('Ask', justify='right')
            tbl.add_column('Mid', justify='right')
            tbl.add_column('Spread', justify='right', style='dim')
            for sym in symbols:
                e = snap.get(sym, {'symbol': sym})
                bid = e.get('bid'); ask = e.get('ask'); mid = e.get('last')
                ccy = e.get('ccy', '')
                label = f'{sym}/{ccy}' if (is_forex or is_crypto) and ccy else sym
                spread = ''
                try:
                    if bid is not None and ask is not None:
                        spread = format(float(ask) - float(bid), pfmt)
                except (TypeError, ValueError):
                    pass
                tbl.add_row(_fmt_time(e.get('time')), _cell(label),
                            _fmt_price(bid), _fmt_price(ask),
                            _fmt_price(mid), _cell(spread))
            return tbl

        if use_trades:
            tbl = Table(title=title, expand=False)
            tbl.add_column('Time', style='dim')
            tbl.add_column('Symbol', style='cyan bold')
            tbl.add_column('Last', justify='right')
            tbl.add_column('Size', justify='right', style='dim')
            for sym in symbols:
                e = snap.get(sym, {'symbol': sym})
                tbl.add_row(_fmt_time(e.get('time')), _cell(sym),
                            _fmt_price(e.get('last')),
                            _fmt_volume(e.get('last_size')))
            return tbl

        baseline_label = 'Δ%' if prev_close else 'Δ%(bar)'
        tbl = Table(title=title, expand=False)
        tbl.add_column('Time', style='dim')
        tbl.add_column('Symbol', style='cyan bold')
        tbl.add_column('Last', justify='right')
        tbl.add_column(baseline_label, justify='right')
        tbl.add_column('PrevC' if prev_close else 'Open', justify='right', style='dim')
        tbl.add_column('High', justify='right', style='dim')
        tbl.add_column('Low', justify='right', style='dim')
        tbl.add_column('Volume', justify='right', style='dim')
        for sym in symbols:
            e = snap.get(sym, {'symbol': sym})
            o = e.get('open'); c = e.get('close'); last = e.get('last') or c
            base = prev_close.get(sym.upper())
            if base is None:
                base = o
            pct_str = '[dim]–[/dim]'
            try:
                if base is not None and last is not None and float(base) != 0:
                    pct = (float(last) - float(base)) / float(base) * 100
                    color = 'green' if pct > 0 else ('red' if pct < 0 else 'white')
                    pct_str = f'[{color}]{pct:+.2f}%[/{color}]'
            except (TypeError, ValueError):
                pass
            baseline_cell = _fmt_price(base) if prev_close else _fmt_price(o)
            tbl.add_row(
                _fmt_time(e.get('time')), _cell(sym),
                _fmt_price(last), pct_str,
                baseline_cell, _fmt_price(e.get('high')), _fmt_price(e.get('low')),
                _fmt_volume(e.get('volume')),
            )
        return tbl

    console.print(
        f'[dim]Watching {escape(str(", ".join(symbols)))} via {source_label} ({mode_label}, '
        f'feed={escape(str(feed))}, Ctrl+C to stop)...[/dim]'
    )

    try:
        reactive.start(symbols=symbols, data_type=data_type)
    except Exception as ex:
        console.print(f'[red]Failed to start {source_label} stream: {escape(str(ex))}[/red]')
        if source == 'twelvedata':
            console.print(
                '[yellow]Hint: TwelveData WebSocket access requires a Pro plan or higher.[/yellow]'
            )
        return

    try:
        with Live(console=console, refresh_per_second=4, screen=False) as live:
            while True:
                live.update(_build_table())
                time.sleep(0.25)
    except KeyboardInterrupt:
        pass
    finally:
        reactive.stop()
        console.print('[dim]Stopped watching.[/dim]')


def _handle_watch(mmr: MMR, args: argparse.Namespace | None = None):
    """Live-updating portfolio cards, OR — when symbols/--universe supplied —
    a refreshing dashboard table fed by either Massive (Polygon WebSocket,
    default) or TwelveData WebSocket. Dashboard mode bypasses IB entirely
    (no market-data lock to compete with) and requires only the streaming
    provider's API key (``massive_api_key`` or ``twelvedata_api_key``).
    Pick a source with ``--source {massive,twelvedata}``.
    """
    # Branch: ticker/universe dashboard
    if args is not None and (getattr(args, 'symbols', None) or getattr(args, 'universe', None)):
        _handle_watch_dashboard(args)
        return

    console.print('[dim]Watching portfolio (Ctrl+C to stop)...[/dim]')

    try:
        with Live(console=console, refresh_per_second=2) as live:
            while True:
                try:
                    df = mmr.portfolio()
                except Exception:
                    time.sleep(1)
                    continue

                if not df.empty:
                    # Filter out closed positions (qty=0) that IB still reports in-session
                    if 'position' in df.columns:
                        df = df[df['position'] != 0].reset_index(drop=True)
                    if 'avgCost' in df.columns and 'mktPrice' in df.columns:
                        df['%'] = _position_return_pct(df)
                    df.insert(0, '#', range(1, len(df) + 1))

                # Fetch account summary for footer
                account_summary = None
                try:
                    from trader.messaging.clientserver import consume
                    acct_vals = consume(mmr._rpc.rpc(return_type=dict).get_account_values())
                    if acct_vals:
                        account_summary = {}
                        for key, display in (('TotalCashValue', 'cash'), ('AvailableFunds', 'available'), ('NetLiquidation', 'net_liq')):
                            entry = acct_vals.get(key)
                            if entry:
                                account_summary[display] = f"{_price_unit(entry.get('currency'))}{float(entry['value']):,.2f}"
                except Exception:
                    pass

                live.update(_build_portfolio_cards(df, title='Portfolio (live)', account_summary=account_summary,
                                                   notes=_return_notes(df)))
                time.sleep(1)
    except KeyboardInterrupt:
        pass
    console.print('[dim]Stopped watching.[/dim]')


# ------------------------------------------------------------------
# REPL
# ------------------------------------------------------------------

def _build_completer(parser: argparse.ArgumentParser):
    """Build a prompt_toolkit completer from the argparse parser."""
    from prompt_toolkit.completion import Completer, Completion

    # Extract top-level commands and their subcommands + flags
    commands = {}  # command -> {subcommands: [...], flags: [...]}
    for action in parser._subparsers._group_actions:
        for name, subparser in action.choices.items():
            entry = {'flags': [], 'subcommands': []}
            for sub_action in subparser._actions:
                if isinstance(sub_action, argparse._SubParsersAction):
                    entry['subcommands'] = list(sub_action.choices.keys())
                elif sub_action.option_strings:
                    entry['flags'].extend(sub_action.option_strings)
            commands[name] = entry

    # Global flags
    global_flags = []
    for action in parser._actions:
        if action.option_strings:
            global_flags.extend(action.option_strings)

    class MMRCompleter(Completer):
        def get_completions(self, document, complete_event):
            text = document.text_before_cursor
            words = text.split()
            word = document.get_word_before_cursor(WORD=True)

            if not words or (len(words) == 1 and not text.endswith(' ')):
                # Completing the command itself
                for cmd in sorted(commands.keys()):
                    if cmd.startswith(word):
                        yield Completion(cmd, start_position=-len(word))
                for flag in global_flags:
                    if flag.startswith(word):
                        yield Completion(flag, start_position=-len(word))
            elif len(words) >= 1:
                cmd = words[0]
                entry = commands.get(cmd, {})
                subs = entry.get('subcommands', [])
                flags = entry.get('flags', [])

                if len(words) == 1 and text.endswith(' '):
                    # Just typed command + space — show subcommands first, then flags
                    for sub in sorted(subs):
                        yield Completion(sub)
                    for flag in sorted(flags):
                        yield Completion(flag)
                elif len(words) == 2 and not text.endswith(' ') and subs:
                    # Completing subcommand
                    for sub in sorted(subs):
                        if sub.startswith(word):
                            yield Completion(sub, start_position=-len(word))
                    for flag in sorted(flags):
                        if flag.startswith(word):
                            yield Completion(flag, start_position=-len(word))
                else:
                    # Completing flags
                    if word.startswith('-'):
                        for flag in sorted(flags):
                            if flag.startswith(word):
                                yield Completion(flag, start_position=-len(word))

    return MMRCompleter()


# The REPL prompt says which account the commands typed at it will act on.
# Live is the one that must not be missed: white on red.
_REPL_MODE_STYLE = {
    'paper': 'bold fg:ansicyan',
    'live': 'bold fg:ansiwhite bg:ansired',
}
_REPL_OFFLINE_STYLE = 'fg:ansiyellow'
# How long an answer about the service's mode is believed before the next
# prompt asks again.
REPL_MODE_TTL_S = 10.0


def repl_prompt_fragments(mode: Optional[str], vi_tag: Optional[tuple] = None,
                          link: Optional[tuple] = None) -> list:
    """The REPL prompt as prompt_toolkit fragments: ``[paper] mmr> ``.

    ``mode`` is what the connected trader_service reports (``MMR.trading_mode``):
    'paper', 'live', or None when it cannot be asked - shown as ``[offline]``,
    never as a guess from local configuration. ``link`` is ``(text, style)``
    when that service's link to IB is not healthy (``[paper] [IB DOWN 12m]
    mmr> ``) and None otherwise: a healthy link adds nothing. ``vi_tag`` is
    ``(style, letter)`` for the vi input mode, or None in emacs mode.
    """
    label = mode if mode in _REPL_MODE_STYLE else 'offline'
    fragments = [(_REPL_MODE_STYLE.get(label, _REPL_OFFLINE_STYLE), f'[{label}]'), ('', ' ')]
    if link is not None and label != 'offline':
        text, style = link
        fragments += [(style, f'[{text}]'), ('', ' ')]
    if vi_tag is not None:
        style, letter = vi_tag
        fragments += [(style, f'[{letter}]'), ('', ' ')]
    fragments.append(('', 'mmr> '))
    return fragments


_REPL_LINK_DOWN_STYLE = 'bold fg:ansiwhite bg:ansired'
_REPL_LINK_DEGRADED_STYLE = 'fg:ansiyellow'


def _short_duration(seconds: Any) -> str:
    """``45s``, ``12m``, ``2h05m`` - '' for anything that is not a duration."""
    try:
        whole = int(float(seconds))
    except (TypeError, ValueError, OverflowError):
        return ''
    if whole < 0:
        return ''
    if whole < 60:
        return f'{whole}s'
    if whole < 3600:
        return f'{whole // 60}m'
    return f'{whole // 3600}h{(whole % 3600) // 60:02d}m'


class LinkWarning(NamedTuple):
    """Why the service's link to IB is not healthy, as the prompt shows it."""
    kind: str                   # 'down' | 'silent' | 'farms': what an outage is timed by
    label: str                  # 'IB DOWN', 'IB SILENT', 'farms down: 5'
    lasted_s: Optional[float]   # how long, when the SERVICE says so; None when it does not
    style: str


def ib_link_warning(status: Any) -> Optional[LinkWarning]:
    """The warning for a trader_service status dict (``MMR.link_status``), or None.

    Read strictly: a flag counts only when it is the boolean False, so a
    field an older service does not send, or one that is still None (no
    probe has completed yet), is never a warning. No status at all is None
    too: the prompt already says ``[offline]`` then.

      IB DOWN         the gateway socket is gone, or the gateway reports its
                      IBKR session lost (IB 1100): no data, no order routing
      IB SILENT       the socket is up and IB has stopped answering
      farms down: N   the gateway reports N data farms broken. One is routine;
                      all of them is the gateway cut off from IBKR, which no
                      other flag shows until the network returns
    """
    if not isinstance(status, dict):
        return None
    if status.get('ib_connected') is False or status.get('ib_upstream_connected') is False:
        return LinkWarning('down', 'IB DOWN', _seconds(status.get('ib_upstream_down_s')), _REPL_LINK_DOWN_STYLE)
    if status.get('ib_answering') is False:
        return LinkWarning('silent', 'IB SILENT', _seconds(status.get('ib_silent_s')), _REPL_LINK_DOWN_STYLE)
    farms = status.get('ib_farms_down')
    if isinstance(farms, (list, tuple)) and len(farms) > 0:
        return LinkWarning('farms', f'farms down: {len(farms)}', None, _REPL_LINK_DEGRADED_STYLE)
    return None


def _seconds(value: Any) -> Optional[float]:
    """A finite, non-negative number of seconds, or None."""
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    return float(value) if value == value and 0 <= value < float('inf') else None


class ReplLink:
    """The service's IB link as the REPL last saw it, asked at most every ``ttl`` seconds.

    Like :class:`ReplMode`: :meth:`current` does no I/O (it is called on every
    redraw), :meth:`refresh` asks when the last answer is stale and never
    raises. An outage is shown with how long it has lasted: the service's own
    figure when it gives one (``[IB SILENT 95s]``), otherwise how long THIS
    REPL has been seeing it, marked ``+`` because that is a lower bound
    (``[IB DOWN 3m+]``). Broken farms carry no duration.
    """

    def __init__(self, ask, ttl: float = 10.0, clock=time.monotonic):
        self._ask = ask
        self._ttl = ttl
        self._clock = clock
        self._warning: Optional[LinkWarning] = None
        self._asked_at: Optional[float] = None
        self._seen_since: Optional[float] = None

    def current(self) -> Optional[tuple]:
        """``(text, style)`` to draw, or None when the link is healthy or unknown."""
        warning = self._warning
        if warning is None:
            return None
        text = warning.label
        if warning.kind != 'farms':
            if warning.lasted_s is not None:
                text = f'{text} {_short_duration(warning.lasted_s)}'
            elif self._seen_since is not None:
                text = f'{text} {_short_duration(self._clock() - self._seen_since)}+'
        return (text, warning.style)

    def clear(self) -> None:
        """Forget the link: the service cannot be asked (the prompt says ``[offline]``)."""
        self._warning = None
        self._seen_since = None
        self._asked_at = None

    def refresh(self, force: bool = False) -> Optional[tuple]:
        now = self._clock()
        if force or self._asked_at is None or now - self._asked_at >= self._ttl:
            try:
                warning = ib_link_warning(self._ask())
            except Exception:
                warning = None
            before = self._warning.kind if self._warning else None
            after = warning.kind if warning else None
            if after != before:
                self._seen_since = now if after else None
            self._warning = warning
            self._asked_at = now
        return self.current()


class ReplMode:
    """Which service the REPL is talking to, asked at most every ``ttl`` seconds.

    prompt_toolkit calls the prompt function on every redraw (each key
    press), so that function reads :meth:`current` - no I/O. :meth:`refresh`
    is called once before each prompt and asks the service only when the
    last answer is older than ``ttl``. It never raises: a service that cannot
    be asked is ``None`` (shown as ``[offline]``), and the next refresh asks
    again.
    """

    def __init__(self, ask, ttl: float = 10.0, clock=time.monotonic):
        self._ask = ask
        self._ttl = ttl
        self._clock = clock
        self._mode: Optional[str] = None
        self._asked_at: Optional[float] = None

    def current(self) -> Optional[str]:
        return self._mode

    def refresh(self, force: bool = False) -> Optional[str]:
        now = self._clock()
        if force or self._asked_at is None or now - self._asked_at >= self._ttl:
            try:
                answer = self._ask()
            except Exception:
                answer = None
            self._mode = answer if answer in _REPL_MODE_STYLE else None
            self._asked_at = now
        return self._mode


def _vi_input_tag(input_mode: Any) -> tuple:
    """``(style, letter)`` for a vi input mode: I insert, R replace, N otherwise."""
    name = input_mode.value if hasattr(input_mode, 'value') else str(input_mode)
    if 'INSERT' in name.upper():
        return ('fg:ansigreen', 'I')
    if 'REPLACE' in name.upper():
        return ('fg:ansired', 'R')
    return ('fg:ansiyellow', 'N')


def repl_prompt(service_mode: ReplMode, vi_enabled: bool, get_app: Any = None,
                service_link: Optional[ReplLink] = None) -> list:
    """What the REPL draws before the cursor. Called on every redraw: no I/O."""
    link = service_link.current() if service_link is not None else None
    if not vi_enabled:
        return repl_prompt_fragments(service_mode.current(), link=link)
    try:
        if get_app is None:
            from prompt_toolkit.application import get_app
        vi_tag = _vi_input_tag(get_app().vi_state.input_mode)
    except Exception:
        vi_tag = ('fg:ansigreen', 'I')
    return repl_prompt_fragments(service_mode.current(), vi_tag, link=link)


def lines_typed(text: str) -> List[str]:
    """The commands in what was typed or pasted, one per line, as a shell reads
    them: a line that ends in a backslash goes on in the next, a quote may span
    lines, and `# ...` after a space or at the start of a line is a comment (`#5`
    after a command is a word). Pasted lines were joined into ONE command, which
    was refused, or took the next line's words for its own."""
    commands, held, quote, i = [], '', '', 0
    while i < len(text):
        ch, following = text[i], text[i + 1:i + 2]
        if ch == '\\' and quote != "'":
            held += '' if following == '\n' else ch + following
            i += 2
            continue
        if quote:
            quote = '' if ch == quote else quote
        elif ch in '"\'':
            quote = ch
        elif ch == '\n':
            commands.append(held)
            held, ch = '', ''
        elif ch == '#' and (not held.strip() or (held[-1].isspace() and not following.strip())):
            end = text.find('\n', i)
            i = len(text) if end < 0 else end
            continue
        held += ch
        i += 1
    return [command.strip() for command in (*commands, held) if command.strip()]


def _say_interrupted(capability: Optional[str]) -> None:
    """What Ctrl+C did to the command that was running. Leaning on the keys
    interrupts this line too, and that ends nothing either."""
    from trader.cli_front import INTERRUPTED, INTERRUPTED_ORDER
    may_have_acted = capability in (_CAP_REDUCE, _CAP_OPERATOR, _CAP_APPROVE)
    for _ in range(3):
        try:
            _print_words(INTERRUPTED + (f' {INTERRUPTED_ORDER}' if may_have_acted else ''), 'yellow')
            return
        except KeyboardInterrupt:
            continue


def _run_line(mmr: MMR, parser: argparse.ArgumentParser, text: str) -> Tuple[bool, str]:
    """Run one typed line: (go on with the session?, why it failed - '' when it
    did not). Whatever the command does, the session goes on."""
    global _exit_code, _container_status
    failed = 'That line failed'
    try:
        tokens = shlex.split(text)
    except ValueError:
        console.print('[red]Invalid input: a quote is not closed[/red]')
        return True, failed
    if len(tokens) > 1 and tokens[0] == 'mmr':
        tokens = tokens[1:]             # typed as in a shell, and as the documents write it

    try:
        args = parser.parse_args(tokens)
    except SystemExit as refused:
        # argparse calls sys.exit on parse errors; catch it in REPL
        return True, failed if refused.code else ''

    failed_before, _exit_code, _container_status = _exit_code, 0, 0
    try:
        go_on = _dispatch_repl(mmr, args, tokens)
        return go_on, failed if _exit_code or _container_status else ''
    except KeyboardInterrupt:
        # Ctrl+C ends the command, not the session: it closed the REPL with
        # a traceback, in the middle of whatever was being looked at.
        _say_interrupted(_capability_of(args.command, args))
        return True, 'Interrupted'
    except SystemExit:
        return True, failed             # a command that ends a shell's process; it has said why
    except Exception as error:
        # A command that raised where the dispatcher has no guard of its
        # own (the link check before the command; a report the console
        # could not print) used to end the whole session. It is reported
        # - as text, by a print that cannot fail on what the text holds -
        # and the prompt comes back: the next command typed is a new
        # request, not a retry of this one.
        _print_words(f'{type(error).__name__}: {error}', 'red')
        _print_words('The command above ended in an error and may not have completed: check its '
                     'effect (`orders`, `portfolio`) before repeating it.', 'yellow')
        return True, failed
    finally:
        _exit_code = failed_before or _exit_code


def _commands_are_piped() -> bool:
    """Do the commands come from a file or another program? Not when the prompt
    was given an input of its own."""
    from prompt_toolkit.application import get_app_session
    return (sys.stdin is not None and not sys.stdin.isatty()
            and getattr(get_app_session(), '_input', None) is None)


def run_piped(mmr: MMR, stream) -> None:
    """`mmr < commands.txt`: a command per line, as the REPL takes them, and only
    what they answer. The lines went through the prompt, which drew itself around
    every one, and the status was 0 whatever had failed. A line that fails does
    not hold back the ones after it - one of them may be an exit - and is the
    status at the end."""
    global _interactive
    _interactive = True                 # `close 1` means the row of the list printed above it
    parser = build_parser()
    print(f'connected to: {mmr.trading_mode() or "no trader_service"}', file=sys.stderr)
    held = ''
    for line in iter(stream.readline, ''):
        held += line
        if held.rstrip('\r\n').endswith('\\'):
            continue
        commands, held = lines_typed(held.replace('\r\n', '\n')), ''
        for command in commands:
            go_on, why = _run_line(mmr, parser, command)
            if why == 'Interrupted':
                raise KeyboardInterrupt
            if why:
                _set_exit_code(1)
            if not go_on:
                return


def _sdk_or_exit(as_json: bool) -> MMR:
    """The SDK, or one sentence and status 1 when trader.yaml cannot be used: the
    sentence came at the end of a stack trace."""
    from yaml import YAMLError
    try:
        return MMR()
    except (OSError, ValueError, YAMLError) as ex:
        said = f'MMR cannot start: {ex}'
        if as_json:
            print(_json_dumps({'success': False, 'message': said}))
        else:
            print(said, file=sys.stderr)
        sys.exit(1)


def repl(mmr: MMR):
    """Interactive REPL with prompt_toolkit."""
    global _interactive
    if _commands_are_piped():
        run_piped(mmr, sys.stdin)
        return
    _interactive = True
    from prompt_toolkit import PromptSession
    from prompt_toolkit.auto_suggest import AutoSuggestFromHistory
    from prompt_toolkit.enums import EditingMode
    from prompt_toolkit.history import FileHistory
    from prompt_toolkit.key_binding import KeyBindings

    history_dir = Path('~/.local/share/mmr').expanduser()
    history_dir.mkdir(parents=True, exist_ok=True)
    history_file = history_dir / '.mmr_repl_history'

    parser = build_parser()

    vi_mode = [True]

    bindings = KeyBindings()

    @bindings.add('escape', 'v')  # Alt+V toggles vi mode
    def _toggle_vi(event):
        vi_mode[0] = not vi_mode[0]
        session.editing_mode = EditingMode.VI if vi_mode[0] else EditingMode.EMACS
        event.app.editing_mode = session.editing_mode
        mode_str = 'vi' if vi_mode[0] else 'emacs'
        session.output.write(f'\nInput mode: {mode_str}\n')
        session.output.flush()

    service_mode = ReplMode(mmr.trading_mode, ttl=REPL_MODE_TTL_S)
    service_link = ReplLink(mmr.link_status, ttl=REPL_MODE_TTL_S)

    def _refresh_service(force: bool = False) -> Optional[str]:
        # A service that cannot say which account it is on is not asked a
        # second question it cannot answer: one timeout, not two.
        mode_now = service_mode.refresh(force=force)
        if mode_now is None:
            service_link.clear()
        else:
            service_link.refresh(force=force)
        return mode_now

    def _get_prompt():
        return repl_prompt(service_mode, vi_mode[0], service_link=service_link)

    session = PromptSession(
        history=FileHistory(str(history_file)),
        auto_suggest=AutoSuggestFromHistory(),
        completer=_build_completer(parser),
        vi_mode=vi_mode[0],
        key_bindings=bindings,
    )

    console.print('[bold]MMR Trading REPL[/bold]  (type "help" for commands, Ctrl+C twice to exit)')
    started_on = _refresh_service(force=True)
    if started_on == 'live':
        console.print('[bold white on red] LIVE [/bold white on red] connected to a trader_service on a LIVE account')
    elif started_on == 'paper':
        console.print('[cyan]connected to a trader_service on a paper account[/cyan]')
    else:
        console.print('[yellow]trader_service cannot be asked which account it is on: the prompt shows \\[offline][/yellow]')
    link_at_start = service_link.current()
    if link_at_start is not None:
        console.print(f'[bold yellow]the service reports its link to IB is not healthy: {escape(str(link_at_start[0]))}[/bold yellow]'
                      ' (see `status`)')

    _last_interrupt = [0.0]
    pasted: List[str] = []          # the lines of a paste that have not run yet
    pasted_on = started_on

    def _leave_the_rest(why: str) -> None:
        if pasted:
            _print_words(f'{why}: {len(pasted)} pasted line(s) after it NOT run, from: {pasted[0]}', 'yellow')
            pasted.clear()

    while True:
        try:
            # Asked again at most every few seconds: a service that was
            # restarted on the other account, or went away, shows in the
            # prompt the next time it is drawn.
            _refresh_service()
            if pasted and service_mode.current() != pasted_on:
                _leave_the_rest('The service is on another account now')
            if pasted:
                text = pasted.pop(0)
                _print_words(f'[{pasted_on}] mmr> {text}', 'dim')
            else:
                text = session.prompt(_get_prompt).strip()
            _last_interrupt[0] = 0.0
        except KeyboardInterrupt:
            now = time.monotonic()
            if now - _last_interrupt[0] < 1.0:
                break
            _last_interrupt[0] = now
            console.print('[dim]Press Ctrl+C again to exit[/dim]')
            continue
        except EOFError:
            break

        lines = lines_typed(text)
        if not lines:
            continue
        if len(lines) > 1:
            try:
                for line in lines:
                    shlex.split(line)
            except ValueError:
                console.print('[red]Invalid input: a quote is not closed; none of the pasted lines was run[/red]')
                continue
            pasted[:], pasted_on = lines, service_mode.current()
            continue
        text = lines[0]

        # Toggle input mode
        if text in ('set vi', 'set vim'):
            vi_mode[0] = True
            session.editing_mode = EditingMode.VI
            console.print('[dim]Input mode: vi[/dim]')
            continue
        elif text in ('set emacs', 'set default'):
            vi_mode[0] = False
            session.editing_mode = EditingMode.EMACS
            console.print('[dim]Input mode: emacs[/dim]')
            continue

        go_on, why = _run_line(mmr, parser, text)
        if not go_on:
            break
        if why:
            _leave_the_rest(why)

    console.print('[dim]Goodbye.[/dim]')


# ------------------------------------------------------------------
# Entry point
# ------------------------------------------------------------------

_LOCAL_ONLY_COMMANDS = {'backtest', 'bt', 'data', 'propose', 'proposals', 'reject', 'market-hours', 'mh', 'session', 'group'}
_LOCAL_ONLY_STRAT_ACTIONS = {'create', 'signals', 'backtest', 'pnl'}


# Commands that read or write the DuckDB files. On a Docker install those live
# in the container volume; the host path is an empty shadow (see
# trader.data.duckdb_store.ShadowedDatabaseError). Run from the host, these are
# transparently re-executed inside the container so they see the live book.
# ONE definition, in the module that decides the same thing without importing
# this one (trader/cli_front.py): every local-only command but market-hours,
# and the commands that go through the trader as well as the database.
from trader.cli_front import DB_BACKED_COMMANDS as _DB_BACKED_COMMANDS  # noqa: E402
from trader.cli_front import _forwarded_role_args, _run_proxied, reads_a_universe  # noqa: E402,F401
from trader.cli_front import (CHECKOUT, note_on_the_typed_source, prepared_for, TYPED_SOURCE,  # noqa: E402
                              writes_in_the_checkout)


def _database_command(cmd: Optional[str], argv: List[str]) -> Optional[str]:
    """The command the container is asked for as: ``cmd`` itself, ``universe``
    for one that reads the database only for the universe its line names, or None
    for one that writes a file of the checkout."""
    if writes_in_the_checkout(argv):
        return None
    return 'universe' if cmd not in _DB_BACKED_COMMANDS and reads_a_universe(cmd, argv) else cmd


def _container_for_command(cmd: Optional[str]) -> Optional[Tuple[str, str]]:
    """Locate the live database for both one-shot and interactive commands."""
    if cmd not in _DB_BACKED_COMMANDS:
        return None
    if os.environ.get('MMR_ALLOW_HOST_DB') == '1' or os.environ.get('MMR_NO_CONTAINER_PROXY') == '1':
        return None
    if os.path.exists('/.dockerenv'):
        return None
    try:
        from trader.container import Container
        from trader.data.duckdb_store import ShadowedDatabaseError, _assert_not_shadowed
        db_path = os.path.expanduser(str(Container.instance().config().get('duckdb_path', '') or ''))
        if not db_path:
            return None
        try:
            _assert_not_shadowed(db_path)
            return None                 # not shadowed: the host DB is the live one
        except ShadowedDatabaseError:
            pass
        import shutil
        import subprocess
        docker = shutil.which('docker') or shutil.which('podman')
        name = os.environ.get('MMR_CONTAINER', 'mmr-mmr-1')
        if not docker:
            return None
        running = subprocess.run([docker, 'ps', '-q', '-f', f'name=^{name}$'],
                                 capture_output=True, text=True, timeout=10)
        if not running.stdout.strip():
            return None
    except Exception:
        return None
    return docker, name


def _terminal_command(docker: str, name: str, tokens: List[str]) -> List[str]:
    named, tokens = prepared_for(docker, name, tokens)
    return [docker, 'exec', '-i', '-t', '-u', 'trader', '-w', '/home/trader/mmr',
            *_forwarded_role_args(), *named, name, 'mmr', *tokens]


def _dispatch_repl(mmr: MMR, args: argparse.Namespace, tokens: List[str]) -> bool:
    """Run one command without replacing the prompt or replaying a failed request."""
    global _container_status
    cmd = args.command
    if _database_command(cmd, tokens) in _DB_BACKED_COMMANDS:
        refusal = _role_allows(cmd, args)
        if refusal:
            _print_role_refusal(refusal, bool(getattr(args, 'json', False)))
            return True
        target = _container_for_command(_database_command(cmd, tokens))
        if target is not None:
            docker, name = target
            if sys.stdin.isatty() and sys.stdout.isatty():
                import subprocess
                # Keep Docker's post-command tips out of the trading prompt.
                env = os.environ.copy()
                env.setdefault('DOCKER_CLI_HINTS', 'false')
                _container_status = subprocess.run(_terminal_command(docker, name, tokens), env=env).returncode
            else:
                # Piped lines after this one belong to the parent prompt.
                _container_status = _run_proxied(docker, name, tokens, forward_stdin=False)
            return True
    return dispatch(mmr, args)


def _maybe_proxy_to_container(cmd: Optional[str]) -> None:
    """Replace a one-shot command when the live DB is in the container."""
    target = _container_for_command(_database_command(cmd, sys.argv[1:]))
    if target is None:
        return
    docker, name = target
    if sys.stdin.isatty() and sys.stdout.isatty():
        # With a pty, Ctrl-C / hangup reach the in-container process directly.
        os.execvp(docker, _terminal_command(docker, name, sys.argv[1:]))
        return                          # unreachable unless execvp is stubbed
    sys.exit(_run_proxied(docker, name, sys.argv[1:]))


def main():
    # Pre-parse to check if this is a local-only command (no service needed)
    parser = build_parser()

    if len(sys.argv) > 1:
        # argparse exits 2 on a usage error (0 for --help); let that status
        # through instead of swallowing it into a success.
        try:
            args = parser.parse_args(sys.argv[1:])
        except SystemExit as refused:
            if refused.code == 2 and '--json' in sys.argv[1:]:
                print(_json_dumps({'success': False, 'message': _CommandParser.refused_for}))
            raise

        cmd = getattr(args, 'command', None)
        # The role gate, BEFORE the container proxy: on a Docker host a
        # DB-backed command is re-run in the container, and until 2026-12-14
        # that happened before any gate was asked - `MMR_ROLE=proposer mmr
        # approve 3` approved, as operator (BUG-74). A refused command prints
        # the refusal dispatch() prints and nothing runs, here or there.
        # `help` / `exit` carry no capability and are not asked about.
        if cmd not in _ROLE_UNGATED_COMMANDS:
            refusal = _role_allows(cmd, args)
            if refusal:
                _print_role_refusal(refusal, bool(getattr(args, 'json', False)))
                sys.exit(_exit_code or 1)
        _maybe_proxy_to_container(cmd)
        note = note_on_the_typed_source(os.environ)
        os.environ.pop(TYPED_SOURCE, None)              # said once: a sweep's children inherit the rest
        if note:
            print(note, file=sys.stderr)
        is_local = cmd in _LOCAL_ONLY_COMMANDS
        if cmd in ('strategies', 'strat'):
            strat_action = getattr(args, 'strat_action', None)
            if strat_action in _LOCAL_ONLY_STRAT_ACTIONS:
                is_local = True
        # `watch` in dashboard mode (any symbols / --universe) doesn't need
        # trader_service — it streams from Massive/TwelveData directly.
        # No-arg `watch` still needs the service for portfolio cards.
        if cmd in ('watch', 'w'):
            if getattr(args, 'symbols', None) or getattr(args, 'universe', None):
                is_local = True
        # Snapshot commands routed via TwelveData (or any non-ib source) skip
        # trader_service entirely — they hit a REST endpoint directly.
        if cmd in ('snapshot', 'snap', 'snapshot-batch') and _effective_snapshot_source(args) != 'ib':
            is_local = True
        # Forex commands routed via twelvedata (or massive REST) don't need IB.
        if cmd == 'forex':
            fx_action = getattr(args, 'fx_action', None) or getattr(args, 'forex_action', None)
            fx_source = getattr(args, 'source', '')
            if fx_source in ('massive', 'twelvedata') or fx_action in ('snapshot-all', 'movers', 'convert'):
                is_local = True

        # No log record on the screen unless --debug - and none thrown away
        # (BUG-447). Until 2026-12-15 logging was switched OFF here for the
        # whole process, so the ERROR approve logs when an order went out that
        # the proposal ledger does not show, and the SDK's warnings, were
        # written nowhere when an operator typed the command. Below WARNING
        # nothing is made, as before; WARNING and above reach no handler - the
        # screen and --json's one document are what they were, and no
        # service-named file is written by a command - and are kept in the
        # command line's own file (logs/cli.log), labelled with the command's
        # NAME and the process id.
        _restore_logging = None
        if not getattr(args, 'debug', False):
            from trader.common import logging_helper as _logging_helper
            logging.disable(logging.INFO)
            _restore_logging = _logging_helper.command_line_logging(str(cmd))

        mmr = _sdk_or_exit(bool(getattr(args, 'json', False)))
        # Some local-first commands ENRICH from trader_service when it's up:
        # propose's position sizing wants a live snapshot + net-liq, and session
        # reports live portfolio capacity. Connect opportunistically for those
        # (still degrading gracefully if the service is down) — otherwise their
        # sizing silently falls back to the fixed base with no volatility/FX.
        _enrich = cmd in ('propose', 'session', 'reject')
        # `proposals show` asks trader_service's catalogue what the conId the
        # proposal is pinned to IS (`con_id_check` of the review block: the
        # field the reviewer reads before approving). Never connected, it read
        # `not checked: ... (Not connected. Call .connect() first.)` for every
        # proposal, with the service running (found 2026-12-20). The listing
        # and `proposals expire` ask no catalogue and stay local. With the
        # service down the proposal is shown all the same and the field says
        # why it is not checked: the command prints no warning of its own.
        _asks_catalogue = cmd == 'proposals' and getattr(args, 'proposals_action', None) == 'show'
        if not is_local or _enrich or _asks_catalogue:
            try:
                mmr.connect(probe=True)
            except Exception as e:
                if _asks_catalogue:
                    pass
                elif not getattr(args, 'json', False):
                    console.print(f'[yellow]Warning: could not connect to trader_service: {escape(str(e))}[/yellow]')
                    console.print('[yellow]Some commands may fail.[/yellow]')

        _watch = None
        if getattr(args, 'json', False):
            _console_said.clear()
            _watch = _StdoutWatch(sys.stdout)
            sys.stdout = _watch
        try:
            dispatch(mmr, args)
            if _watch is not None:
                _json_document_owed(_watch.wrote)
        finally:
            if _watch is not None:
                sys.stdout = _watch.stream
            mmr.close()
            if _restore_logging is not None:
                # The command is over. What is left of the process - the
                # interpreter's shutdown - logs nothing anywhere, as it never
                # did; with that switched off, logging is handed back as it
                # was found, for a caller that lives on in this process.
                logging.disable(logging.CRITICAL)
                _restore_logging()
        if _exit_code:
            sys.exit(_exit_code)
    else:
        # Interactive REPL - the same: no record on the screen, WARNING and
        # above kept in the command line's file.
        from trader.common import logging_helper as _logging_helper
        logging.disable(logging.INFO)
        _restore_logging = _logging_helper.command_line_logging('(interactive)')

        mmr = _sdk_or_exit(False)
        try:
            mmr.connect()
        except Exception as e:
            console.print(f'[yellow]Warning: could not connect to trader_service: {escape(str(e))}[/yellow]')
            console.print('[yellow]Some commands may fail.[/yellow]')
        try:
            repl(mmr)
        finally:
            mmr.close()
            logging.disable(logging.CRITICAL)
            _restore_logging()
        if _exit_code and _commands_are_piped():
            sys.exit(_exit_code)


if __name__ == '__main__':
    main()
