"""Consistent per-database snapshots, including the execution journal's WAL.

DuckDB COPY FROM DATABASE retries contention with short-lived writers; SQLite's
online backup API includes committed WAL transactions. A manifest records the
snapshot interval because separate databases do not share one transaction.
Only complete snapshots update latest or rotate old recovery points. Incomplete
automatic snapshots are bounded: a completing run removes the older ones and a
failing run keeps the newest ``keep``. Restore requires broker reconciliation
before opening authority can resume.

Beside the databases a snapshot holds what else a restore needs and no other
copy has: the sleeves' targets files and the configuration's YAML files, with
the keys blanked, in a section of the manifest of their own (``files``).

The container data directory is a named volume; backups are host-mounted so
these snapshots survive volume loss and image rebuilds.
"""
import datetime as dt
import hashlib
import json
import logging
import os
import random
import re
import shutil
import sqlite3
import tempfile
import time
import uuid
from pathlib import Path
from typing import Optional

import duckdb

logger = logging.getLogger(__name__)

_SUFFIX = '_clean'   # only auto-snapshots carry this; manual backups are untouched by pruning
MANIFEST = 'manifest.json'
RESTORE_MARKER = 'BROKER_RECONCILIATION_REQUIRED.json'
# An acknowledged marker is renamed, not deleted: the record of WHO cleared
# the restore gap and WHY stays beside the databases it applied to.
ACKNOWLEDGED_MARKER_PREFIX = 'BROKER_RECONCILIATION_ACKNOWLEDGED_'


def _utcnow() -> str:
    return dt.datetime.now(dt.timezone.utc).isoformat()


def read_restore_marker(data_dir) -> dict:
    """Whether the restore marker is present and what it says. Never raises:
    an unreadable marker is reported as present with an error, because the
    runtime treats an unreadable marker as blocking."""
    path = Path(data_dir) / RESTORE_MARKER
    try:
        text = path.read_text()
    except FileNotFoundError:
        return {'present': False, 'path': str(path), 'marker': None, 'error': None}
    except OSError as ex:
        return {'present': True, 'path': str(path), 'marker': None, 'error': f'{type(ex).__name__}: {ex}'}
    try:
        marker = json.loads(text)
    except ValueError:
        marker = None
    if not isinstance(marker, dict):
        marker = {'raw': text}
    return {'present': True, 'path': str(path), 'marker': marker, 'error': None}


def acknowledge_restore_marker(data_dir, reason: str, actor: str = 'operator',
                               evidence: Optional[dict] = None) -> dict:
    """The deliberate human act the restore contract requires.

    Writes the acknowledgment (reason, actor, evidence, the original marker)
    durably FIRST, then removes the marker, so there is never a moment where
    opens are allowed without a record of who allowed them. Raises
    ``FileNotFoundError`` when there is no marker and ``ValueError`` on an
    empty reason. Nothing here reads the broker: the caller supplies the
    reconciliation evidence it reviewed.
    """
    if not isinstance(reason, str) or not reason.strip():
        raise ValueError('acknowledging the restore marker requires a non-empty reason')
    directory = Path(data_dir)
    status = read_restore_marker(directory)
    if not status['present']:
        raise FileNotFoundError(f'no restore marker at {status["path"]}')
    acknowledged_at = dt.datetime.now(dt.timezone.utc)
    record = {
        'version': 1,
        'status': 'BROKER_RECONCILIATION_ACKNOWLEDGED',
        'acknowledged_at': acknowledged_at.isoformat(),
        'reason': reason.strip(),
        'actor': actor,
        'evidence': evidence or {},
        'marker': status['marker'],
        'marker_error': status['error'],
    }
    target = directory / (f'{ACKNOWLEDGED_MARKER_PREFIX}'
                          f'{acknowledged_at.strftime("%Y%m%dT%H%M%SZ")}_{uuid.uuid4().hex[:8]}.json')
    _write_json(target, record)
    (directory / RESTORE_MARKER).unlink()
    _sync_directory(directory)
    record['path'] = str(target)
    return record


def _database_files(directory: Path) -> list[Path]:
    return sorted(path for path in directory.iterdir()
                  if path.is_file() and path.suffix in ('.duckdb', '.sqlite3'))


def _copy_order(databases: list[Path]) -> list[Path]:
    """The order one snapshot copies its databases in: every SQLite execution
    journal before any DuckDB file, each group by name (BUG-81).

    The executor commits a fill to its inventory (DuckDB) before its intent
    journal (SQLite) says FILLED. Copied in that same order - journal first - a
    restored journal is never ahead of the restored inventory: every intent it
    calls FILLED has its fill there. The other order restored a FILLED intent
    with no holding behind it, which nothing reads again. ``_database_files``
    itself stays in name order: it is what inventories are compared with.
    """
    return sorted(databases, key=lambda path: (path.suffix != '.sqlite3', path.name))


# Reading an instant a manifest recorded is not a reading of the clock: the
# parser is bound here, so that what replaces this module's clock (``dt``, to
# date a run) does not have to know how to parse.
_parse_instant = dt.datetime.fromisoformat


def _instant(value) -> Optional[dt.datetime]:
    try:
        return _parse_instant(value)
    except (TypeError, ValueError):
        return None


def _journal_copied_first(copies: list[dict]) -> Optional[bool]:
    """Whether every ``.sqlite3`` copy of a snapshot completed before any
    ``.duckdb`` copy started, by the instants its manifest recorded - never by
    the order of the list. None when the snapshot holds only one kind; False
    whenever the instants do not show it, an unreadable instant included."""
    journals = [item for item in copies if Path(str(item.get('db'))).suffix == '.sqlite3']
    inventories = [item for item in copies if Path(str(item.get('db'))).suffix == '.duckdb']
    if not journals or not inventories:
        return None
    completed = [_instant(item.get('completed_at')) for item in journals]
    started = [_instant(item.get('started_at')) for item in inventories]
    try:
        # One process makes the copies one after another: a journal copy that
        # completed AT the instant the next copy started was before it.
        return all(done is not None and begun is not None and done <= begun
                   for done in completed for begun in started)
    except TypeError:       # an instant with a UTC offset beside one without
        return False


# The log companions an engine looks for beside a database when it opens it,
# by the suffix added to the database's name: SQLite replays "<name>-wal" and
# rolls "<name>-journal" back into the file; DuckDB replays "<name>.wal" (and
# cannot open the database at all when that log belongs to another file).
_APPLIED_ON_OPEN = {'.sqlite3': ('-wal', '-journal'), '.duckdb': ('.wal',)}


def _stale_companions(directory: Path, names: list[str]) -> list[Path]:
    """What is in *directory* under the name of a log companion of a database
    that would be published there as one of *names*.

    The rule is by NAME - existence, as compaction's rule for a leftover
    write-ahead log is (db_compact.py) - not by what the engine would make of
    the content: an empty companion is listed like a full one. ``lexists``,
    because the path is the one the engine opens: a dangling symlink or a
    directory under that name is in its way too, and on a case-insensitive
    volume the filesystem decides what the name matches.
    """
    return [directory / (name + suffix)
            for name in names
            for suffix in _APPLIED_ON_OPEN[Path(name).suffix]
            if os.path.lexists(directory / (name + suffix))]


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open('rb') as source:
        for block in iter(lambda: source.read(1024 * 1024), b''):
            digest.update(block)
    return digest.hexdigest()


def _sync_directory(path: Path) -> None:
    handle = os.open(path, os.O_RDONLY)
    try:
        os.fsync(handle)
    finally:
        os.close(handle)


def _write_json(path: Path, value: dict) -> None:
    temporary = path.with_name(f'.{path.name}.{uuid.uuid4().hex}.tmp')
    try:
        with temporary.open('x') as destination:
            json.dump(value, destination, indent=2, sort_keys=True)
            destination.write('\n')
            destination.flush()
            os.fsync(destination.fileno())
        os.replace(temporary, path)
        _sync_directory(path.parent)
    finally:
        temporary.unlink(missing_ok=True)


def backup_sqlite_database(src_path: str, dst_path: str, timeout: float = 30.0) -> int:
    """Copy committed WAL transactions through SQLite's online backup API.

    Copying just the .sqlite3 file loses commits still in -wal. Copying the
    files independently can tear a checkpoint. The backup API yields one
    consistent database image and requires neither sidecar in the snapshot.
    """
    src = Path(src_path).resolve(strict=True)
    dst = Path(dst_path)
    if src == dst.resolve():
        raise ValueError('backup destination must differ from its source')
    dst.parent.mkdir(parents=True, exist_ok=True)
    deadline = time.monotonic() + timeout

    def progress(_status, _remaining, _total):
        if time.monotonic() >= deadline:
            raise TimeoutError(f'SQLite backup did not finish within {timeout:g}s')

    with tempfile.TemporaryDirectory(prefix='.sqlite-backup-', dir=dst.parent) as staging:
        staged = Path(staging) / dst.name
        source = sqlite3.connect(src.as_uri() + '?mode=ro', uri=True, timeout=timeout)
        target = sqlite3.connect(str(staged), timeout=timeout)
        try:
            source.backup(target, pages=256, progress=progress, sleep=.05)
            # The source header may carry WAL mode. Make the artifact a
            # standalone file even when a read-only verifier opens it later;
            # ExecutionJournal explicitly enables WAL again after restore.
            target.execute('PRAGMA journal_mode=DELETE')
            if target.execute('PRAGMA quick_check').fetchone() != ('ok',):
                raise RuntimeError(f'SQLite snapshot failed quick_check: {src.name}')
        finally:
            target.close()
            source.close()
        os.replace(staged, dst)
    return dst.stat().st_size


def _sql_quote(path: str) -> str:
    return path.replace("'", "''")


def backup_database(src_path: str, dst_path: str, max_attempts: int = 8) -> int:
    """Write a clean, compacted snapshot of the DuckDB at *src_path* to *dst_path*.

    Safe against a live DB: an in-memory connection ATTACHes the source read-only
    and COPY FROM DATABASE writes a fresh target. The services use short-lived
    connections, so the file is usually unlocked — but if a writer briefly holds
    the file lock, the read-only ATTACH fails; we retry with backoff (matching the
    execute_atomic contention pattern) until it frees. Non-lock errors (missing /
    corrupt source) raise immediately. Returns bytes written."""
    src = Path(src_path)
    if not src.exists():
        raise FileNotFoundError(f'source DB not found: {src_path}')
    dst = Path(dst_path)
    if src.resolve() == dst.resolve():
        raise ValueError('backup destination must differ from its source')
    dst.parent.mkdir(parents=True, exist_ok=True)
    # DuckDB quotes the two files in its error text, by the path each resolves
    # to. What a file is called is not part of what went wrong: the names are
    # taken out before the text is searched for "lock" (BUG-127 - a backup of a
    # corrupt file under `blocker/`, or one written to `before_unlock/`, was
    # waited for eight times). A held file says so outside its path.
    # The filesystem need not spell a name the way the caller did: on a
    # case-insensitive one DuckDB quotes `blocker/` for a source given as
    # `BLOCKER/`, so the names are taken out as given and then again without
    # regard to case (BUG-379).
    named = sorted({str(path) for path in (src, src.resolve(), dst, dst.resolve())}, key=len, reverse=True)

    last_err: Optional[Exception] = None
    for attempt in range(max_attempts):
        if dst.exists():
            dst.unlink()
        con = duckdb.connect()   # in-memory: takes no lock on either file
        try:
            con.execute(f"ATTACH '{_sql_quote(str(src))}' AS _src (READ_ONLY)")
            con.execute(f"ATTACH '{_sql_quote(str(dst))}' AS _bak")
            con.execute('COPY FROM DATABASE _src TO _bak')
            con.execute('DETACH _bak')
            con.execute('DETACH _src')
            return dst.stat().st_size
        except duckdb.Error as ex:
            last_err = ex
            text = str(ex)
            for path in named:
                text = text.replace(path, '')
            text = text.lower()
            for path in named:
                text = text.replace(path.lower(), '')
            if 'lock' not in text:
                raise   # not contention (corrupt/other) — fail fast
            time.sleep(min(2.0, 0.1 * (2 ** attempt)) + random.random() * 0.1)
        finally:
            con.close()
    if dst.exists():
        dst.unlink()
    raise last_err if last_err else RuntimeError('backup failed')


# A setting that holds a key, by its name: `massive_api_key`, `approver_key`, a
# token, a secret, a password. Such a value never goes into a snapshot.
_KEY_NAME = r'[\w-]*(?:key|token|secret|passw(?:or)?d|credential)s?(?:_?\d+)?'
_KEY_ON_A_LINE = re.compile(
    rf'(?im)^(?P<head>[ \t]*(?:#[ \t]*)?(?:-[ \t]+)?["\']?(?P<name>{_KEY_NAME})["\']?[ \t]*:)[ \t]+(?P<value>[^\s#].*)$')
_KEY_IN_A_COMMAND = re.compile(
    rf'(?i)(?P<head>(?:--(?P<option>{_KEY_NAME})[ \t]+|(?P<name>{_KEY_NAME})[ \t]*=[ \t]*))'
    r'(?P<value>"[^"]*"|\'[^\']*\'|[^\s"\',;]+)')
_KEY_IN_A_URL = re.compile(r'(?P<head>://[^/\s:@]+:)(?P<value>[^@\s/]+)(?=@)')


def _values_of_keys(node) -> list[str]:
    """Every non-empty value a parsed YAML document gives a setting that is
    named like a key, at any depth."""
    if isinstance(node, list):
        return [value for item in node for value in _values_of_keys(item)]
    if not isinstance(node, dict):
        return []
    found = []
    for name, value in node.items():
        if re.fullmatch(_KEY_NAME, str(name), re.IGNORECASE) and value not in (None, ''):
            found.append(str(value))
        else:
            found += _values_of_keys(value)
    return found


def _without_keys(text: str) -> tuple[str, list[str]]:
    """A configuration file's text with its keys blanked, and their names.

    Blanked in the text, so that comments and layout are kept, and then checked
    against the document the file parses to: a key the text forms above do not
    reach (a flow mapping, a block, a value stated a second time elsewhere)
    raises ``ValueError``, and so does a file that is not YAML. The message
    never quotes the file."""
    import yaml
    try:
        keys = _values_of_keys(yaml.safe_load(text))
    except yaml.YAMLError as ex:
        line = getattr(getattr(ex, 'problem_mark', None), 'line', None)
        raise ValueError('it is not YAML' + ('' if line is None else f' (line {line + 1})')
                         + ', so it cannot be shown to hold no key') from None
    names = set()

    def on_a_line(match):
        if match['value'].strip() in ("''", '""'):
            return match[0]
        names.add(match['name'])
        return match['head'] + " ''"

    def in_a_command(match):
        names.add(match['option'] or match['name'])
        return match['head'] + 'BLANKED'

    text = _KEY_ON_A_LINE.sub(on_a_line, text)
    text = _KEY_IN_A_COMMAND.sub(in_a_command, text)
    text = _KEY_IN_A_URL.sub(lambda match: match['head'] + 'BLANKED', text)
    try:
        left = _values_of_keys(yaml.safe_load(text))
    except yaml.YAMLError:
        left = keys
    if left or any(key in text for key in keys):
        raise ValueError('it holds a key in a form that cannot be taken out of the copy')
    return text, sorted(names)


def _copy_other_files(data_dir: Path, config_dir: Optional[Path], dst_dir: Path) -> list[dict]:
    """Copy the sleeves' targets files (``targets/<sleeve>/*.json`` beside the
    databases) and, with *config_dir*, its ``*.yaml`` files into *dst_dir*, and
    return one manifest record per file. ``secrets.env``, ``.env`` and every
    other file are left out by their name. A file that is not copied is an
    ERROR and a record that says why; the databases do not depend on it."""
    found = [(f'targets/{path.parent.name}/{path.name}', path)
             for path in sorted((data_dir / 'targets').glob('*/*.json')) if path.is_file()]
    if config_dir is not None:
        found += [(f'config/{path.name}', path) for path in sorted(config_dir.glob('*.yaml')) if path.is_file()]
    records = []
    for name, source in found:
        record: dict = {'path': name}
        try:
            content = source.read_bytes()
            if name.startswith('config/'):
                try:
                    text, record['blanked'] = _without_keys(content.decode('utf-8'))
                except UnicodeDecodeError:
                    raise ValueError('it is not text') from None
                content = text.encode('utf-8')
            target = dst_dir / name
            target.parent.mkdir(parents=True, exist_ok=True)
            with os.fdopen(os.open(target, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), 'wb') as copy:
                copy.write(content)
            record.update(bytes=len(content), sha256=_sha256(target), ok=True)
        except Exception as ex:
            record.update(ok=False, error=str(ex))
            logger.error('db-backup: %s is NOT in the snapshot: %s', name, ex)
        records.append(record)
    return records


def files_not_copied(summary: dict) -> Optional[str]:
    """What to say when a targets or configuration file is not in the snapshot;
    None when every one is."""
    missing = [item for item in summary.get('files') or [] if not item.get('ok')]
    if not missing:
        return None
    return (f'the databases are in the snapshot {summary.get("dir")}, and these files are not: '
            + '; '.join(f'{item["path"]} ({item.get("error")})' for item in missing))


def _restore_other_files(source: Path, destination: Path, records: list) -> dict:
    """Put a snapshot's targets files where there are none, and say what the
    snapshot holds of the configuration without writing any of it: its keys are
    blanked, and a file that is there is the operator's. Never raises for one
    file: the databases are restored by then."""
    result: dict = {'restored': [], 'already_there': [], 'not_restored': {}}
    configuration, keys = [], set()
    for item in records:
        name = str(item.get('path'))
        try:
            if not item.get('ok'):
                raise ValueError('it is not in the snapshot')
            parts = name.split('/')
            if any(part in ('', '.', '..') for part in parts) or [parts[0], len(parts)] not in (
                    ['targets', 3], ['config', 2]):
                raise ValueError('the manifest names no targets or configuration file')
            if _sha256(source / name) != item.get('sha256'):
                raise ValueError('checksum mismatch')
            if parts[0] == 'config':
                configuration.append(parts[1])
                keys.update(item.get('blanked') or [])
                continue
            target = destination / name
            target.parent.mkdir(parents=True, exist_ok=True)
            with tempfile.TemporaryDirectory(prefix='.restore-', dir=target.parent) as staging:
                shutil.copyfile(source / name, Path(staging) / target.name)
                try:
                    os.link(Path(staging) / target.name, target)     # refuses a file that is there
                except FileExistsError:
                    result['already_there'].append(name)
                    continue
            result['restored'].append(name)
        except Exception as ex:
            result['not_restored'][name] = str(ex)
            logger.error('db-restore: %s was NOT restored: %s', name, ex)
    if configuration:
        result['left_to_the_operator'] = {'directory': str(source / 'config'), 'files': sorted(configuration),
                                          'keys_to_fill_in': sorted(keys)}
    return result


def _update_latest(backup_dir: Path, target: Path) -> bool:
    link = backup_dir / 'latest'
    temporary = backup_dir / f'.latest-{uuid.uuid4().hex}'
    try:
        temporary.symlink_to(target.name)
        os.replace(temporary, link)
        _sync_directory(backup_dir)
        return True
    except Exception as ex:
        logger.warning('db-backup: latest symlink update failed: %s', ex)
        return False
    finally:
        temporary.unlink(missing_ok=True)


def _is_complete_snapshot(directory: Path) -> bool:
    try:
        manifest = json.loads((directory / MANIFEST).read_text())
        return (manifest.get('complete') is True
                and bool(manifest.get('databases'))
                and all(item.get('ok') is True
                        and isinstance(item.get('db'), str)
                        and Path(item['db']).name == item['db']
                        and (directory / item['db']).is_file()
                        and (directory / item['db']).stat().st_size == item.get('bytes')
                        for item in manifest['databases']))
    except (OSError, ValueError, TypeError, AttributeError):
        return False


def _auto_snapshots(backup_dir: Path) -> list[Path]:
    return sorted((path for path in backup_dir.glob(f'*{_SUFFIX}')
                   if path.is_dir() and not path.is_symlink()
                   and _is_complete_snapshot(path)
                   and not json.loads((path / MANIFEST).read_text()).get('manual', False)),
                  key=lambda path: path.name)


# The nightly job's own limit (``timeout_minutes`` of ``db_backup`` in
# pycron.yaml). A directory with no manifest whose run started less than this
# long ago may be another run that is still copying into it.
_STILL_COPYING_S = 60 * 60
# What an automatic snapshot is named by: the UTC instant its run started at
# (``run_backup``), with and without the fraction of a second. Bound here for
# the reason ``_parse_instant`` is.
_STAMP_FORMATS = ('%Y-%m-%dT%H-%M-%S-%f', '%Y-%m-%dT%H-%M-%S')
_parse_stamp = dt.datetime.strptime


def _seconds_since_started(directory: Path) -> Optional[float]:
    """How long ago the run that made *directory* started: by the UTC instant
    its name is (a name is not changed by what is written under it, a
    modification time is), and for a name that is not such an instant by the
    directory's modification time. None when neither can be read."""
    stamp = directory.name[:-len(_SUFFIX)]
    for layout in _STAMP_FORMATS:
        try:
            started = _parse_stamp(stamp, layout).replace(tzinfo=dt.timezone.utc)
        except ValueError:
            continue
        return (dt.datetime.now(dt.timezone.utc) - started).total_seconds()
    try:
        return time.time() - directory.stat().st_mtime
    except OSError:
        return None


def _incomplete_auto_snapshots(backup_dir: Path) -> list[Path]:
    """The automatic snapshots (``*_clean``) no restore accepts, oldest name
    first: real directories - never a link, never a file - that
    ``_is_complete_snapshot`` does not call complete and whose manifest does
    not say they are manual.

    Evidence is "there is no manifest" (an interrupted run) or "there is one
    and it does not describe a whole snapshot". A directory with no manifest
    whose run started less than ``_STILL_COPYING_S`` ago is left out: that is
    what a run that is still copying looks like. So is one whose manifest is
    there and cannot be read (a warning): that says nothing about the copies.
    """
    found = []
    for path in backup_dir.glob(f'*{_SUFFIX}'):
        if path.is_symlink() or not path.is_dir() or _is_complete_snapshot(path):
            continue
        try:
            text = (path / MANIFEST).read_text()
        except FileNotFoundError:
            age = _seconds_since_started(path)
            if age is not None and age >= _STILL_COPYING_S:
                found.append(path)
            continue
        except ValueError:      # bytes that are not text: a manifest, and not one of a whole snapshot
            text = ''
        except OSError as ex:
            logger.warning('db-backup: the manifest of %s cannot be read (%s); the directory is left as it is',
                           path, ex)
            continue
        try:
            manifest = json.loads(text)
        except ValueError:
            manifest = None
        if isinstance(manifest, dict) and manifest.get('manual', False):
            continue
        found.append(path)
    return sorted(found, key=lambda path: path.name)


def _prune_incomplete(backup_dir: Path, *, older_than: Optional[str] = None, keep: int = 0,
                      spare: tuple = ()) -> list:
    """Remove incomplete automatic snapshots; returns the names removed.

    With *older_than* (a snapshot's name): every one whose name sorts before
    it - what a run that completed does. Otherwise all but the newest *keep*
    by name, the ones named in *spare* counted among those kept and never
    removed - what a run that did not complete does, sparing its own
    directory. Neither given: nothing.

    "Older" and "newest" are by NAME, as they are for the complete ones
    (``_prune``). The directory ``latest`` names is never removed here,
    whatever has become of it. One that cannot be removed is a warning.
    """
    try:
        named_by_latest = Path(os.readlink(backup_dir / 'latest')).name
    except OSError:             # no `latest`, or it is not a link
        named_by_latest = None
    incomplete = [path for path in _incomplete_auto_snapshots(backup_dir) if path.name != named_by_latest]
    others = [path for path in incomplete if path.name not in spare]
    if older_than is not None:
        doomed = [path for path in others if path.name < older_than]
    elif keep > 0:
        room = max(0, keep - (len(incomplete) - len(others)))
        doomed = others[:max(0, len(others) - room)]
    else:
        doomed = []
    removed = []
    for old in doomed:
        try:
            shutil.rmtree(old)
            removed.append(old.name)
            logger.info('db-backup: removed incomplete snapshot %s', old.name)
        except Exception as ex:
            logger.warning('db-backup: removing incomplete snapshot %s failed: %s', old, ex)
    return removed


def _prune(backup_dir: Path, keep: int) -> list:
    """Keep the newest *keep* auto-snapshots (``*_clean``); delete older ones.
    Manual backups (without the suffix) are never touched."""
    if keep <= 0:
        return []
    # Failed/legacy snapshots never count towards retention: a partial copy
    # must not evict the last complete recovery point.
    snaps = _auto_snapshots(backup_dir)
    pruned = []
    for old in snaps[:-keep]:
        try:
            shutil.rmtree(old)
            pruned.append(old.name)
            logger.info('db-backup: pruned old snapshot %s', old.name)
        except Exception as ex:
            logger.warning('db-backup: prune failed for %s: %s', old, ex)
    return pruned


def _named_snapshots(backup_dir: Path) -> dict:
    """How many named snapshots there are and what they hold. No run removes
    one, so they only ever grow; the person who named them decides."""
    named = [path for path in backup_dir.iterdir()
             if path.is_dir() and not path.is_symlink() and not path.name.startswith('.')
             and not path.name.endswith(_SUFFIX)]
    return {'count': len(named),
            'bytes': sum(file.stat().st_size for path in named for file in path.rglob('*') if file.is_file())}


def run_backup(data_dir, backup_dir, keep: int = 7,
               timestamp: Optional[str] = None, name: Optional[str] = None,
               config_dir=None) -> dict:
    """Snapshot every DuckDB and SQLite execution journal into a new directory.

    With them go the sleeves' targets files and, with *config_dir*, its YAML
    files with their keys blanked (``files`` of the manifest and of the result,
    ``_copy_other_files``). ``complete`` is about the databases alone: a file
    that could not be copied is said (``files_not_copied``), and the snapshot
    is a recovery point all the same.

    Default (auto) mode: a timestamped ``<ts>_clean`` dir, updates the ``latest``
    symlink, and prunes to the newest *keep*. If *name* is given it's a MANUAL
    milestone backup: the dir is exactly *name* (no ``_clean`` suffix, so rotation
    never deletes it, and ``latest`` is left pointing at the newest auto-snapshot).

    Best-effort per database; ``ok`` means some data was captured, ``complete``
    means all expected databases were captured AND are in the snapshot's
    directory once the manifest has been written (the copies re-create a
    directory that is removed under them). Only complete snapshots update
    latest or rotate recovery points. With ``keep > 0`` an automatic run also
    bounds the incomplete automatic snapshots (``pruned_incomplete``): one that
    completed removes those older than itself by name, once ``latest`` is on
    disk; one that did not keeps the newest ``keep``, its own among them.
    Snapshots are consistent PER DATABASE,
    not one cross-engine transaction; every restore requires broker
    reconciliation of the manifest's snapshot interval and subsequent gap.

    The execution journals are copied before the DuckDB files (``_copy_order``)
    and the manifest lists the copies in the order they were made, each with
    the instants it started and completed.
    """
    data_dir = Path(os.path.expanduser(str(data_dir)))
    backup_dir = Path(os.path.expanduser(str(backup_dir)))
    databases = _database_files(data_dir)
    started_at = _utcnow()
    manual = bool(name)
    if manual:
        if name in ('.', '..') or Path(name).name != name:
            raise ValueError('backup name must be a single directory name')
        dst_dir = backup_dir / name
    else:
        ts = timestamp or dt.datetime.now(dt.timezone.utc).strftime('%Y-%m-%dT%H-%M-%S-%f')
        if ts in ('.', '..') or Path(ts).name != ts:
            raise ValueError('backup timestamp must be a single directory name')
        dst_dir = backup_dir / f'{ts}{_SUFFIX}'
    dst_dir.mkdir(parents=True, exist_ok=False)

    results = []
    for db in _copy_order(databases):
        record = {'db': db.name, 'engine': 'sqlite' if db.suffix == '.sqlite3' else 'duckdb',
                  'started_at': _utcnow()}
        try:
            backup_fn = backup_sqlite_database if db.suffix == '.sqlite3' else backup_database
            n = backup_fn(str(db), str(dst_dir / db.name))
            record.update(bytes=n, ok=True, sha256=_sha256(dst_dir / db.name))
            logger.info('db-backup: %s → %s (%.0f MB)', db.name, dst_dir / db.name, n / 1e6)
        except Exception as ex:
            record.update(ok=False, error=str(ex))
            logger.error('db-backup FAILED for %s: %s', db.name, ex)
        record['completed_at'] = _utcnow()
        results.append(record)

    files = _copy_other_files(data_dir, Path(os.path.expanduser(str(config_dir))) if config_dir else None, dst_dir)
    ok_any = any(r['ok'] for r in results)
    inventory_stable = [db.name for db in databases] == [db.name for db in _database_files(data_dir)]
    complete = bool(results) and all(r['ok'] for r in results) and inventory_stable
    manifest = {
        'version': 1, 'snapshot_id': dst_dir.name, 'started_at': started_at,
        'completed_at': _utcnow(), 'databases': results, 'complete': complete,
        'inventory_stable': inventory_stable, 'consistency': 'per_database', 'manual': manual,
        'broker_reconciliation_required': True, 'files': files,
    }
    _write_json(dst_dir / MANIFEST, manifest)
    if complete and not _is_complete_snapshot(dst_dir):
        # Every copy said ok, and both copy functions re-create the directory
        # they write into: one that was removed under this run between two
        # copies holds the later copies and a manifest that lists them all.
        complete = False
        logger.error('db-backup: %s does not hold what this run copied into it (a database is missing or is '
                     'not the size it was copied at); the snapshot is reported incomplete', dst_dir)
    pruned = []
    pruned_incomplete = []
    latest_updated = False
    if complete and not manual:
        # Timestamp overrides may be older than the existing recovery point.
        # Point latest at the newest complete snapshot before pruning anything.
        latest_updated = _update_latest(backup_dir, _auto_snapshots(backup_dir)[-1])
        if latest_updated:
            pruned = _prune(backup_dir, keep)
            if keep > 0:
                pruned_incomplete = _prune_incomplete(backup_dir, older_than=dst_dir.name)
    elif not manual and keep > 0:
        # Nothing here is a recovery point and `latest` stays where it is: what
        # failing nights leave behind is bounded by the same number.
        pruned_incomplete = _prune_incomplete(backup_dir, keep=keep, spare=(dst_dir.name,))

    return {
        'timestamp': dst_dir.name,
        'dir': str(dst_dir) if ok_any else None,
        'databases': results,
        'files': files,
        'ok': ok_any,
        'complete': complete,
        'manifest': str(dst_dir / MANIFEST),
        'latest_updated': latest_updated,
        'kept': keep,
        'pruned': pruned,
        'pruned_incomplete': pruned_incomplete,
        'named_snapshots': _named_snapshots(backup_dir),
    }


def latest_not_moved(summary: dict, backup_dir, name: Optional[str] = None) -> Optional[str]:
    """What to say about a run whose snapshot did not become the recovery point.

    None for every run that is not that: an incomplete snapshot (reported as
    incomplete, by its own branch), a named backup (it never moves ``latest``),
    and an automatic one whose ``latest`` was moved in this run.

    Otherwise the snapshot is whole and can be restored by name, but ``latest``
    - what an empty database volume is seeded from - is where it was, and
    because of that nothing was pruned (``run_backup``). The link is read off
    the disk as it is now. The only other trace of such a night is one WARNING
    (``_update_latest``); with exit status 0 the scheduler recorded it as
    backed up (BUG-377).
    """
    if name or summary.get('complete') is not True or summary.get('latest_updated'):
        return None
    link = Path(os.path.expanduser(str(backup_dir))) / 'latest'
    if link.is_symlink():
        stands = f'{link} still points at {os.readlink(link)}'
    elif link.exists():
        stands = f'{link} is not a link and was left as it is'
    else:
        stands = f'there is no {link}'
    return (f'the snapshot {summary.get("dir")} was written and is complete, but `latest` was not moved: '
            f'{stands}. Nothing was pruned. This snapshot is not what an empty database volume would be '
            f'seeded from; the log line "db-backup: latest symlink update failed" says why.')


def restore_snapshot(snapshot_dir, data_dir) -> dict:
    """Restore a verified complete snapshot into an empty database directory.

    "Empty" is judged by NAME. The target must hold no database file
    (``*.duckdb`` / ``*.sqlite3``), no restore marker, and no log companion of
    a database this snapshot would publish: ``<name>-wal`` or
    ``<name>-journal`` beside a ``.sqlite3``, ``<name>.wal`` beside a
    ``.duckdb``. An engine can apply such a companion to the restored file the
    first time it is opened - SQLite replays the one and rolls the other back
    in, DuckDB replays its log or cannot open the database - and what the
    services then read is not the snapshot that was verified. A companion is
    refused for being there, whatever it holds (an empty one included), with
    ``FileExistsError`` naming it and nothing written. It is never moved or
    removed here: it can hold the last commits of the database that was lost,
    or belong to a process still running on files that were deleted under it.
    Anything else in the target is left alone and does not stop a restore.

    This does not authorize trading. The marker survives restore and service
    restarts until the operator/runtime reconciles against complete broker
    truth. Each source file and staged copy is checked before publication.

    The snapshot's targets files are put where there are none and its copy of
    the configuration is only named: what became of each is ``files`` of the
    result, absent for a snapshot that holds neither. The marker on disk is the
    result without it.
    """
    source = Path(snapshot_dir).resolve(strict=True)
    destination = Path(data_dir)
    manifest = json.loads((source / MANIFEST).read_text())
    if (manifest.get('complete') is not True or manifest.get('version') != 1
            or not manifest.get('databases')
            or not all(item.get('ok') is True for item in manifest['databases'])):
        raise ValueError('restore requires a complete, versioned backup manifest')
    destination.mkdir(parents=True, exist_ok=True)
    if _database_files(destination) or (destination / RESTORE_MARKER).exists():
        raise FileExistsError('restore refuses to overwrite an existing database or recovery marker')
    names = []
    for item in manifest['databases']:
        name = item['db']
        if (not isinstance(name, str) or Path(name).name != name
                or Path(name).suffix not in ('.duckdb', '.sqlite3') or name in names):
            raise ValueError('backup manifest contains an invalid database identity')
        if _sha256(source / name) != item['sha256']:
            raise ValueError(f'backup checksum mismatch: {name}')
        names.append(name)
    if set(names) != {path.name for path in _database_files(source)}:
        raise ValueError('backup database inventory does not match its manifest')
    # The manifest lists the databases in the order they were COPIED, which is
    # the journal first since BUG-81. What a restore does with their names -
    # which companions it looks for, what it publishes after what - stays in
    # name order, as it was when the manifest was in name order too.
    names = sorted(names)
    # After every check of the snapshot itself (so none of their errors changes
    # precedence) and before anything is written into the target.
    stale = _stale_companions(destination, names)
    if stale:
        raise FileExistsError(
            'restore found the log of a database beside the place it would publish that database: '
            + ', '.join(str(path) for path in stale)
            + '. SQLite and DuckDB can apply such a file to the restored database the first time it is '
              'opened, and what is read then is not the snapshot that was verified. Nothing was restored. '
              'Stop any service still running on this directory before moving a file; then move or rename '
              'these aside (keep them: they may hold the last commits of the database that was lost) and '
              'restore again. Through docker.sh this directory is inside the database volume, not on the host.')
    marker = {
        'version': 1, 'snapshot_id': manifest['snapshot_id'], 'restored_at': _utcnow(),
        'snapshot_started_at': manifest['started_at'],
        'snapshot_completed_at': manifest['completed_at'],
        'status': 'BROKER_RECONCILIATION_REQUIRED',
        'reason': 'Per-database snapshot interval and post-snapshot broker activity must be reconciled.',
        # When each database of the snapshot was copied, from the manifest and
        # nothing else, in the manifest's order - and whether the journal's copy
        # is the older one. True: every intent the restored journal calls FILLED
        # has its fill in the restored inventory, and a fill between the copies
        # is a holding whose intents the journal does not hold. False (every
        # snapshot taken before the journal was copied first): the restored
        # journal can be ahead of the restored inventory.
        'databases': [{'db': item['db'], 'engine': item.get('engine'),
                       'started_at': item.get('started_at'), 'completed_at': item.get('completed_at')}
                      for item in manifest['databases']],
        'journal_copied_first': _journal_copied_first(manifest['databases']),
    }
    published = []
    with tempfile.TemporaryDirectory(prefix='.restore-', dir=destination) as staging:
        staging = Path(staging)
        for item in manifest['databases']:
            staged = staging / item['db']
            shutil.copyfile(source / item['db'], staged)
            if _sha256(staged) != item['sha256']:
                raise ValueError(f'restored checksum mismatch: {item["db"]}')
            with staged.open('rb') as handle:
                os.fsync(handle.fileno())
        try:
            _write_json(destination / RESTORE_MARKER, marker)
            for name in names:
                # link refuses a concurrent/pre-existing destination; replace
                # would silently overwrite a database created during restore.
                os.link(staging / name, destination / name)
                published.append(destination / name)
            _sync_directory(destination)
        except BaseException:
            for path in published:
                path.unlink(missing_ok=True)
            (destination / RESTORE_MARKER).unlink(missing_ok=True)
            raise
    if not manifest.get('files'):
        return marker
    return {**marker, 'files': _restore_other_files(source, destination, manifest['files'])}


if __name__ == '__main__':
    import argparse
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest='command', required=True)
    backup = commands.add_parser('backup')
    backup.add_argument('data_dir')
    backup.add_argument('backup_dir')
    backup.add_argument('--name')
    backup.add_argument('--keep', type=int, default=7)
    backup.add_argument('--config-dir')
    restore = commands.add_parser('restore')
    restore.add_argument('snapshot_dir')
    restore.add_argument('data_dir')
    args = parser.parse_args()
    if args.command == 'backup':
        summary = run_backup(args.data_dir, args.backup_dir, name=args.name, keep=args.keep, config_dir=args.config_dir)
        print(json.dumps(summary, indent=2))
        # Standard output stays the one document; the sentence goes to stderr.
        stale = latest_not_moved(summary, args.backup_dir, args.name)
        if stale:
            parser.exit(1, f'db-backup: {stale}\n')
        missing = files_not_copied(summary)
        if missing:
            parser.exit(1, f'db-backup: {missing}\n')
        raise SystemExit(0 if summary['complete'] else 1)
    restored = restore_snapshot(args.snapshot_dir, args.data_dir)
    print(json.dumps(restored, indent=2))
    left = (restored.get('files') or {}).get('left_to_the_operator')
    if left:
        parser.exit(0, f'db-restore: the configuration was not changed. The snapshot holds a copy of it in '
                       f'{left["directory"]} (its keys are blanked): compare it with ~/.config/mmr.\n')
