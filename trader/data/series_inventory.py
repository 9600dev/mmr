"""A disposable inventory of historical series, used only by data summary.

Only cache a stable, checkpointed file. Changes through other processes,
maintenance SQL, restore and file replacement all invalidate the inventory.
The live catalogue is resolved separately on every request.
"""
import json
import os
import tempfile
import zlib
from pathlib import Path
from typing import Callable, Optional

import pandas as pd


def _version(db: Path) -> Optional[list[int]]:
    try:
        info = db.stat()
        # A committed change can live only in DuckDB's write-ahead log.
        try:
            Path(str(db) + '.wal').stat()
        except FileNotFoundError:
            return [info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns]
    except OSError:
        pass
    return None


def _save(path: Path, version: list[int], frame: pd.DataFrame) -> None:
    # Store timestamps as ISO text so a NULL in a column cannot turn an
    # integer timestamp into a lossy float. Never deserialize Python objects.
    rows = frame.to_json(orient='values', date_format='iso', date_unit='us')
    if rows is None:
        return
    data = json.dumps([version, rows, zlib.crc32(rows.encode())])
    tmp = tempfile.NamedTemporaryFile(dir=path.parent, mode='w', delete=False)
    try:
        with tmp:
            tmp.write(data)
        os.replace(tmp.name, path)
    finally:
        Path(tmp.name).unlink(missing_ok=True)


def series_inventory(db_path: str, load: Callable[[], pd.DataFrame]) -> pd.DataFrame:
    """Reuse a verified inventory or run the ordinary grouped query once."""
    db = Path(db_path)
    path = db.with_name(f'.{db.name}.inventory-v1.json')
    version = _version(db)
    if version is None:
        return load()
    try:
        saved, rows, check = json.loads(path.read_text())
        if saved == version and zlib.crc32(rows.encode()) == check and version == _version(db):
            result = pd.DataFrame(json.loads(rows), columns=['symbol', 'bar_size', 'start', 'end', 'rows', 'bars'])
            for col in ('start', 'end'):
                result[col] = pd.to_datetime(result[col], utc=True, format='ISO8601')
            return result
    except (OSError, TypeError, ValueError, AttributeError, OverflowError):
        pass
    result = load()
    if version == _version(db):
        try:
            _save(path, version, result)
        except (OSError, ValueError, TypeError, OverflowError):
            pass  # Read-only volumes and a failed cache write still give a fresh report.
    return result
